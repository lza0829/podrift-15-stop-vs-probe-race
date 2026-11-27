from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable

from app.db import connect
from app.services.common import now_iso

STRATEGY = "关停优先·关停信封落库后消化先后栈"
STRATEGY_CODE = "SHUTDOWN_FIRST_ENVELOPE_STACK"
STOPPED_PROBE_COLOR = "灰"
STOPPED_PROBE_REASON = "关停落库后按关停态重放：不再按旧运行态挂绿/红"

SE_ACTIVE = "关停未完成"
SE_DONE = "已落库"
SE_TIMEOUT_ROLLBACK = "超时整笔回滚"
SE_ERROR_ROLLBACK = "失败整笔回滚"
SE_DOUBLE_ROLLBACK = "双痕迹已回滚"

PE_PENDING = "待排序"
PE_STACKED = "已入先后栈"
PE_DIGESTED = "关停后已重放"
PE_DIRECT = "运行态直接落袋"
PE_POST_STOP = "关停后校正"
PE_TIMEOUT = "超时已回滚"
PE_DOUBLE_ROLLBACK = "双痕迹回滚"

STACK_WAITING = "等待关停"
STACK_DIGESTED = "已消化"
STACK_TIMEOUT = "超时回滚"
STACK_ABORTED = "随关停整笔回滚"
STACK_DOUBLE_ROLLBACK = "双痕迹回滚"

FP_COMPLETE = "完整"
FP_DIRTY = "脏"
FP_HALF = "半截写入"

DEFAULT_STACK_TIMEOUT = float(os.environ.get("RACE_STACK_TIMEOUT_SEC", "5"))
POLL_INTERVAL = 0.01


class RaceError(RuntimeError):
    pass


class RaceTimeout(RaceError):
    def __init__(self, message: str, evidence: dict[str, Any] | None = None):
        super().__init__(message)
        self.evidence = evidence or {}


def _now_pair() -> tuple[float, str]:
    return time.time(), now_iso()


def _new_no(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


def _dumps(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), default=str)


def _hash_json(value: Any) -> str:
    return hashlib.sha256(_dumps(value).encode("utf-8")).hexdigest()


def _row(conn: sqlite3.Connection, sql: str, params: tuple[Any, ...] = ()) -> sqlite3.Row | None:
    return conn.execute(sql, params).fetchone()


def _rows(conn: sqlite3.Connection, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    return [dict(r) for r in conn.execute(sql, params).fetchall()]


def _connect_race() -> sqlite3.Connection:
    conn = connect()
    conn.isolation_level = None
    return conn


def _begin_immediate(conn: sqlite3.Connection) -> None:
    if not conn.in_transaction:
        conn.execute("BEGIN IMMEDIATE")


def _call_hook(hooks: dict[str, Callable[..., Any]] | None, name: str, *args: Any) -> None:
    if hooks and callable(hooks.get(name)):
        hooks[name](*args)


def normalize_streak(color: str, fail_streak: int | None) -> int:
    if fail_streak is not None:
        return int(fail_streak)
    return 0 if color == "绿" else 1


def make_snapshot(conn: sqlite3.Connection, pod_id: int) -> dict[str, Any]:
    pod = _row(conn, "SELECT * FROM pods WHERE id=?", (pod_id,))
    if pod is None:
        raise LookupError(pod_id)
    probe = _row(conn, "SELECT * FROM probes WHERE pod_id=?", (pod_id,))
    quota = _row(conn, "SELECT * FROM quotas WHERE id=1")
    return {
        "schema": 1,
        "pod": dict(pod),
        "probe": dict(probe) if probe is not None else None,
        "quota": dict(quota) if quota is not None else None,
    }


def restore_snapshot(conn: sqlite3.Connection, snapshot: dict[str, Any]) -> None:
    pod = snapshot["pod"]
    conn.execute(
        """
        UPDATE pods
           SET name=?, image_id=?, run_state=?, sidecar=?, cpu_quota=?, mem_quota_mb=?
         WHERE id=?
        """,
        (
            pod["name"],
            pod["image_id"],
            pod["run_state"],
            pod["sidecar"],
            pod["cpu_quota"],
            pod["mem_quota_mb"],
            pod["id"],
        ),
    )

    probe = snapshot.get("probe")
    if probe is None:
        conn.execute("DELETE FROM probes WHERE pod_id=?", (pod["id"],))
    else:
        conn.execute(
            """
            INSERT INTO probes(id, pod_id, color, fail_streak, updated_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
              pod_id=excluded.pod_id,
              color=excluded.color,
              fail_streak=excluded.fail_streak,
              updated_at=excluded.updated_at
            """,
            (probe["id"], probe["pod_id"], probe["color"], probe["fail_streak"], probe["updated_at"]),
        )

    quota = snapshot.get("quota")
    if quota:
        conn.execute(
            """
            UPDATE quotas
               SET cpu_used=?, cpu_limit=?, mem_used_mb=?, mem_limit_mb=?
             WHERE id=?
            """,
            (
                quota["cpu_used"],
                quota["cpu_limit"],
                quota["mem_used_mb"],
                quota["mem_limit_mb"],
                quota["id"],
            ),
        )


def _shutdown_proof(row: sqlite3.Row | dict[str, Any] | None) -> dict[str, Any] | None:
    if row is None:
        return None
    r = dict(row)
    pre = json.loads(r["pre_snapshot_json"]) if r.get("pre_snapshot_json") else None
    post = json.loads(r["post_snapshot_json"]) if r.get("post_snapshot_json") else None
    return {
        "id": r["id"],
        "envelope_no": r["envelope_no"],
        "epoch": r["epoch"],
        "state": r["state"],
        "strategy": r["strategy"],
        "cancel_requested": bool(r["cancel_requested"]),
        "pre_snapshot_hash": _hash_json(pre) if pre is not None else None,
        "post_snapshot_hash": _hash_json(post) if post is not None else None,
    }


def _probe_proof(row: sqlite3.Row | dict[str, Any] | None) -> dict[str, Any] | None:
    if row is None:
        return None
    r = dict(row)
    return {
        "id": r["id"],
        "envelope_no": r["envelope_no"],
        "shutdown_envelope_id": r["shutdown_envelope_id"],
        "stack_id": r["stack_id"],
        "requested": {"color": r["requested_color"], "fail_streak": r["requested_fail_streak"]},
        "effective": {"color": r["effective_color"], "fail_streak": r["effective_fail_streak"]},
        "state": r["state"],
        "reason": r["reason"],
    }


def _stack_proof(row: sqlite3.Row | dict[str, Any] | None) -> dict[str, Any] | None:
    if row is None:
        return None
    r = dict(row)
    return {
        "id": r["id"],
        "shutdown_envelope_id": r["shutdown_envelope_id"],
        "probe_envelope_id": r["probe_envelope_id"],
        "position": r["position"],
        "state": r["state"],
        "outcome_json": r.get("outcome_json"),
    }


def _rollback_proof(row: sqlite3.Row | dict[str, Any] | None) -> dict[str, Any] | None:
    if row is None:
        return None
    r = dict(row)
    snapshot = json.loads(r["pre_snapshot_json"])
    return {
        "id": r["id"],
        "rollback_no": r["rollback_no"],
        "kind": r["kind"],
        "shutdown_envelope_id": r["shutdown_envelope_id"],
        "trigger_probe_envelope_id": r["trigger_probe_envelope_id"],
        "state": r["state"],
        "pre_snapshot_hash": _hash_json(snapshot),
    }


def _derive_state_verdict(
    *,
    issues: list[str],
    pod: sqlite3.Row,
    se: sqlite3.Row | None,
    rb: sqlite3.Row | None,
    st: sqlite3.Row | None,
) -> tuple[str, str]:
    if issues:
        return FP_DIRTY, "双痕迹不一致·待回滚"
    if rb is not None:
        kind = rb["kind"] or ""
        if "超时" in kind or (se is not None and se["state"] == SE_TIMEOUT_ROLLBACK):
            return FP_COMPLETE, "先后栈超时回滚·已退回关停前快照"
        if "双痕迹" in kind or (se is not None and se["state"] == SE_DOUBLE_ROLLBACK):
            return FP_COMPLETE, "双痕迹回滚·已退回关停前快照"
        return FP_COMPLETE, "关停失败回滚·已退回关停前快照"
    if se is not None and se["state"] == SE_ACTIVE:
        if se["cancel_requested"]:
            return FP_COMPLETE, "先后栈超时已请求回滚·等待关停整笔退回"
        return FP_COMPLETE, "关停优先排序中·先后栈待消化"
    if se is not None and se["state"] == SE_DONE and pod["run_state"] == "已停止":
        return FP_COMPLETE, "关停优先·关停态探活重放一致"
    if pod["run_state"] == "运行中":
        return FP_COMPLETE, "运行态探活一致"
    return FP_COMPLETE, "关停态指纹一致"


def _later_start_order_id(conn: sqlite3.Connection, pod_id: int) -> int | None:
    """最新成功停止单之后若有成功启动单，则当前运行中属于关停后的正常重启。"""
    row = _row(
        conn,
        """
        SELECT so.id AS id
          FROM start_orders so
         WHERE so.pod_id=? AND so.action='启动' AND so.status='已完成'
           AND so.id > COALESCE((
                 SELECT MAX(id) FROM start_orders
                  WHERE pod_id=? AND action='停止' AND status='已完成'
               ), 0)
         ORDER BY so.id DESC
         LIMIT 1
        """,
        (pod_id, pod_id),
    )
    return int(row["id"]) if row is not None else None


def build_fingerprint(
    conn: sqlite3.Connection,
    pod_id: int,
    *,
    shutdown_id: int | None = None,
    probe_envelope_id: int | None = None,
    stack_id: int | None = None,
    rollback_id: int | None = None,
    verdict: str | None = None,
    state: str | None = None,
) -> dict[str, Any]:
    pod = _row(conn, "SELECT * FROM pods WHERE id=?", (pod_id,))
    if pod is None:
        raise LookupError(pod_id)
    probe = _row(conn, "SELECT * FROM probes WHERE pod_id=?", (pod_id,))

    se = _row(conn, "SELECT * FROM shutdown_envelopes WHERE id=?", (shutdown_id,)) if shutdown_id else None
    pe = _row(conn, "SELECT * FROM probe_envelopes WHERE id=?", (probe_envelope_id,)) if probe_envelope_id else None
    st = _row(conn, "SELECT * FROM sequence_stack WHERE id=?", (stack_id,)) if stack_id else None
    rb = _row(conn, "SELECT * FROM race_rollbacks WHERE id=?", (rollback_id,)) if rollback_id else None
    latest_pe = _row(
        conn,
        "SELECT * FROM probe_envelopes WHERE pod_id=? ORDER BY id DESC LIMIT 1",
        (pod_id,),
    )
    anchor_pe_id = int(pe["id"]) if pe is not None else 0
    later_pe_rows = _rows(
        conn,
        "SELECT * FROM probe_envelopes WHERE pod_id=? AND id>? ORDER BY id",
        (pod_id, anchor_pe_id),
    )
    later_probe_proofs = [_probe_proof(item) for item in later_pe_rows]

    se_rows: list[dict[str, Any]] = []
    stack_rows: list[dict[str, Any]] = []
    if se is not None:
        se_id = se["id"]
        se_rows = _rows(conn, "SELECT id, envelope_no, state, requested_color, effective_color FROM probe_envelopes WHERE shutdown_envelope_id=? ORDER BY id", (se_id,))
        stack_rows = _rows(conn, "SELECT id, probe_envelope_id, position, state FROM sequence_stack WHERE shutdown_envelope_id=? ORDER BY position, id", (se_id,))

    issues: list[str] = []
    later_start_order_id = _later_start_order_id(conn, pod_id)
    if probe is None:
        issues.append("缺少探活当前行")
    elif pod["run_state"] == "已停止" and probe["color"] != STOPPED_PROBE_COLOR:
        issues.append("已停止舱仍挂旧运行红绿探活")

    latest_pe_superseded_by_done_shutdown = (
        se is not None
        and se["state"] == SE_DONE
        and latest_pe is not None
        and float(se["created_ts"] or 0) >= float(latest_pe["created_ts"] or 0)
    )
    if (
        probe is not None
        and latest_pe is not None
        and not latest_pe_superseded_by_done_shutdown
        and latest_pe["effective_color"] is not None
        and latest_pe["state"] in (PE_DIRECT, PE_POST_STOP, PE_DIGESTED, PE_DOUBLE_ROLLBACK)
        and (
            probe["color"] != latest_pe["effective_color"]
            or int(probe["fail_streak"]) != int(latest_pe["effective_fail_streak"] or 0)
        )
    ):
        issues.append("当前探活行与最新已落袋探活信封不一致")

    if se is not None and se["state"] == SE_DONE:
        waiting = _row(
            conn,
            "SELECT COUNT(*) AS c FROM sequence_stack WHERE shutdown_envelope_id=? AND state=?",
            (se["id"], STACK_WAITING),
        )
        if waiting and waiting["c"]:
            issues.append("关停已落库但先后栈仍有等待项")
        if pod["run_state"] != "已停止" and later_start_order_id is None:
            issues.append("关停信封已落库但舱运行态不是已停止，且无关停后成功启动单")
    active_gate_for_stack = (
        se is not None
        and se["state"] == SE_ACTIVE
        and st is not None
        and st["shutdown_envelope_id"] == se["id"]
    )
    if st is not None and st["state"] == STACK_WAITING and not active_gate_for_stack:
        issues.append("先后栈项仍在等待关停")

    derived_state, derived_verdict = _derive_state_verdict(issues=issues, pod=pod, se=se, rb=rb, st=st)
    final_state = state or derived_state
    final_verdict = verdict or derived_verdict

    canonical = {
        "format": "podrift-race-fingerprint/v1",
        "strategy": STRATEGY,
        "strategy_code": STRATEGY_CODE,
        "pod_id": pod_id,
        "read_model": {
            "run_state": pod["run_state"],
            "probe_color": probe["color"] if probe else None,
            "probe_fail_streak": probe["fail_streak"] if probe else None,
            "probe_updated_at": probe["updated_at"] if probe else None,
        },
        "rule": {
            "stopped_effective_color": STOPPED_PROBE_COLOR,
            "stopped_reason": STOPPED_PROBE_REASON,
            "ordering": "未完成关停信封前的探活进入先后栈；关停落库后统一按关停态重放",
        },
        "shutdown_envelope": _shutdown_proof(se),
        "probe_envelope": _probe_proof(pe),
        "latest_probe_envelope": _probe_proof(latest_pe),
        "later_probe_envelopes": later_probe_proofs,
        "sequence_stack": _stack_proof(st),
        "rollback": _rollback_proof(rb),
        "later_start_order_id": later_start_order_id,
        "generation_probe_envelopes": se_rows,
        "generation_stack": stack_rows,
        "issues": issues,
        "verdict": final_verdict,
    }
    canonical_json = _dumps(canonical)
    return {
        "pod_id": pod_id,
        "state": final_state,
        "verdict": final_verdict,
        "canonical_json": canonical_json,
        "fingerprint_hash": _hash_json(canonical),
        "shutdown_envelope_id": shutdown_id,
        "probe_envelope_id": probe_envelope_id,
        "stack_id": stack_id,
        "rollback_id": rollback_id,
        "issues": issues,
    }


def upsert_fingerprint(
    conn: sqlite3.Connection,
    fp: dict[str, Any],
    *,
    increment_replay: bool = False,
) -> dict[str, Any]:
    ts, iso = _now_pair()
    pod_id = fp["pod_id"]
    replay_delta = 1 if increment_replay else 0
    # 原子 upsert：并发首读 /api/对读 时不能 SELECT-then-INSERT 撞 pod_id 唯一键。
    cur = conn.execute(
        """
        INSERT INTO read_fingerprints(
          cell_no, pod_id, state, verdict, canonical_json, fingerprint_hash,
          shutdown_envelope_id, probe_envelope_id, stack_id, rollback_id,
          replay_count, last_replayed_at, updated_ts, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(pod_id) DO UPDATE SET
          state=excluded.state,
          verdict=excluded.verdict,
          canonical_json=excluded.canonical_json,
          fingerprint_hash=excluded.fingerprint_hash,
          shutdown_envelope_id=excluded.shutdown_envelope_id,
          probe_envelope_id=excluded.probe_envelope_id,
          stack_id=excluded.stack_id,
          rollback_id=excluded.rollback_id,
          replay_count=read_fingerprints.replay_count + ?,
          last_replayed_at=CASE
            WHEN ?=1 THEN ?
            ELSE read_fingerprints.last_replayed_at
          END,
          updated_ts=excluded.updated_ts,
          updated_at=excluded.updated_at
        RETURNING id
        """,
        (
            f"FP-{pod_id}-{uuid.uuid4().hex[:8]}",
            pod_id,
            fp["state"],
            fp["verdict"],
            fp["canonical_json"],
            fp["fingerprint_hash"],
            fp.get("shutdown_envelope_id"),
            fp.get("probe_envelope_id"),
            fp.get("stack_id"),
            fp.get("rollback_id"),
            replay_delta,
            iso if increment_replay else None,
            ts,
            iso,
            replay_delta,
            replay_delta,
            iso,
        ),
    )
    row_id = cur.fetchone()[0]
    fp_id = int(row_id)
    row = _row(conn, "SELECT * FROM read_fingerprints WHERE id=?", (fp_id,))
    assert row is not None

    # 让信封/回滚记录上的指针始终指向当前可重放指纹格。规范哈希不包含这些
    # 反向指针，因此同步指针不会造成自引用哈希。
    if fp.get("shutdown_envelope_id"):
        conn.execute(
            "UPDATE shutdown_envelopes SET fingerprint_id=?, fingerprint_hash=? WHERE id=?",
            (fp_id, fp["fingerprint_hash"], fp["shutdown_envelope_id"]),
        )
    if fp.get("rollback_id"):
        conn.execute(
            "UPDATE race_rollbacks SET fingerprint_hash=? WHERE id=?",
            (fp["fingerprint_hash"], fp["rollback_id"]),
        )
    return dict(row)


def _valid_stored_fingerprint(conn: sqlite3.Connection, existing: sqlite3.Row) -> bool:
    try:
        canonical = existing["canonical_json"]
        parsed = json.loads(canonical)
        if not isinstance(parsed, dict):
            return False
        if _hash_json(parsed) != existing["fingerprint_hash"]:
            return False
        expected = build_fingerprint(
            conn,
            existing["pod_id"],
            shutdown_id=existing["shutdown_envelope_id"],
            probe_envelope_id=existing["probe_envelope_id"],
            stack_id=existing["stack_id"],
            rollback_id=existing["rollback_id"],
        )
        return expected["fingerprint_hash"] == existing["fingerprint_hash"] and expected["verdict"] == existing["verdict"]
    except Exception:
        return False


def _select_fingerprint_anchor(conn: sqlite3.Connection, pod_id: int) -> dict[str, int | None]:
    """选择当前指纹格长期锚定的证据代次。

    指纹格的四个顶层 ID 必须能互证：有回滚时锚定回滚补偿/触发 PE 与其终态栈；
    正常关停对砸锚定最后一条栈项；没有栈时才锚定直接 PE。关停/回滚之后新到的
    普通探活作为 successor 写入 canonical.later_probe_envelopes，而不是用一个
    不属于该 SE 的新 PE 顶替互证锚点。
    """
    se = _row(
        conn,
        "SELECT * FROM shutdown_envelopes WHERE pod_id=? ORDER BY id DESC LIMIT 1",
        (pod_id,),
    )
    rb = None
    if se is not None:
        rb = _row(
            conn,
            """
            SELECT * FROM race_rollbacks
             WHERE pod_id=? AND shutdown_envelope_id=?
             ORDER BY id DESC LIMIT 1
            """,
            (pod_id, se["id"]),
        )
    else:
        rb = _row(
            conn,
            "SELECT * FROM race_rollbacks WHERE pod_id=? ORDER BY id DESC LIMIT 1",
            (pod_id,),
        )

    shutdown_id = se["id"] if se is not None else None
    if shutdown_id is None and rb is not None:
        shutdown_id = rb["shutdown_envelope_id"]
    rollback_id = rb["id"] if rb is not None else None
    probe_envelope_id: int | None = None
    stack_id: int | None = None

    def anchor_from_pe(pe_id: int | None) -> None:
        nonlocal probe_envelope_id, stack_id
        if pe_id is None:
            return
        probe_envelope_id = int(pe_id)
        pe = _row(conn, "SELECT stack_id FROM probe_envelopes WHERE id=?", (int(pe_id),))
        # PE 行缺失时保留原 ID，让核验显式报“锚点行缺失”，不要悄悄换成别的证据。
        stack_id = int(pe["stack_id"]) if pe is not None and pe["stack_id"] is not None else None

    if rb is not None and rb["trigger_probe_envelope_id"] is not None:
        anchor_from_pe(rb["trigger_probe_envelope_id"])
    elif se is not None and se["cancel_probe_envelope_id"] is not None:
        anchor_from_pe(se["cancel_probe_envelope_id"])
    elif se is not None:
        st = _row(
            conn,
            "SELECT id, probe_envelope_id FROM sequence_stack WHERE shutdown_envelope_id=? ORDER BY id DESC LIMIT 1",
            (se["id"],),
        )
        if st is not None:
            probe_envelope_id = int(st["probe_envelope_id"])
            stack_id = int(st["id"])
        else:
            pe = _row(
                conn,
                "SELECT id, stack_id FROM probe_envelopes WHERE shutdown_envelope_id=? ORDER BY id DESC LIMIT 1",
                (se["id"],),
            )
            if pe is not None:
                anchor_from_pe(pe["id"])

    if se is None and probe_envelope_id is None:
        pe = _row(
            conn,
            "SELECT id, stack_id FROM probe_envelopes WHERE pod_id=? ORDER BY id DESC LIMIT 1",
            (pod_id,),
        )
        if pe is not None:
            anchor_from_pe(pe["id"])

    return {
        "shutdown_id": shutdown_id,
        "probe_envelope_id": probe_envelope_id,
        "stack_id": stack_id,
        "rollback_id": rollback_id,
    }


def reconcile_fingerprint(
    conn: sqlite3.Connection,
    pod_id: int,
    *,
    record_replay: bool = False,
) -> dict[str, Any]:
    pod = _row(conn, "SELECT id FROM pods WHERE id=?", (pod_id,))
    if pod is None:
        raise LookupError(pod_id)

    existing = _row(conn, "SELECT * FROM read_fingerprints WHERE pod_id=?", (pod_id,))

    dirty = existing is None or existing["state"] != FP_COMPLETE or not _valid_stored_fingerprint(conn, existing)
    if not dirty:
        if record_replay and existing is not None:
            ts, iso = _now_pair()
            conn.execute(
                """
                UPDATE read_fingerprints
                   SET replay_count=replay_count+1,
                       last_replayed_at=?,
                       updated_ts=?,
                       updated_at=?
                 WHERE pod_id=?
                """,
                (iso, ts, iso, pod_id),
            )
            existing = _row(conn, "SELECT * FROM read_fingerprints WHERE pod_id=?", (pod_id,))
        result = dict(existing) if existing is not None else {}
        result["repaired"] = False
        result["verified"] = True
        result["replayable"] = True
        return result

    anchor = _select_fingerprint_anchor(conn, pod_id)
    fp = build_fingerprint(conn, pod_id, **anchor)
    saved = upsert_fingerprint(
        conn,
        fp,
        increment_replay=record_replay or existing is not None,
    )
    saved["repaired"] = True
    saved["verified"] = not fp["issues"]
    saved["replayable"] = True
    return saved


def reconcile_all_fingerprints(conn: sqlite3.Connection) -> list[dict[str, Any]]:
    pod_ids = [r["id"] for r in conn.execute("SELECT id FROM pods ORDER BY id").fetchall()]
    return [reconcile_fingerprint(conn, pod_id) for pod_id in pod_ids]


def _verify_race(conn: sqlite3.Connection, pod_id: int) -> dict[str, Any]:
    checks: list[dict[str, Any]] = []

    def add(name: str, ok: bool, detail: str = "") -> None:
        checks.append({"name": name, "ok": bool(ok), "detail": detail})

    pod = _row(conn, "SELECT * FROM pods WHERE id=?", (pod_id,))
    add("pod_exists", pod is not None, f"pod_id={pod_id}")
    if pod is None:
        return {"ok": False, "strategy": STRATEGY_CODE, "checks": checks}

    fp_row = _row(conn, "SELECT * FROM read_fingerprints WHERE pod_id=?", (pod_id,))
    add("fingerprint_exists", fp_row is not None, "对读屏指纹格必须存在")
    if fp_row is None:
        return {"ok": False, "strategy": STRATEGY_CODE, "checks": checks}
    fp = dict(fp_row)

    try:
        canonical = json.loads(fp["canonical_json"])
        hash_ok = _hash_json(canonical) == fp["fingerprint_hash"]
    except Exception as exc:  # noqa: BLE001
        canonical = {}
        hash_ok = False
        add("canonical_json_parse", False, str(exc))
    add("fingerprint_hash", hash_ok, fp["fingerprint_hash"])
    add("fingerprint_replayable", _valid_stored_fingerprint(conn, fp_row), "指纹可由四类信封重放复核")
    add("fingerprint_complete", fp["state"] == FP_COMPLETE, fp["state"])

    if pod["run_state"] == "已停止":
        probe = _row(conn, "SELECT color FROM probes WHERE pod_id=?", (pod_id,))
        add("stopped_probe_not_legacy_red_green", probe is not None and probe["color"] == STOPPED_PROBE_COLOR,
            "已停止舱当前探活必须为重放灰，不能旧绿/红并挂")
    else:
        add("running_snapshot", pod["run_state"] == "运行中", pod["run_state"])

    se = _row(conn, "SELECT * FROM shutdown_envelopes WHERE id=?", (fp["shutdown_envelope_id"],)) if fp["shutdown_envelope_id"] else None
    fp_pe = _row(conn, "SELECT * FROM probe_envelopes WHERE id=?", (fp["probe_envelope_id"],)) if fp["probe_envelope_id"] else None
    fp_st = _row(conn, "SELECT * FROM sequence_stack WHERE id=?", (fp["stack_id"],)) if fp["stack_id"] else None
    fp_rb = _row(conn, "SELECT * FROM race_rollbacks WHERE id=?", (fp["rollback_id"],)) if fp["rollback_id"] else None

    add(
        "fingerprint_anchor_rows_exist",
        (not fp["shutdown_envelope_id"] or se is not None)
        and (not fp["probe_envelope_id"] or fp_pe is not None)
        and (not fp["stack_id"] or fp_st is not None)
        and (not fp["rollback_id"] or fp_rb is not None),
        f"se={fp['shutdown_envelope_id']} pe={fp['probe_envelope_id']} stack={fp['stack_id']} rb={fp['rollback_id']}",
    )

    if fp["stack_id"] is not None:
        reciprocal = (
            fp_pe is not None
            and fp_st is not None
            and fp_pe["id"] == fp["probe_envelope_id"]
            and fp_pe["stack_id"] == fp_st["id"] == fp["stack_id"]
            and fp_st["probe_envelope_id"] == fp_pe["id"]
        )
        add(
            "fingerprint_probe_stack_reciprocity",
            reciprocal,
            f"fp_pe={fp['probe_envelope_id']} fp_stack={fp['stack_id']}",
        )
    else:
        add("fingerprint_probe_stack_reciprocity", True, "当前指纹未锚定栈位；直接写口/普通运行态允许无栈")

    # 顶层锚点必须严格同代。关停/回滚后的新探活会进入 canonical.later_probe_envelopes
    # 和 latest_probe_envelope，而不能制造 fp.SE 与 fp.PE 互不指向的假互证。
    pe_se_link_ok = True
    pe_se_detail = f"fp_se={fp['shutdown_envelope_id']} pe_se={fp_pe['shutdown_envelope_id'] if fp_pe else None}"
    if fp_pe is not None:
        pe_se_link_ok = fp_pe["shutdown_envelope_id"] == fp["shutdown_envelope_id"]
    elif fp["probe_envelope_id"]:
        pe_se_link_ok = False
    add("fingerprint_probe_shutdown_link", pe_se_link_ok, pe_se_detail)

    rb_link_ok = True
    rb_link_detail = f"fp_rb={fp['rollback_id']}"
    if fp_rb is not None:
        rb_link_ok = (
            fp_rb["id"] == fp["rollback_id"]
            and fp_rb["shutdown_envelope_id"] == fp["shutdown_envelope_id"]
            and fp_rb["trigger_probe_envelope_id"] == fp["probe_envelope_id"]
            and fp_rb["fingerprint_hash"] == fp["fingerprint_hash"]
        )
        rb_link_detail = (
            f"rb_se={fp_rb['shutdown_envelope_id']} rb_pe={fp_rb['trigger_probe_envelope_id']} "
            f"hash_match={fp_rb['fingerprint_hash'] == fp['fingerprint_hash']}"
        )
    elif fp["rollback_id"]:
        rb_link_ok = False
    add("rollback_fingerprint_reciprocity", rb_link_ok, rb_link_detail)

    if se is not None:
        add("fingerprint_shutdown_id_link", fp["shutdown_envelope_id"] == se["id"], f"se_id={se['id']}")
        add("shutdown_fingerprint_link", se["fingerprint_hash"] == fp["fingerprint_hash"], se["envelope_no"])
        if fp_st is not None:
            add("stack_shutdown_link", fp_st["shutdown_envelope_id"] == se["id"], f"stack_id={fp_st['id']}")
        waiting = _row(
            conn,
            "SELECT COUNT(*) AS c FROM sequence_stack WHERE shutdown_envelope_id=? AND state=?",
            (se["id"], STACK_WAITING),
        )
        waiting_count = int(waiting["c"]) if waiting is not None else 0
        if se["state"] == SE_ACTIVE:
            add("active_gate_stack_may_wait", True, f"se_id={se['id']} waiting={waiting_count}")
        else:
            add("no_waiting_stack_after_terminal", waiting_count == 0, f"se_id={se['id']} waiting={waiting_count}")

        stacks = _rows(conn, "SELECT state FROM sequence_stack WHERE shutdown_envelope_id=?", (se["id"],))
        if se["state"] == SE_DONE:
            later_start_id = _later_start_order_id(conn, pod_id)
            stopped_or_restarted = pod["run_state"] == "已停止" or later_start_id is not None
            add(
                "done_shutdown_pod_stopped",
                stopped_or_restarted,
                f"run_state={pod['run_state']} later_start_order_id={later_start_id}",
            )
            bad_stack = [s["state"] for s in stacks if s["state"] != STACK_DIGESTED]
            add("done_shutdown_stack_digested", not bad_stack, f"bad={bad_stack}")
            bad_pe = _rows(
                conn,
                """
                SELECT id, state, effective_color
                  FROM probe_envelopes
                 WHERE shutdown_envelope_id=? AND state=?
                   AND COALESCE(effective_color, '') != ?
                """,
                (se["id"], PE_DIGESTED, STOPPED_PROBE_COLOR),
            )
            add("done_shutdown_probe_envelopes_replayed_gray", not bad_pe, f"bad={bad_pe}")
        elif se["state"] in (SE_TIMEOUT_ROLLBACK, SE_ERROR_ROLLBACK, SE_DOUBLE_ROLLBACK):
            rb = fp_rb
            add("rollback_record_linked", rb is not None, f"rollback_id={fp['rollback_id']}")
            add(
                "rollback_trigger_probe_link",
                rb is not None and rb["trigger_probe_envelope_id"] == fp["probe_envelope_id"],
                f"rb_pe={rb['trigger_probe_envelope_id'] if rb else None} fp_pe={fp['probe_envelope_id']}",
            )
            if rb is not None:
                snap = json.loads(rb["pre_snapshot_json"])
                # 回滚完成瞬间的 post_snapshot 才是补偿点证据；当前读模型允许在
                # 回滚后继续接收新探活/启动，不能要求它永远停留在旧快照。
                if se["post_snapshot_json"]:
                    restored = json.loads(se["post_snapshot_json"])
                    actual_source = "shutdown_envelopes.post_snapshot_json"
                else:
                    restored = make_snapshot(conn, pod_id)
                    actual_source = "current_snapshot_fallback"

                snap_pod = snap.get("pod") or {}
                snap_probe = snap.get("probe")
                snap_quota = snap.get("quota") or {}
                restored_pod = restored.get("pod") or {}
                restored_probe = restored.get("probe")
                restored_quota = restored.get("quota") or {}
                mismatches: list[str] = []

                for key in ("name", "image_id", "run_state", "sidecar", "cpu_quota", "mem_quota_mb"):
                    if restored_pod.get(key) != snap_pod.get(key):
                        mismatches.append(f"pod.{key}:{restored_pod.get(key)}!={snap_pod.get(key)}")

                if snap_probe:
                    if not restored_probe:
                        mismatches.append("probe:missing")
                    else:
                        for key in ("color", "fail_streak", "updated_at"):
                            if restored_probe.get(key) != snap_probe.get(key):
                                mismatches.append(f"probe.{key}:{restored_probe.get(key)}!={snap_probe.get(key)}")
                elif restored_probe is not None:
                    mismatches.append("probe:unexpected-row")

                if snap_quota:
                    for key in ("cpu_used", "cpu_limit", "mem_used_mb", "mem_limit_mb"):
                        if restored_quota.get(key) != snap_quota.get(key):
                            mismatches.append(f"quota.{key}:{restored_quota.get(key)}!={snap_quota.get(key)}")

                add(
                    "restored_pre_shutdown_snapshot",
                    not mismatches,
                    f"{actual_source};" + (";".join(mismatches) if mismatches else "pre/post snapshot matches"),
                )
            bad_stack = [s["state"] for s in stacks if s["state"] == STACK_WAITING]
            add("rollback_stack_terminal", not bad_stack, f"waiting={bad_stack}")

    strategy_blob = _dumps(canonical)
    add("single_arm_shutdown_first", canonical.get("strategy_code") == STRATEGY_CODE and "探活抢先" not in strategy_blob)
    any_se = _row(conn, "SELECT 1 AS x FROM shutdown_envelopes WHERE pod_id=? LIMIT 1", (pod_id,))
    if any_se is None:
        add("fingerprint_ids_present", True, "无关停代次：普通运行态指纹不要求 SE/栈 ID")
    else:
        add("fingerprint_ids_present", bool(fp["shutdown_envelope_id"]), "有关停代次时指纹应绑定关停信封")

    ok = all(c["ok"] for c in checks)
    restarted_after_stop = _later_start_order_id(conn, pod_id) is not None
    if ok and se is not None and se["state"] == SE_DONE and pod["run_state"] == "已停止":
        conclusion = "关停优先成立：先后栈已消化，读屏指纹可重放，无旧运行绿/红双痕迹"
    elif ok and restarted_after_stop:
        conclusion = "关停代次证据自洽；后续成功启动已进入新的运行态（启停对撞不在本次范围）"
    elif ok:
        conclusion = "竞态痕迹自洽：在途/回滚/指纹链路可核"
    else:
        conclusion = "竞态指纹不自洽，需要重放或双痕迹回滚"
    return {"ok": ok, "strategy": STRATEGY_CODE, "conclusion": conclusion, "checks": checks}


def verify_race(pod_id: int) -> dict[str, Any]:
    conn = _connect_race()
    try:
        _begin_immediate(conn)
        reconcile_fingerprint(conn, pod_id)
        result = _verify_race(conn, pod_id)
        conn.commit()
        return result
    finally:
        conn.close()


def _evidence_payload(conn: sqlite3.Connection, pod_id: int) -> dict[str, Any]:
    return {
        "策略": STRATEGY,
        "strategy_code": STRATEGY_CODE,
        "关停信封": _rows(conn, "SELECT * FROM shutdown_envelopes WHERE pod_id=? ORDER BY id", (pod_id,)),
        "探活信封": _rows(conn, "SELECT * FROM probe_envelopes WHERE pod_id=? ORDER BY id", (pod_id,)),
        "先后栈": _rows(conn, "SELECT * FROM sequence_stack WHERE pod_id=? ORDER BY id", (pod_id,)),
        "回滚记录": _rows(conn, "SELECT * FROM race_rollbacks WHERE pod_id=? ORDER BY id", (pod_id,)),
        "指纹格": _rows(conn, "SELECT * FROM read_fingerprints WHERE pod_id=? ORDER BY id", (pod_id,)),
        "核验": _verify_race(conn, pod_id),
    }


def get_evidence(pod_id: int) -> dict[str, Any]:
    conn = _connect_race()
    try:
        _begin_immediate(conn)
        reconcile_fingerprint(conn, pod_id)
        conn.commit()
        payload = _evidence_payload(conn, pod_id)
        fp = _row(conn, "SELECT * FROM read_fingerprints WHERE pod_id=?", (pod_id,))
        payload["当前指纹格"] = dict(fp) if fp else None
        return payload
    finally:
        conn.close()


def _insert_event(conn: sqlite3.Connection, kind: str, ref: str, detail: str) -> None:
    _, iso = _now_pair()
    conn.execute(
        "INSERT INTO events(kind, ref, detail, at) VALUES (?, ?, ?, ?)",
        (kind, ref, detail, iso),
    )


def _upsert_current_probe(
    conn: sqlite3.Connection,
    pod_id: int,
    color: str,
    fail_streak: int,
) -> None:
    _, iso = _now_pair()
    conn.execute(
        """
        INSERT INTO probes(pod_id, color, fail_streak, updated_at)
        VALUES (?, ?, ?, ?)
        ON CONFLICT(pod_id) DO UPDATE SET
          color=excluded.color,
          fail_streak=excluded.fail_streak,
          updated_at=excluded.updated_at
        """,
        (pod_id, color, fail_streak, iso),
    )


def _complete_shutdown(conn: sqlite3.Connection, se: sqlite3.Row) -> dict[str, Any]:
    se_id = se["id"]
    pod_id = se["pod_id"]
    ts, iso = _now_pair()

    pod = _row(conn, "SELECT * FROM pods WHERE id=?", (pod_id,))
    if pod is None:
        raise LookupError(pod_id)

    order_cur = conn.execute(
        """
        INSERT INTO start_orders(pod_id, action, target_image_id, status, note, created_at)
        VALUES (?, '停止', ?, '已完成', '停止成功', ?)
        """,
        (pod_id, pod["image_id"], iso),
    )
    order_id = order_cur.lastrowid

    if pod["run_state"] == "运行中":
        conn.execute("UPDATE pods SET run_state='已停止' WHERE id=?", (pod_id,))
        conn.execute(
            "UPDATE quotas SET cpu_used=MAX(0, cpu_used-?), mem_used_mb=MAX(0, mem_used_mb-?) WHERE id=1",
            (float(pod["cpu_quota"]), int(pod["mem_quota_mb"])),
        )
    else:
        conn.execute("UPDATE pods SET run_state='已停止' WHERE id=?", (pod_id,))

    _upsert_current_probe(conn, pod_id, STOPPED_PROBE_COLOR, 0)

    waiting = _rows(
        conn,
        "SELECT * FROM sequence_stack WHERE shutdown_envelope_id=? AND state=? ORDER BY position, id",
        (se_id, STACK_WAITING),
    )
    digested_pe_ids: list[int] = []
    digested_stack_ids: list[int] = []
    for item in waiting:
        outcome = {
            "effective_color": STOPPED_PROBE_COLOR,
            "effective_fail_streak": 0,
            "rule": STOPPED_PROBE_REASON,
        }
        conn.execute(
            "UPDATE sequence_stack SET state=?, outcome_json=?, resolved_ts=?, resolved_at=? WHERE id=?",
            (STACK_DIGESTED, _dumps(outcome), ts, iso, item["id"]),
        )
        conn.execute(
            """
            UPDATE probe_envelopes
               SET state=?, effective_color=?, effective_fail_streak=?, reason=?,
                   result_json=?, settled_ts=?, settled_at=?
             WHERE id=?
            """,
            (
                PE_DIGESTED,
                STOPPED_PROBE_COLOR,
                0,
                STOPPED_PROBE_REASON,
                _dumps(outcome),
                ts,
                iso,
                item["probe_envelope_id"],
            ),
        )
        digested_pe_ids.append(item["probe_envelope_id"])
        digested_stack_ids.append(item["id"])

    post_snapshot = make_snapshot(conn, pod_id)
    conn.execute(
        """
        UPDATE shutdown_envelopes
           SET state=?, post_snapshot_json=?, error=NULL, completed_ts=?, completed_at=?
         WHERE id=?
        """,
        (SE_DONE, _dumps(post_snapshot), ts, iso, se_id),
    )

    primary_pe = digested_pe_ids[-1] if digested_pe_ids else None
    primary_stack = digested_stack_ids[-1] if digested_stack_ids else None
    fp_seed = build_fingerprint(
        conn,
        pod_id,
        shutdown_id=se_id,
        probe_envelope_id=primary_pe,
        stack_id=primary_stack,
        verdict="关停优先·关停态探活重放一致",
    )
    fp = upsert_fingerprint(conn, fp_seed)
    conn.execute(
        "UPDATE shutdown_envelopes SET fingerprint_id=?, fingerprint_hash=? WHERE id=?",
        (fp["id"], fp["fingerprint_hash"], se_id),
    )
    _insert_event(
        conn,
        "关停信封",
        se["envelope_no"],
        f"关停信封 {se_id} 已落库；消化栈 {digested_stack_ids}；指纹 {fp['fingerprint_hash'][:12]}",
    )

    return {
        "ok": True,
        "strategy": STRATEGY,
        "strategy_code": STRATEGY_CODE,
        "arm": "关停优先",
        "shutdown_priority": True,
        "state": SE_DONE,
        "id": order_id,
        "order_id": order_id,
        "status": "已完成",
        "note": "停止成功",
        "shutdown_envelope_id": se_id,
        "digested_probe_envelope_ids": digested_pe_ids,
        "digested_stack_ids": digested_stack_ids,
        "fingerprint": fp,
    }


def _abort_shutdown(
    conn: sqlite3.Connection,
    se_id: int,
    *,
    reason: str,
    terminal_state: str,
    rollback_kind: str,
) -> dict[str, Any]:
    _begin_immediate(conn)
    se = _row(conn, "SELECT * FROM shutdown_envelopes WHERE id=?", (se_id,))
    if se is None:
        raise RaceError(f"关停信封不存在: {se_id}")
    if se["state"] in (SE_DONE, SE_TIMEOUT_ROLLBACK, SE_ERROR_ROLLBACK, SE_DOUBLE_ROLLBACK):
        conn.commit()
        fp = _row(conn, "SELECT * FROM read_fingerprints WHERE shutdown_envelope_id=? ORDER BY id DESC LIMIT 1", (se_id,))
        return {
            "ok": se["state"] == SE_DONE,
            "state": se["state"],
            "status": "已完成" if se["state"] == SE_DONE else "失败",
            "shutdown_envelope_id": se_id,
            "rolled_back": se["state"] in (SE_TIMEOUT_ROLLBACK, SE_ERROR_ROLLBACK, SE_DOUBLE_ROLLBACK),
            "fingerprint": dict(fp) if fp else None,
            "note": reason,
        }

    snapshot = json.loads(se["pre_snapshot_json"])
    restore_snapshot(conn, snapshot)
    ts, iso = _now_pair()

    pod_id = se["pod_id"]
    pod = _row(conn, "SELECT image_id FROM pods WHERE id=?", (pod_id,))
    order_cur = conn.execute(
        """
        INSERT INTO start_orders(pod_id, action, target_image_id, status, note, created_at)
        VALUES (?, '停止', ?, '失败', ?, ?)
        """,
        (pod_id, pod["image_id"] if pod else None, f"已整笔回滚：{reason}", iso),
    )
    order_id = order_cur.lastrowid

    waiting = _rows(
        conn,
        "SELECT id, probe_envelope_id FROM sequence_stack WHERE shutdown_envelope_id=? AND state=?",
        (se_id, STACK_WAITING),
    )
    aborted_stack_ids = [r["id"] for r in waiting]
    aborted_pe_ids = [r["probe_envelope_id"] for r in waiting]
    if aborted_stack_ids:
        placeholders = ",".join("?" for _ in aborted_stack_ids)
        conn.execute(
            f"UPDATE sequence_stack SET state=?, outcome_json=?, resolved_ts=?, resolved_at=? WHERE id IN ({placeholders})",
            (STACK_ABORTED, _dumps({"reason": reason}), ts, iso, *aborted_stack_ids),
        )
        conn.execute(
            f"UPDATE probe_envelopes SET state=?, reason=?, settled_ts=?, settled_at=? WHERE id IN ({placeholders})",
            (PE_TIMEOUT, f"关停整笔回滚：{reason}", ts, iso, *aborted_pe_ids),
        )

    trigger_pe = se["cancel_probe_envelope_id"]
    if trigger_pe is None and aborted_pe_ids:
        trigger_pe = aborted_pe_ids[0]

    rb_no = _new_no("RB")
    detail = {
        "reason": reason,
        "terminal_state": terminal_state,
        "aborted_stack_ids": aborted_stack_ids,
        "aborted_probe_envelope_ids": aborted_pe_ids,
        "order_id": order_id,
    }
    rb_cur = conn.execute(
        """
        INSERT INTO race_rollbacks(
          rollback_no, pod_id, kind, shutdown_envelope_id, trigger_probe_envelope_id,
          pre_snapshot_json, detail_json, state, created_ts, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            rb_no,
            pod_id,
            rollback_kind,
            se_id,
            trigger_pe,
            se["pre_snapshot_json"],
            _dumps(detail),
            "已回滚至关停前快照",
            ts,
            iso,
        ),
    )
    rollback_id = rb_cur.lastrowid

    post_snapshot = make_snapshot(conn, pod_id)
    conn.execute(
        """
        UPDATE shutdown_envelopes
           SET state=?, error=?, cancel_requested=1, post_snapshot_json=?,
               completed_ts=?, completed_at=?
         WHERE id=?
        """,
        (terminal_state, reason, _dumps(post_snapshot), ts, iso, se_id),
    )

    stack_id = None
    if trigger_pe:
        pe = _row(conn, "SELECT stack_id FROM probe_envelopes WHERE id=?", (trigger_pe,))
        stack_id = pe["stack_id"] if pe else None
    if stack_id is None:
        st = _row(conn, "SELECT id FROM sequence_stack WHERE shutdown_envelope_id=? ORDER BY id DESC LIMIT 1", (se_id,))
        stack_id = st["id"] if st else None

    fp_seed = build_fingerprint(
        conn,
        pod_id,
        shutdown_id=se_id,
        probe_envelope_id=trigger_pe,
        stack_id=stack_id,
        rollback_id=rollback_id,
    )
    fp = upsert_fingerprint(conn, fp_seed)
    conn.execute("UPDATE race_rollbacks SET fingerprint_hash=? WHERE id=?", (fp["fingerprint_hash"], rollback_id))
    conn.execute(
        "UPDATE shutdown_envelopes SET fingerprint_id=?, fingerprint_hash=? WHERE id=?",
        (fp["id"], fp["fingerprint_hash"], se_id),
    )
    _insert_event(conn, "竞态回滚", rb_no, f"关停信封 {se_id} 整笔回滚：{reason}")
    conn.commit()

    return {
        "ok": False,
        "strategy": STRATEGY,
        "strategy_code": STRATEGY_CODE,
        "arm": "关停优先",
        "state": terminal_state,
        "id": order_id,
        "order_id": order_id,
        "status": "失败",
        "note": f"已回滚：{reason}",
        "rolled_back": True,
        "shutdown_envelope_id": se_id,
        "rollback_id": rollback_id,
        "aborted_stack_ids": aborted_stack_ids,
        "aborted_probe_envelope_ids": aborted_pe_ids,
        "fingerprint": fp,
    }


def shutdown_pod(
    pod_id: int,
    *,
    hooks: dict[str, Callable[..., Any]] | None = None,
) -> dict[str, Any]:
    conn = _connect_race()
    se_id: int | None = None
    try:
        _begin_immediate(conn)
        pod = _row(conn, "SELECT * FROM pods WHERE id=?", (pod_id,))
        if pod is None:
            conn.rollback()
            raise LookupError(pod_id)
        snapshot = make_snapshot(conn, pod_id)
        epoch_row = _row(conn, "SELECT COALESCE(MAX(epoch), 0) + 1 AS next_epoch FROM shutdown_envelopes WHERE pod_id=?", (pod_id,))
        epoch = int(epoch_row["next_epoch"])
        ts, iso = _now_pair()
        envelope_no = _new_no("SE")
        cur = conn.execute(
            """
            INSERT INTO shutdown_envelopes(
              envelope_no, pod_id, epoch, strategy, state, pre_snapshot_json,
              cancel_requested, created_ts, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?)
            """,
            (envelope_no, pod_id, epoch, STRATEGY, SE_ACTIVE, _dumps(snapshot), ts, iso),
        )
        se_id = cur.lastrowid
        conn.commit()
    except LookupError:
        conn.close()
        raise
    except Exception:
        conn.rollback()
        conn.close()
        raise

    try:
        _call_hook(hooks, "after_gate_committed", se_id)
        _begin_immediate(conn)
        se = _row(conn, "SELECT * FROM shutdown_envelopes WHERE id=?", (se_id,))
        assert se is not None
        if se["state"] != SE_ACTIVE or se["cancel_requested"]:
            reason = "先后栈等待超时" if se["cancel_requested"] else f"关停信封状态为 {se['state']}"
            terminal = SE_TIMEOUT_ROLLBACK if se["cancel_requested"] else SE_ERROR_ROLLBACK
            kind = "先后栈超时整笔回滚" if se["cancel_requested"] else "关停状态异常回滚"
            return _abort_shutdown(conn, se_id, reason=reason, terminal_state=terminal, rollback_kind=kind)
        result = _complete_shutdown(conn, se)
        conn.commit()
        return result
    except Exception as exc:
        try:
            conn.rollback()
        except Exception:
            pass
        try:
            return _abort_shutdown(
                conn,
                se_id,
                reason=f"关停落库异常：{type(exc).__name__}: {exc}",
                terminal_state=SE_ERROR_ROLLBACK,
                rollback_kind="双痕迹/异常整笔回滚",
            )
        except Exception as rollback_exc:
            raise RaceError(f"关停失败且补偿回滚失败: {rollback_exc}; 原始错误: {exc}") from exc
    finally:
        conn.close()


def _wait_stack_terminal(conn: sqlite3.Connection, stack_id: int, timeout: float) -> sqlite3.Row | None:
    deadline = time.monotonic() + max(0.0, float(timeout))
    while True:
        row = _row(conn, "SELECT * FROM sequence_stack WHERE id=?", (stack_id,))
        if row is not None and row["state"] != STACK_WAITING:
            return row
        if time.monotonic() >= deadline:
            return None
        time.sleep(POLL_INTERVAL)


def _mark_stack_timeout(
    conn: sqlite3.Connection,
    *,
    stack_id: int,
    probe_envelope_id: int,
    shutdown_envelope_id: int,
    timeout: float,
) -> dict[str, Any]:
    _begin_immediate(conn)
    stack = _row(conn, "SELECT * FROM sequence_stack WHERE id=?", (stack_id,))
    if stack is None:
        conn.rollback()
        raise RaceError(f"先后栈项不存在: {stack_id}")
    if stack["state"] != STACK_WAITING:
        conn.rollback()
        return {"marked": False, "state": stack["state"]}

    ts, iso = _now_pair()
    cur = conn.execute(
        """
        UPDATE sequence_stack
           SET state=?, outcome_json=?, resolved_ts=?, resolved_at=?
         WHERE id=? AND state=?
        """,
        (STACK_TIMEOUT, _dumps({"timeout_sec": timeout}), ts, iso, stack_id, STACK_WAITING),
    )
    if cur.rowcount == 0:
        conn.rollback()
        latest = _row(conn, "SELECT state FROM sequence_stack WHERE id=?", (stack_id,))
        return {"marked": False, "state": latest["state"] if latest else None}

    conn.execute(
        """
        UPDATE probe_envelopes
           SET state=?, reason=?, settled_ts=?, settled_at=?
         WHERE id=?
        """,
        (PE_TIMEOUT, f"等待关停信封超过 {timeout}s", ts, iso, probe_envelope_id),
    )
    conn.execute(
        """
        UPDATE shutdown_envelopes
           SET cancel_requested=1, cancel_probe_envelope_id=?
         WHERE id=? AND state=?
        """,
        (probe_envelope_id, shutdown_envelope_id, SE_ACTIVE),
    )
    conn.commit()
    return {"marked": True, "state": STACK_TIMEOUT}


def _ensure_stack_timeout_rollback(
    conn: sqlite3.Connection,
    shutdown_envelope_id: int,
    timeout: float,
) -> dict[str, Any]:
    """超时路径也能独立完成补偿；若关停线程同时补偿，状态机会幂等返回终态。"""
    try:
        return _abort_shutdown(
            conn,
            shutdown_envelope_id,
            reason=f"先后栈等待关停超过 {timeout}s",
            terminal_state=SE_TIMEOUT_ROLLBACK,
            rollback_kind="先后栈超时整笔回滚",
        )
    except Exception as exc:  # noqa: BLE001
        try:
            conn.rollback()
        except Exception:
            pass
        return {"ok": False, "rolled_back": False, "rollback_error": f"{type(exc).__name__}: {exc}"}


def _coordinated_probe_result(conn: sqlite3.Connection, probe_envelope_id: int) -> dict[str, Any]:
    pe = _row(conn, "SELECT * FROM probe_envelopes WHERE id=?", (probe_envelope_id,))
    if pe is None:
        raise RaceError(f"探活信封不存在: {probe_envelope_id}")
    fp = None
    if pe["shutdown_envelope_id"]:
        fp = _row(
            conn,
            "SELECT * FROM read_fingerprints WHERE shutdown_envelope_id=? ORDER BY id DESC LIMIT 1",
            (pe["shutdown_envelope_id"],),
        )
    if fp is None:
        fp = _row(conn, "SELECT * FROM read_fingerprints WHERE pod_id=?", (pe["pod_id"],))
    return {
        "ok": pe["state"] == PE_DIGESTED,
        "strategy": STRATEGY,
        "strategy_code": STRATEGY_CODE,
        "arm": "关停优先",
        "ordered_by_stack": True,
        "shutdown_priority": True,
        "state": pe["state"],
        "color": pe["effective_color"],
        "fail_streak": pe["effective_fail_streak"],
        "requested_color": pe["requested_color"],
        "requested_fail_streak": pe["requested_fail_streak"],
        "probe_envelope_id": pe["id"],
        "stack_id": pe["stack_id"],
        "shutdown_envelope_id": pe["shutdown_envelope_id"],
        "fingerprint": dict(fp) if fp else None,
    }


def _apply_probe_direct(
    conn: sqlite3.Connection,
    pod: sqlite3.Row,
    probe_envelope_id: int,
    color: str,
    streak: int,
) -> dict[str, Any]:
    pod_id = pod["id"]
    ts, iso = _now_pair()
    stopped = pod["run_state"] == "已停止"
    effective_color = STOPPED_PROBE_COLOR if stopped else color
    effective_streak = 0 if stopped else streak
    state = PE_POST_STOP if stopped else PE_DIRECT
    reason = "无关停在途信封；舱已停止，按关停态校正" if stopped else "无关停在途信封；按运行态直接落袋"

    _upsert_current_probe(conn, pod_id, effective_color, effective_streak)
    outcome = {"effective_color": effective_color, "effective_fail_streak": effective_streak, "stopped": stopped}
    se = _row(conn, "SELECT * FROM shutdown_envelopes WHERE pod_id=? ORDER BY id DESC LIMIT 1", (pod_id,))
    linked_se_id = se["id"] if stopped and se is not None and se["state"] == SE_DONE else None
    conn.execute(
        """
        UPDATE probe_envelopes
           SET state=?, effective_color=?, effective_fail_streak=?, reason=?,
               result_json=?, settled_ts=?, settled_at=?, shutdown_envelope_id=?
         WHERE id=?
        """,
        (
            state,
            effective_color,
            effective_streak,
            reason,
            _dumps(outcome),
            ts,
            iso,
            linked_se_id,
            probe_envelope_id,
        ),
    )

    anchor = _select_fingerprint_anchor(conn, pod_id)
    fp_seed = build_fingerprint(conn, pod_id, **anchor)
    fp = upsert_fingerprint(conn, fp_seed)
    if anchor.get("shutdown_id"):
        conn.execute(
            "UPDATE shutdown_envelopes SET fingerprint_id=?, fingerprint_hash=? WHERE id=?",
            (fp["id"], fp["fingerprint_hash"], anchor["shutdown_id"]),
        )
    if anchor.get("rollback_id"):
        conn.execute(
            "UPDATE race_rollbacks SET fingerprint_hash=? WHERE id=?",
            (fp["fingerprint_hash"], anchor["rollback_id"]),
        )
    return {
        "ok": True,
        "strategy": STRATEGY,
        "strategy_code": STRATEGY_CODE,
        "arm": "关停优先",
        "ordered_by_stack": False,
        "collision": False,
        "state": state,
        "color": effective_color,
        "fail_streak": effective_streak,
        "requested_color": color,
        "requested_fail_streak": streak,
        "probe_envelope_id": probe_envelope_id,
        "stack_id": None,
        "shutdown_envelope_id": linked_se_id,
        "latest_shutdown_envelope_id": se["id"] if se else None,
        "fingerprint": fp,
    }


def write_probe(
    pod_id: int,
    color: str,
    fail_streak: int | None = None,
    *,
    timeout: float | None = None,
    hooks: dict[str, Callable[..., Any]] | None = None,
) -> dict[str, Any]:
    wait_timeout = DEFAULT_STACK_TIMEOUT if timeout is None else float(timeout)
    requested_streak = normalize_streak(color, fail_streak)
    conn = _connect_race()
    probe_envelope_id: int | None = None
    stack_id: int | None = None
    shutdown_id: int | None = None

    try:
        _begin_immediate(conn)
        pod = _row(conn, "SELECT * FROM pods WHERE id=?", (pod_id,))
        if pod is None:
            conn.rollback()
            raise LookupError(pod_id)

        ts, iso = _now_pair()
        envelope_no = _new_no("PE")
        cur = conn.execute(
            """
            INSERT INTO probe_envelopes(
              envelope_no, pod_id, requested_color, requested_fail_streak,
              state, created_ts, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (envelope_no, pod_id, color, requested_streak, PE_PENDING, ts, iso),
        )
        probe_envelope_id = cur.lastrowid

        active_se = _row(
            conn,
            "SELECT * FROM shutdown_envelopes WHERE pod_id=? AND state=? ORDER BY id DESC LIMIT 1",
            (pod_id, SE_ACTIVE),
        )
        if active_se is None:
            result = _apply_probe_direct(conn, pod, probe_envelope_id, color, requested_streak)
            conn.commit()
            return result

        shutdown_id = active_se["id"]
        pos_row = _row(
            conn,
            "SELECT COALESCE(MAX(position), 0) + 1 AS next_pos FROM sequence_stack WHERE shutdown_envelope_id=?",
            (shutdown_id,),
        )
        position = int(pos_row["next_pos"])
        stack_cur = conn.execute(
            """
            INSERT INTO sequence_stack(
              pod_id, shutdown_envelope_id, probe_envelope_id, position, state,
              deadline_ts, created_ts, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (pod_id, shutdown_id, probe_envelope_id, position, STACK_WAITING, time.time() + wait_timeout, ts, iso),
        )
        stack_id = stack_cur.lastrowid
        conn.execute(
            """
            UPDATE probe_envelopes
               SET state=?, shutdown_envelope_id=?, stack_id=?
             WHERE id=?
            """,
            (PE_STACKED, shutdown_id, stack_id, probe_envelope_id),
        )
        conn.commit()
    except LookupError:
        conn.close()
        raise
    except Exception:
        conn.rollback()
        conn.close()
        raise

    try:
        _call_hook(hooks, "after_stack_committed", stack_id)
        terminal = _wait_stack_terminal(conn, stack_id, wait_timeout)
        if terminal is None:
            mark = _mark_stack_timeout(
                conn,
                stack_id=stack_id,
                probe_envelope_id=probe_envelope_id,
                shutdown_envelope_id=shutdown_id,  # type: ignore[arg-type]
                timeout=wait_timeout,
            )
            if not mark.get("marked") and mark.get("state") == STACK_DIGESTED:
                return _coordinated_probe_result(conn, probe_envelope_id)
            abort_result = _ensure_stack_timeout_rollback(conn, shutdown_id, wait_timeout)  # type: ignore[arg-type]
            evidence = get_evidence(pod_id)
            raise RaceTimeout(
                f"探活等待先后栈超时（{wait_timeout}s），栈项与关停代次已整笔回滚",
                evidence={"mark": mark, "abort": abort_result, **evidence},
            )

        if terminal["state"] == STACK_DIGESTED:
            return _coordinated_probe_result(conn, probe_envelope_id)

        abort_result = None
        if terminal["state"] in (STACK_TIMEOUT, STACK_ABORTED):
            abort_result = _ensure_stack_timeout_rollback(conn, shutdown_id, wait_timeout)  # type: ignore[arg-type]
        evidence = get_evidence(pod_id)
        raise RaceTimeout(
            f"先后栈终态为 {terminal['state']}，探活信封已随代次回滚",
            evidence={"terminal_stack": dict(terminal), "abort": abort_result, **evidence},
        )
    finally:
        conn.close()


def rollback_double_trace(
    pod_id: int,
    *,
    shutdown_envelope_id: int | None = None,
    reason: str = "检测到已停止与旧运行探活色双痕迹",
) -> dict[str, Any]:
    conn = _connect_race()
    try:
        _begin_immediate(conn)
        pod = _row(conn, "SELECT * FROM pods WHERE id=?", (pod_id,))
        if pod is None:
            conn.rollback()
            raise LookupError(pod_id)

        if shutdown_envelope_id is None:
            se = _row(
                conn,
                "SELECT * FROM shutdown_envelopes WHERE pod_id=? ORDER BY id DESC LIMIT 1",
                (pod_id,),
            )
        else:
            se = _row(conn, "SELECT * FROM shutdown_envelopes WHERE id=? AND pod_id=?", (shutdown_envelope_id, pod_id))
        if se is None:
            conn.rollback()
            raise RaceError("缺少关停信封与关停前快照，不能可核回滚双痕迹")

        snapshot = json.loads(se["pre_snapshot_json"])
        dirty_probe = _row(conn, "SELECT * FROM probes WHERE pod_id=?", (pod_id,))
        ts, iso = _now_pair()

        rollback_pe_cur = conn.execute(
            """
            INSERT INTO probe_envelopes(
              envelope_no, pod_id, shutdown_envelope_id, requested_color,
              requested_fail_streak, effective_color, effective_fail_streak,
              state, reason, created_ts, settled_ts, created_at, settled_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                _new_no("PE-RB"),
                pod_id,
                se["id"],
                dirty_probe["color"] if dirty_probe else "缺失",
                int(dirty_probe["fail_streak"]) if dirty_probe else 0,
                snapshot["probe"]["color"] if snapshot.get("probe") else STOPPED_PROBE_COLOR,
                snapshot["probe"]["fail_streak"] if snapshot.get("probe") else 0,
                PE_DOUBLE_ROLLBACK,
                reason,
                ts,
                ts,
                iso,
                iso,
            ),
        )
        rollback_pe_id = rollback_pe_cur.lastrowid

        # 补偿探活信封也占一条终态栈位，使 fp.PE <-> fp.栈 严格互指；
        # 原始碰撞栈保留不动，整代栈序列仍可审计。
        pos_row = _row(
            conn,
            "SELECT COALESCE(MAX(position), 0) + 1 AS next_pos FROM sequence_stack WHERE shutdown_envelope_id=?",
            (se["id"],),
        )
        rb_stack_cur = conn.execute(
            """
            INSERT INTO sequence_stack(
              pod_id, shutdown_envelope_id, probe_envelope_id, position, state,
              outcome_json, created_ts, resolved_ts, created_at, resolved_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                pod_id,
                se["id"],
                rollback_pe_id,
                int(pos_row["next_pos"]),
                STACK_DOUBLE_ROLLBACK,
                _dumps({"reason": reason, "compensation": True}),
                ts,
                ts,
                iso,
                iso,
            ),
        )
        rollback_stack_id = rb_stack_cur.lastrowid
        conn.execute("UPDATE probe_envelopes SET stack_id=? WHERE id=?", (rollback_stack_id, rollback_pe_id))

        restore_snapshot(conn, snapshot)
        post_restore_snapshot = make_snapshot(conn, pod_id)

        conn.execute(
            "UPDATE shutdown_envelopes SET state=?, post_snapshot_json=? WHERE id=?",
            (SE_DOUBLE_ROLLBACK, _dumps(post_restore_snapshot), se["id"]),
        )

        rb_cur = conn.execute(
            """
            INSERT INTO race_rollbacks(
              rollback_no, pod_id, kind, shutdown_envelope_id, trigger_probe_envelope_id,
              pre_snapshot_json, detail_json, state, created_ts, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                _new_no("RB"),
                pod_id,
                "双痕迹补偿回滚",
                se["id"],
                rollback_pe_id,
                se["pre_snapshot_json"],
                _dumps({
                    "reason": reason,
                    "dirty_probe": dict(dirty_probe) if dirty_probe else None,
                    "compensation_stack_id": rollback_stack_id,
                }),
                "已恢复关停前快照",
                ts,
                iso,
            ),
        )
        rollback_id = rb_cur.lastrowid

        fp_seed = build_fingerprint(
            conn,
            pod_id,
            shutdown_id=se["id"],
            probe_envelope_id=rollback_pe_id,
            stack_id=rollback_stack_id,
            rollback_id=rollback_id,
            verdict="双痕迹回滚·已退回关停前快照",
        )
        fp = upsert_fingerprint(conn, fp_seed)
        conn.execute("UPDATE race_rollbacks SET fingerprint_hash=? WHERE id=?", (fp["fingerprint_hash"], rollback_id))
        conn.execute(
            "UPDATE shutdown_envelopes SET fingerprint_id=?, fingerprint_hash=? WHERE id=?",
            (fp["id"], fp["fingerprint_hash"], se["id"]),
        )
        conn.commit()
        return get_evidence(pod_id)
    finally:
        conn.close()


def wait_for_stack_row(shutdown_envelope_id: int, timeout: float = 2.0) -> bool:
    deadline = time.monotonic() + timeout
    conn = _connect_race()
    try:
        while time.monotonic() < deadline:
            row = _row(
                conn,
                "SELECT COUNT(*) AS c FROM sequence_stack WHERE shutdown_envelope_id=? AND state=?",
                (shutdown_envelope_id, STACK_WAITING),
            )
            if row and row["c"] > 0:
                return True
            time.sleep(POLL_INTERVAL)
        return False
    finally:
        conn.close()


def collide_shutdown_probe(
    pod_id: int,
    requested_color: str = "绿",
    fail_streak: int | None = None,
    *,
    stack_timeout: float = 2.0,
) -> dict[str, Any]:
    gate_ready = threading.Event()

    def after_gate(shutdown_envelope_id: int) -> None:
        gate_ready.set()
        wait_for_stack_row(shutdown_envelope_id, timeout=stack_timeout)

    hooks = {"after_gate_committed": after_gate}
    gate_wait_timeout = max(2.0, float(stack_timeout) + 1.0)
    with ThreadPoolExecutor(max_workers=2) as pool:
        stop_future = pool.submit(shutdown_pod, pod_id, hooks=hooks)
        if not gate_ready.wait(timeout=gate_wait_timeout):
            if stop_future.done():
                stop_result: Any = _future_value(stop_future)
            else:
                stop_result = {"ok": False, "error": f"关停信封闸门未在 {gate_wait_timeout}s 内落库"}
            probe_result: Any = {"ok": False, "error": "未提交探活，避免无闸门对砸"}
        else:
            probe_future = pool.submit(
                write_probe,
                pod_id,
                requested_color,
                fail_streak,
                timeout=stack_timeout,
            )
            stop_result = _future_value(stop_future)
            probe_result = _future_value(probe_future)

    return {
        "关停": stop_result,
        "探活": probe_result,
        "证据": get_evidence(pod_id),
    }


def _future_value(future: Any) -> Any:
    try:
        return future.result()
    except RaceTimeout as exc:
        return {"ok": False, "state": PE_TIMEOUT, "error": str(exc), "evidence": exc.evidence}
    except Exception as exc:  # noqa: BLE001 - fixture/API needs serializable failure
        return {"ok": False, "error": f"{type(exc).__name__}: {exc}"}


def drill_stack_timeout(
    pod_id: int,
    requested_color: str = "绿",
    *,
    probe_timeout: float = 0.05,
    release: threading.Event | None = None,
) -> dict[str, Any]:
    gate_ready = threading.Event()
    release_event = release or threading.Event()

    def after_gate(_: int) -> None:
        gate_ready.set()
        release_event.wait(timeout=5.0)

    with ThreadPoolExecutor(max_workers=1) as pool:
        stop_future = pool.submit(shutdown_pod, pod_id, hooks={"after_gate_committed": after_gate})
        if not gate_ready.wait(timeout=3.0):
            release_event.set()
            stop_result: Any = {"ok": False, "error": "关停闸门未就绪"}
            probe_result: Any = {"ok": False, "error": "未执行探活"}
        else:
            try:
                probe_result = write_probe(pod_id, requested_color, timeout=probe_timeout)
            except RaceTimeout as exc:
                probe_result = {"ok": False, "state": PE_TIMEOUT, "error": str(exc), "evidence": exc.evidence}
            release_event.set()
            stop_result = _future_value(stop_future)

    return {
        "关停": stop_result,
        "探活": probe_result,
        "证据": get_evidence(pod_id),
    }
