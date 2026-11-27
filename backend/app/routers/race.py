from __future__ import annotations

from fastapi import APIRouter
from pydantic import BaseModel

from app.db import db
from app.services.common import rows
from app.services.race import (
    collide_shutdown_probe,
    drill_stack_timeout,
    get_evidence,
    reconcile_all_fingerprints,
    reconcile_fingerprint,
    rollback_double_trace,
    verify_race,
)

router = APIRouter(tags=["关停探活竞态"])


class CollisionIn(BaseModel):
    pod_id: int
    color: str = "绿"
    fail_streak: int | None = None
    stack_timeout_sec: float = 2.0


class TimeoutDrillIn(BaseModel):
    pod_id: int
    color: str = "绿"
    probe_timeout_sec: float = 0.05


class RollbackIn(BaseModel):
    shutdown_envelope_id: int | None = None
    reason: str = "检测到已停止与旧运行探活色双痕迹"


@router.get("/竞态证据")
def race_evidence(pod_id: int | None = None):
    if pod_id is not None:
        try:
            return get_evidence(pod_id)
        except LookupError:
            return {"ok": False, "错误": "舱体不存在"}
    with db() as conn:
        reconcile_all_fingerprints(conn)
        return {
            "关停信封": rows(conn.execute("SELECT * FROM shutdown_envelopes ORDER BY id DESC LIMIT 100")),
            "探活信封": rows(conn.execute("SELECT * FROM probe_envelopes ORDER BY id DESC LIMIT 100")),
            "先后栈": rows(conn.execute("SELECT * FROM sequence_stack ORDER BY id DESC LIMIT 100")),
            "回滚记录": rows(conn.execute("SELECT * FROM race_rollbacks ORDER BY id DESC LIMIT 100")),
            "指纹格": rows(conn.execute("SELECT * FROM read_fingerprints ORDER BY pod_id")),
        }


@router.get("/竞态核验/{pod_id}")
def race_verification(pod_id: int):
    try:
        return verify_race(pod_id)
    except LookupError:
        return {"ok": False, "错误": "舱体不存在"}


@router.get("/指纹格")
def list_fingerprints(pod_id: int | None = None):
    with db() as conn:
        if pod_id is not None:
            try:
                fp = reconcile_fingerprint(conn, pod_id)
            except LookupError:
                return {"ok": False, "错误": "舱体不存在"}
            return fp
        return reconcile_all_fingerprints(conn)


@router.post("/指纹格/{pod_id}/重放")
def replay_fingerprint(pod_id: int):
    with db() as conn:
        try:
            first = reconcile_fingerprint(conn, pod_id, record_replay=True)
            conn.commit()
            # 再算一次确认幂等；第二次不记录为新的人工重放，避免一次点击 +2。
            second = reconcile_fingerprint(conn, pod_id)
            conn.commit()
            first["replay_recheck"] = {
                "repaired": bool(second.get("repaired")),
                "fingerprint_hash": second.get("fingerprint_hash"),
                "state": second.get("state"),
            }
            first["idempotent"] = not bool(second.get("repaired"))
            return first
        except LookupError:
            return {"ok": False, "错误": "舱体不存在"}


@router.post("/竞态/{pod_id}/回滚双痕迹")
def rollback_traces(pod_id: int, body: RollbackIn | None = None):
    body = body or RollbackIn()
    try:
        return rollback_double_trace(
            pod_id,
            shutdown_envelope_id=body.shutdown_envelope_id,
            reason=body.reason,
        )
    except LookupError:
        return {"ok": False, "错误": "舱体不存在"}
    except Exception as exc:
        return {"ok": False, "错误": f"{type(exc).__name__}: {exc}"}


@router.post("/竞态/同舱对砸")
def collision_fixture_endpoint(body: CollisionIn):
    try:
        return collide_shutdown_probe(
            body.pod_id,
            body.color,
            body.fail_streak,
            stack_timeout=body.stack_timeout_sec,
        )
    except LookupError:
        return {"ok": False, "错误": "舱体不存在"}


@router.post("/竞态/栈超时演练")
def timeout_drill_endpoint(body: TimeoutDrillIn):
    try:
        return drill_stack_timeout(
            body.pod_id,
            body.color,
            probe_timeout=body.probe_timeout_sec,
        )
    except LookupError:
        return {"ok": False, "错误": "舱体不存在"}
