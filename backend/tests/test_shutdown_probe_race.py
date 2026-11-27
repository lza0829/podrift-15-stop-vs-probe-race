from __future__ import annotations

import atexit
import json
import os
import shutil
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

# 必须在导入 app.config 前指定临时库，避免测试污染仓库 data/podrift.db。
# 放到工作区 data 下也可避开部分环境 /tmp 上 WAL 切换异常缓慢的问题。
_BACKEND = Path(__file__).resolve().parents[1]
_TEST_PARENT = _BACKEND.parent / "data" / "test-runs"
_TEST_PARENT.mkdir(parents=True, exist_ok=True)
_TEST_ROOT = Path(tempfile.mkdtemp(prefix="race-", dir=_TEST_PARENT))
atexit.register(shutil.rmtree, _TEST_ROOT, ignore_errors=True)
os.environ["PODRIFT_DB"] = str(_TEST_ROOT / "import-time.db")

sys.path.insert(0, str(_BACKEND))

import app.config as config_module  # noqa: E402
import app.db as db_module  # noqa: E402
from app.db import connect, init_schema  # noqa: E402
from app.seed import seed_if_empty  # noqa: E402
from app.services.race import (  # noqa: E402
    PE_DIRECT,
    PE_DIGESTED,
    SE_ACTIVE,
    SE_DONE,
    STACK_DIGESTED,
    STACK_TIMEOUT,
    STRATEGY,
    STRATEGY_CODE,
    _verify_race,
    collide_shutdown_probe,
    drill_stack_timeout,
    make_snapshot,
    reconcile_fingerprint,
    rollback_double_trace,
    shutdown_pod,
    verify_race,
    write_probe,
)

try:  # HTTP 夹具是附加项；核心竞态夹具只依赖标准库 + sqlite。
    import httpx  # noqa: F401
    from fastapi.testclient import TestClient  # noqa: F401
    HAS_HTTP_FIXTURE = True
except Exception:  # pragma: no cover - 取决于评测镜像是否带 httpx
    HAS_HTTP_FIXTURE = False


class RaceFixtureCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tempdir = tempfile.TemporaryDirectory(prefix="one-case-", dir=_TEST_ROOT)
        self.db_path = Path(self.tempdir.name) / "race.db"
        self._old_db_path = db_module.DB_PATH
        self._old_config_path = config_module.DB_PATH
        db_module.DB_PATH = self.db_path
        config_module.DB_PATH = self.db_path

        conn = connect()
        init_schema(conn)
        conn.close()
        seed_if_empty()
        self._reset_pod_one()

    def tearDown(self) -> None:
        db_module.DB_PATH = self._old_db_path
        config_module.DB_PATH = self._old_config_path
        self.tempdir.cleanup()

    def _reset_pod_one(self) -> None:
        conn = connect()
        conn.execute("UPDATE pods SET run_state='运行中' WHERE id=1")
        conn.execute("UPDATE probes SET color='绿', fail_streak=0, updated_at='fixture' WHERE pod_id=1")
        conn.execute("UPDATE quotas SET cpu_used=1.2, mem_used_mb=768 WHERE id=1")
        conn.commit()
        conn.close()

    def _db(self):
        conn = connect()
        conn.row_factory = db_module.sqlite3.Row
        return conn

    def _assert_fingerprint_mutual_proof(self, pod_id: int) -> dict:
        conn = self._db()
        try:
            fp = conn.execute("SELECT * FROM read_fingerprints WHERE pod_id=?", (pod_id,)).fetchone()
            self.assertIsNotNone(fp, "缺少对读屏指纹格")
            fp = dict(fp)
            self.assertEqual(fp["state"], "完整")
            self.assertTrue(fp["shutdown_envelope_id"])
            self.assertTrue(fp["probe_envelope_id"])
            self.assertTrue(fp["stack_id"])

            canonical = json.loads(fp["canonical_json"])
            self.assertEqual(
                __import__("hashlib").sha256(
                    json.dumps(canonical, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
                ).hexdigest(),
                fp["fingerprint_hash"],
            )
            self.assertEqual(canonical["strategy_code"], STRATEGY_CODE)
            self.assertEqual(canonical["shutdown_envelope"]["id"], fp["shutdown_envelope_id"])
            self.assertEqual(canonical["probe_envelope"]["id"], fp["probe_envelope_id"])
            self.assertEqual(canonical["sequence_stack"]["id"], fp["stack_id"])

            se = conn.execute("SELECT * FROM shutdown_envelopes WHERE id=?", (fp["shutdown_envelope_id"],)).fetchone()
            pe = conn.execute("SELECT * FROM probe_envelopes WHERE id=?", (fp["probe_envelope_id"],)).fetchone()
            st = conn.execute("SELECT * FROM sequence_stack WHERE id=?", (fp["stack_id"],)).fetchone()
            self.assertIsNotNone(se)
            self.assertIsNotNone(pe)
            self.assertIsNotNone(st)
            se, pe, st = dict(se), dict(pe), dict(st)

            self.assertEqual(pe["shutdown_envelope_id"], se["id"])
            self.assertEqual(pe["stack_id"], st["id"])
            self.assertEqual(st["probe_envelope_id"], pe["id"])
            self.assertEqual(st["shutdown_envelope_id"], se["id"])
            self.assertEqual(se["fingerprint_hash"], fp["fingerprint_hash"])

            pod = conn.execute("SELECT run_state FROM pods WHERE id=?", (pod_id,)).fetchone()
            probe = conn.execute("SELECT color, fail_streak FROM probes WHERE pod_id=?", (pod_id,)).fetchone()
            self.assertEqual(canonical["read_model"]["run_state"], pod["run_state"])
            self.assertEqual(canonical["read_model"]["probe_color"], probe["color"])
            self.assertEqual(canonical["read_model"]["probe_fail_streak"], probe["fail_streak"])
            return fp
        finally:
            conn.close()

    def test_collision_covers_envelopes_stack_and_fingerprint_cell(self):
        result = collide_shutdown_probe(1, "绿", 0, stack_timeout=2.0)

        stop = result["关停"]
        probe = result["探活"]
        self.assertEqual(stop["status"], "已完成")
        self.assertEqual(stop["state"], SE_DONE)
        self.assertEqual(probe["state"], PE_DIGESTED)
        self.assertEqual(probe["color"], "灰")
        self.assertEqual(probe["fail_streak"], 0)
        self.assertTrue(stop["digested_stack_ids"])
        self.assertEqual(probe["stack_id"], stop["digested_stack_ids"][-1])

        conn = self._db()
        try:
            pod = conn.execute("SELECT run_state FROM pods WHERE id=1").fetchone()
            current_probe = conn.execute("SELECT color, fail_streak FROM probes WHERE pod_id=1").fetchone()
            stack = conn.execute("SELECT state FROM sequence_stack WHERE pod_id=1").fetchall()
            shutdown = conn.execute("SELECT state FROM shutdown_envelopes WHERE pod_id=1").fetchone()
            self.assertEqual(pod["run_state"], "已停止")
            self.assertEqual((current_probe["color"], current_probe["fail_streak"]), ("灰", 0))
            self.assertEqual(shutdown["state"], SE_DONE)
            self.assertEqual([r["state"] for r in stack], [STACK_DIGESTED])
        finally:
            conn.close()

        fp = self._assert_fingerprint_mutual_proof(1)
        self.assertIn("关停优先", fp["verdict"])
        verification = result["证据"]["核验"]
        self.assertTrue(verification["ok"], verification)
        self.assertIn("关停优先成立", verification["conclusion"])
        canonical = json.loads(fp["canonical_json"])
        self.assertNotIn("探活抢先", fp["verdict"])
        self.assertNotIn("探活抢先", canonical["strategy"])

    def test_stack_timeout_rolls_back_to_pre_shutdown_snapshot(self):
        result = drill_stack_timeout(1, "红", probe_timeout=0.03)

        self.assertFalse(result["探活"]["ok"])
        self.assertEqual(result["探活"]["state"], "超时已回滚")
        self.assertEqual(result["关停"]["state"], "超时整笔回滚")
        self.assertTrue(result["关停"]["rolled_back"])

        conn = self._db()
        try:
            pod = dict(conn.execute("SELECT * FROM pods WHERE id=1").fetchone())
            probe = dict(conn.execute("SELECT * FROM probes WHERE pod_id=1").fetchone())
            quota = dict(conn.execute("SELECT * FROM quotas WHERE id=1").fetchone())
            stack = conn.execute("SELECT state FROM sequence_stack WHERE pod_id=1").fetchall()
            rollback = conn.execute("SELECT * FROM race_rollbacks WHERE pod_id=1").fetchone()
            se = conn.execute("SELECT * FROM shutdown_envelopes WHERE pod_id=1").fetchone()
            self.assertEqual(pod["run_state"], "运行中")
            self.assertEqual((probe["color"], probe["fail_streak"]), ("绿", 0))
            self.assertEqual(quota["cpu_used"], 1.2)
            self.assertEqual(quota["mem_used_mb"], 768)
            self.assertEqual([r["state"] for r in stack], [STACK_TIMEOUT])
            self.assertIsNotNone(rollback)
            self.assertEqual(se["cancel_requested"], 1)

            snapshot = json.loads(rollback["pre_snapshot_json"])
            self.assertEqual(snapshot["pod"]["run_state"], pod["run_state"])
            self.assertEqual(snapshot["probe"]["color"], probe["color"])
            self.assertEqual(snapshot["quota"]["cpu_used"], quota["cpu_used"])
        finally:
            conn.close()

        fp = self._assert_timeout_fingerprint()
        self.assertIn("超时", fp["verdict"])
        self.assertIn("回滚", fp["verdict"])
        verification = result["证据"]["核验"]
        self.assertTrue(verification["ok"], verification)

        # 读侧重放必须幂等，不能第二次又把完整指纹改脏。
        with self._db() as replay_conn:
            second = reconcile_fingerprint(replay_conn, 1)
            replay_conn.commit()
            self.assertFalse(second["repaired"])
            self.assertEqual(second["fingerprint_hash"], fp["fingerprint_hash"])

    def _assert_timeout_fingerprint(self) -> dict:
        conn = self._db()
        try:
            fp = dict(conn.execute("SELECT * FROM read_fingerprints WHERE pod_id=1").fetchone())
            self.assertEqual(fp["state"], "完整")
            self.assertIsNotNone(fp["rollback_id"])
            rb = conn.execute("SELECT * FROM race_rollbacks WHERE id=?", (fp["rollback_id"],)).fetchone()
            self.assertIsNotNone(rb)
            self.assertEqual(rb["fingerprint_hash"], fp["fingerprint_hash"])
            return fp
        finally:
            conn.close()

    def test_followup_probe_after_timeout_keeps_anchor_mutual_proof(self):
        drill_stack_timeout(1, "红", probe_timeout=0.03)

        # 回滚后舱已恢复运行；这个新探活属于后继直接写口，不能伪装成旧 SE 的栈内 PE。
        followup = write_probe(1, "红", 2, timeout=1.0)
        self.assertEqual(followup["state"], PE_DIRECT)
        self.assertIsNone(followup["shutdown_envelope_id"])
        self.assertIsNone(followup["stack_id"])

        verification = verify_race(1)
        self.assertTrue(verification["ok"], verification)

        conn = self._db()
        try:
            fp = dict(conn.execute("SELECT * FROM read_fingerprints WHERE pod_id=1").fetchone())
            rb = dict(conn.execute("SELECT * FROM race_rollbacks WHERE id=?", (fp["rollback_id"],)).fetchone())
            anchor_pe = dict(conn.execute("SELECT * FROM probe_envelopes WHERE id=?", (fp["probe_envelope_id"],)).fetchone())
            latest_pe = dict(conn.execute("SELECT * FROM probe_envelopes WHERE id=?", (followup["probe_envelope_id"],)).fetchone())
            canonical = json.loads(fp["canonical_json"])

            # 顶层锚点仍然严格指向回滚触发 PE + 终态栈，后继 PE 单独进入哈希证据。
            self.assertEqual(fp["probe_envelope_id"], rb["trigger_probe_envelope_id"])
            self.assertEqual(anchor_pe["shutdown_envelope_id"], fp["shutdown_envelope_id"])
            self.assertEqual(anchor_pe["stack_id"], fp["stack_id"])
            self.assertIsNotNone(fp["stack_id"])
            self.assertIsNone(latest_pe["shutdown_envelope_id"])
            self.assertIsNone(latest_pe["stack_id"])
            self.assertEqual(canonical["latest_probe_envelope"]["id"], followup["probe_envelope_id"])
            self.assertEqual(canonical["read_model"]["probe_color"], "红")
            self.assertIn(
                followup["probe_envelope_id"],
                [item["id"] for item in canonical["later_probe_envelopes"]],
            )
        finally:
            conn.close()

        with self._db() as replay_conn:
            again = reconcile_fingerprint(replay_conn, 1)
            replay_conn.commit()
            self.assertFalse(again["repaired"])
            self.assertEqual(again["probe_envelope_id"], fp["probe_envelope_id"])
            self.assertEqual(again["stack_id"], fp["stack_id"])
            self.assertEqual(again["rollback_id"], fp["rollback_id"])

    def test_new_collision_after_rollback_anchors_new_generation_without_stale_rb(self):
        drill_stack_timeout(1, "红", probe_timeout=0.03)
        result = collide_shutdown_probe(1, "绿", 0)

        self.assertEqual(result["关停"]["state"], SE_DONE)
        verification = verify_race(1)
        self.assertTrue(verification["ok"], verification)

        conn = self._db()
        try:
            fp = dict(conn.execute("SELECT * FROM read_fingerprints WHERE pod_id=1").fetchone())
            latest_se = conn.execute("SELECT MAX(id) AS id FROM shutdown_envelopes WHERE pod_id=1").fetchone()["id"]
            rb_for_latest = conn.execute(
                "SELECT id FROM race_rollbacks WHERE shutdown_envelope_id=?",
                (latest_se,),
            ).fetchone()
            self.assertEqual(fp["shutdown_envelope_id"], latest_se)
            self.assertIsNone(fp["rollback_id"])
            self.assertIsNone(rb_for_latest)
            self.assertTrue(fp["probe_envelope_id"])
            self.assertTrue(fp["stack_id"])

            canonical = json.loads(fp["canonical_json"])
            self.assertEqual(canonical["shutdown_envelope"]["id"], latest_se)
            self.assertIsNone(canonical["rollback"])
        finally:
            conn.close()

    def test_double_trace_can_roll_back_to_shutdown_snapshot(self):
        collide_shutdown_probe(1, "绿", 0)

        dirty = self._db()
        dirty.execute("UPDATE pods SET run_state='已停止' WHERE id=1")
        dirty.execute("UPDATE probes SET color='红', fail_streak=99 WHERE pod_id=1")
        dirty.execute(
            "UPDATE read_fingerprints SET state='脏', canonical_json=?, fingerprint_hash='dirty' WHERE pod_id=1",
            ('{"broken": true}',),
        )
        dirty.commit()
        dirty.close()

        evidence = rollback_double_trace(1, reason="夹具：人为挂出已停止+探活红双痕迹")
        self.assertTrue(evidence["回滚记录"])
        self.assertEqual(evidence["当前指纹格"]["state"], "完整")
        self.assertIn("双痕迹回滚", evidence["当前指纹格"]["verdict"])
        self.assertTrue(evidence["核验"]["ok"], evidence["核验"])

        conn = self._db()
        try:
            pod = conn.execute("SELECT run_state FROM pods WHERE id=1").fetchone()
            probe = conn.execute("SELECT color, fail_streak FROM probes WHERE pod_id=1").fetchone()
            self.assertEqual(pod["run_state"], "运行中")
            self.assertEqual((probe["color"], probe["fail_streak"]), ("绿", 0))
            states = [r["state"] for r in conn.execute("SELECT state FROM probe_envelopes WHERE pod_id=1")]
            self.assertIn("双痕迹回滚", states)
        finally:
            conn.close()

        fp = self._assert_rollback_fingerprint("双痕迹回滚")
        with self._db() as replay_conn:
            again = reconcile_fingerprint(replay_conn, 1)
            replay_conn.commit()
            self.assertFalse(again["repaired"])
            self.assertEqual(again["fingerprint_hash"], fp["fingerprint_hash"])

    def _assert_rollback_fingerprint(self, verdict_part: str) -> dict:
        conn = self._db()
        try:
            fp = dict(conn.execute("SELECT * FROM read_fingerprints WHERE pod_id=1").fetchone())
            self.assertEqual(fp["state"], "完整")
            self.assertIn(verdict_part, fp["verdict"])
            self.assertIsNotNone(fp["rollback_id"])
            canonical = json.loads(fp["canonical_json"])
            self.assertEqual(canonical["rollback"]["id"], fp["rollback_id"])
            self.assertEqual(canonical["shutdown_envelope"]["id"], fp["shutdown_envelope_id"])
            self.assertEqual(
                canonical["rollback"]["trigger_probe_envelope_id"],
                fp["probe_envelope_id"],
            )

            pe = conn.execute(
                "SELECT stack_id, shutdown_envelope_id FROM probe_envelopes WHERE id=?",
                (fp["probe_envelope_id"],),
            ).fetchone()
            st = conn.execute(
                "SELECT probe_envelope_id, shutdown_envelope_id FROM sequence_stack WHERE id=?",
                (fp["stack_id"],),
            ).fetchone()
            self.assertIsNotNone(pe)
            self.assertIsNotNone(st)
            self.assertEqual(pe["stack_id"], fp["stack_id"])
            self.assertEqual(pe["shutdown_envelope_id"], fp["shutdown_envelope_id"])
            self.assertEqual(st["probe_envelope_id"], fp["probe_envelope_id"])
            self.assertEqual(st["shutdown_envelope_id"], fp["shutdown_envelope_id"])
            return fp
        finally:
            conn.close()

    def test_half_dirty_fingerprint_is_replayable_and_repaired(self):
        collide_shutdown_probe(1, "绿", 0)
        original = self._assert_fingerprint_mutual_proof(1)

        conn = self._db()
        conn.execute(
            """
            UPDATE read_fingerprints
               SET state='半截写入', canonical_json='{"format": "podrift-race',
                   fingerprint_hash='half-written', shutdown_envelope_id=NULL,
                   probe_envelope_id=NULL, stack_id=NULL
             WHERE pod_id=1
            """
        )
        conn.commit()
        repaired = reconcile_fingerprint(conn, 1)
        conn.commit()
        conn.close()

        self.assertTrue(repaired["repaired"])
        self.assertTrue(repaired["replayable"])
        self.assertEqual(repaired["state"], "完整")
        self.assertEqual(repaired["fingerprint_hash"], original["fingerprint_hash"])
        self.assertEqual(repaired["shutdown_envelope_id"], original["shutdown_envelope_id"])
        self.assertEqual(repaired["probe_envelope_id"], original["probe_envelope_id"])
        self.assertEqual(repaired["stack_id"], original["stack_id"])
        self._assert_fingerprint_mutual_proof(1)

        conn = self._db()
        second = reconcile_fingerprint(conn, 1)
        conn.commit()
        conn.close()
        self.assertFalse(second["repaired"])

    def test_concurrent_first_reconcile_uses_atomic_upsert(self):
        conn = self._db()
        cur = conn.execute(
            "INSERT INTO pods(name, image_id, run_state, cpu_quota, mem_quota_mb) "
            "VALUES ('race-concurrent-fp', 1, '运行中', 0.1, 64)"
        )
        pid = cur.lastrowid
        conn.execute("INSERT INTO probes(pod_id, color, fail_streak) VALUES (?, '绿', 0)", (pid,))
        conn.commit()
        conn.close()

        barrier = Barrier(8)

        def reconcile_in_worker():
            barrier.wait(timeout=5)
            worker_conn = connect()
            try:
                fp = reconcile_fingerprint(worker_conn, pid)
                worker_conn.commit()
                return fp["id"]
            finally:
                worker_conn.close()

        with ThreadPoolExecutor(max_workers=8) as pool:
            fp_ids = list(pool.map(lambda _: reconcile_in_worker(), range(8)))

        self.assertEqual(len(set(fp_ids)), 1, fp_ids)
        conn = self._db()
        try:
            count = conn.execute("SELECT COUNT(*) AS c FROM read_fingerprints WHERE pod_id=?", (pid,)).fetchone()["c"]
            self.assertEqual(count, 1)
            verification = _verify_race(conn, pid)
            self.assertTrue(verification["ok"], verification)
        finally:
            conn.close()

    def test_plain_running_pod_verification_does_not_require_race_envelope(self):
        result = verify_race(2)
        self.assertTrue(result["ok"], result)
        self.assertIn("自洽", result["conclusion"])

    def test_uncontrolled_parallel_pairs_never_leave_contradictory_read_model(self):
        # 多造若干运行中舱，用 Barrier 让关停/探活服务调用尽量同时进入。
        conn = self._db()
        pod_ids = []
        for idx in range(6):
            cur = conn.execute(
                "INSERT INTO pods(name, image_id, run_state, cpu_quota, mem_quota_mb) VALUES (?, 1, '运行中', 0.1, 64)",
                (f"race-hammer-{idx}",),
            )
            pid = cur.lastrowid
            conn.execute("INSERT INTO probes(pod_id, color, fail_streak) VALUES (?, '绿', 0)", (pid,))
            pod_ids.append(pid)
        conn.commit()
        conn.close()

        barrier = __import__("threading").Barrier(2)

        def stop(pid: int):
            barrier.wait(timeout=5)
            return shutdown_pod(pid)

        def probe(pid: int):
            barrier.wait(timeout=5)
            return write_probe(pid, "红", 1, timeout=2.0)

        for pid in pod_ids:
            barrier.reset()
            with ThreadPoolExecutor(max_workers=2) as pool:
                f_stop = pool.submit(stop, pid)
                f_probe = pool.submit(probe, pid)
                stop_result = f_stop.result(timeout=5)
                probe_result = f_probe.result(timeout=5)
            self.assertIn(stop_result["status"], ("已完成", "失败"))
            self.assertIn(probe_result["ok"], (True, False))

            conn = self._db()
            try:
                pod = conn.execute("SELECT run_state FROM pods WHERE id=?", (pid,)).fetchone()
                current = conn.execute("SELECT color FROM probes WHERE pod_id=?", (pid,)).fetchone()
                waiting = conn.execute(
                    "SELECT COUNT(*) AS c FROM sequence_stack WHERE pod_id=? AND state='等待关停'",
                    (pid,),
                ).fetchone()["c"]
                self.assertEqual(waiting, 0)
                if pod["run_state"] == "已停止":
                    self.assertEqual(current["color"], "灰")
                else:
                    self.assertIn(current["color"], ("绿", "红", "灰"))
                fp = reconcile_fingerprint(conn, pid)
                conn.commit()
                self.assertNotEqual(fp["state"], "脏")
                verification = _verify_race(conn, pid)
                self.assertTrue(verification["ok"], verification)
            finally:
                conn.close()

    @unittest.skipUnless(HAS_HTTP_FIXTURE, "需要 fastapi.testclient 与 httpx")
    def test_fastapi_align_and_collision_routes_expose_mutual_proof(self):
        from app.main import app

        with TestClient(app) as client:
            response = client.post("/api/竞态/同舱对砸", json={"pod_id": 1, "color": "绿", "stack_timeout_sec": 2})
            self.assertEqual(response.status_code, 200)
            payload = response.json()
            self.assertEqual(payload["关停"]["status"], "已完成")
            self.assertEqual(payload["探活"]["color"], "灰")

            align = client.get("/api/对读")
            self.assertEqual(align.status_code, 200)
            body = align.json()
            row = next(r for r in body["舱体投影"] if r["id"] == 1)
            self.assertEqual(row["run_state"], "已停止")
            self.assertEqual(row["probe_color"], "灰")
            self.assertEqual(row["fingerprint_state"], "完整")
            self.assertTrue(row["shutdown_envelope_id"])
            self.assertTrue(row["probe_envelope_id"])
            self.assertTrue(row["stack_id"])

            evidence = client.get("/api/竞态证据", params={"pod_id": 1})
            self.assertEqual(evidence.status_code, 200)
            self.assertEqual(len(evidence.json()["关停信封"]), 1)
            self.assertEqual(len(evidence.json()["先后栈"]), 1)

            verification = client.get("/api/竞态核验/1")
            self.assertEqual(verification.status_code, 200)
            self.assertTrue(verification.json()["ok"], verification.json())

            # 真实启停单路由也必须走同一关停信封；重复停止由状态机幂等处理。
            stop_order = client.post("/api/启停单", json={"pod_id": 2, "action": "停止"})
            self.assertEqual(stop_order.status_code, 200)
            self.assertEqual(stop_order.json()["state"], SE_DONE)

            # 关停后的正常重启不在“关停 vs 探活”范围内，但后继探活不能破坏旧代次互证。
            start_order = client.post("/api/启停单", json={"pod_id": 1, "action": "启动"})
            self.assertEqual(start_order.status_code, 200)
            self.assertEqual(start_order.json()["status"], "已完成", start_order.json())
            probe_after_start = client.post(
                "/api/探针/1",
                json={"color": "红", "fail_streak": 2},
            )
            self.assertEqual(probe_after_start.status_code, 200)
            probe_body = probe_after_start.json()
            self.assertTrue(probe_body["ok"], probe_body)
            self.assertEqual(probe_body["state"], PE_DIRECT)
            self.assertEqual(probe_body["color"], "红")

            reverify = client.get("/api/竞态核验/1")
            self.assertTrue(reverify.json()["ok"], reverify.json())

    @unittest.skipUnless(HAS_HTTP_FIXTURE, "需要 fastapi.testclient 与 httpx")
    def test_http_probe_timeout_maps_abandoned_gate_to_durable_rollback(self):
        from app.main import app

        conn = self._db()
        snapshot = make_snapshot(conn, 1)
        now_ts = __import__("time").time()
        conn.execute(
            """
            INSERT INTO shutdown_envelopes(
              envelope_no, pod_id, epoch, strategy, state, pre_snapshot_json,
              cancel_requested, created_ts, created_at
            ) VALUES ('SE-HTTP-ABANDON-1', 1, 99, ?, ?, ?, 0, ?, ?)
            """,
            (
                STRATEGY,
                SE_ACTIVE,
                __import__("json").dumps(snapshot, ensure_ascii=False, sort_keys=True),
                now_ts,
                "http-fixture",
            ),
        )
        conn.commit()
        conn.close()

        with TestClient(app) as client:
            response = client.post(
                "/api/探针/1",
                json={"color": "红", "fail_streak": 1, "timeout_sec": 0.03},
            )
            self.assertEqual(response.status_code, 200)
            body = response.json()
            self.assertFalse(body["ok"], body)
            self.assertEqual(body["state"], "超时已回滚")
            self.assertTrue(body["evidence"]["abort"]["rolled_back"], body)

            verification = client.get("/api/竞态核验/1")
            self.assertEqual(verification.status_code, 200)
            self.assertTrue(verification.json()["ok"], verification.json())

    @unittest.skipUnless(HAS_HTTP_FIXTURE, "需要 fastapi.testclient 与 httpx")
    def test_replay_route_reports_half_fingerprint_repair_and_idempotence(self):
        from app.main import app

        collide_shutdown_probe(1, "绿", 0)
        conn = self._db()
        conn.execute(
            "UPDATE read_fingerprints SET state='半截写入', canonical_json=?, fingerprint_hash='half-http' WHERE pod_id=1",
            ('{"broken": true}',),
        )
        conn.commit()
        conn.close()

        with TestClient(app) as client:
            first = client.post("/api/指纹格/1/重放")
            self.assertEqual(first.status_code, 200)
            body = first.json()
            self.assertTrue(body["repaired"], body)
            self.assertTrue(body["idempotent"], body)
            self.assertEqual(body["state"], "完整")
            self.assertGreaterEqual(body["replay_count"], 1)
            self.assertIsNotNone(body["last_replayed_at"])

            second = client.post("/api/指纹格/1/重放")
            self.assertEqual(second.status_code, 200)
            second_body = second.json()
            self.assertFalse(second_body["repaired"], second_body)
            self.assertTrue(second_body["idempotent"], second_body)
            # 第二次是另一次人工点击，应再记一次重放；接口内部幂等复检不重复计数。
            self.assertEqual(second_body["replay_count"], body["replay_count"] + 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
