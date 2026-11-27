from __future__ import annotations

from fastapi import APIRouter

from app.db import db
from app.services.common import rows
from app.services.race import STRATEGY, reconcile_all_fingerprints

router = APIRouter(tags=["对读屏"])


@router.get("/对读")
def align_view():
    with db() as conn:
        # 读侧先按关停/探活信封重放并修复半截指纹，保证屏幕格可重放、可互证。
        fingerprints = reconcile_all_fingerprints(conn)
        pods = rows(
            conn.execute(
                """
                SELECT p.id, p.name, p.run_state, pr.color AS probe_color, pr.fail_streak,
                       i.pull_state, o.status AS last_order_status, o.note AS last_order_note,
                       rf.state AS fingerprint_state,
                       rf.verdict AS fingerprint_verdict,
                       rf.fingerprint_hash,
                       rf.shutdown_envelope_id,
                       rf.probe_envelope_id,
                       rf.stack_id,
                       rf.rollback_id
                FROM pods p
                LEFT JOIN probes pr ON pr.pod_id = p.id
                LEFT JOIN images i ON i.id = p.image_id
                LEFT JOIN read_fingerprints rf ON rf.pod_id = p.id
                LEFT JOIN start_orders o ON o.id = (
                  SELECT MAX(id) FROM start_orders WHERE pod_id = p.id
                )
                ORDER BY p.id
                """
            )
        )
        quota_row = conn.execute("SELECT * FROM quotas WHERE id=1").fetchone()
        policy_row = conn.execute("SELECT * FROM restart_policy WHERE id=1").fetchone()
        quota = dict(quota_row) if quota_row else {}
        policy = dict(policy_row) if policy_row else {}
        return {
            "竞态策略": STRATEGY,
            "舱体投影": pods,
            "指纹格": fingerprints,
            "配额": quota,
            "重启策": policy,
        }
