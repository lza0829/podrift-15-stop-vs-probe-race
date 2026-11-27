from __future__ import annotations

from fastapi import APIRouter

from app.db import db
from app.services.common import rows
from app.services.race import reconcile_all_fingerprints

router = APIRouter(tags=["舱体"])


@router.get("/舱体")
def list_pods():
    with db() as conn:
        reconcile_all_fingerprints(conn)
        return rows(
            conn.execute(
                """
                SELECT p.*, i.name AS image_name, i.tag AS image_tag, i.pull_state,
                       pr.color AS probe_color, pr.fail_streak,
                       rf.verdict AS fingerprint_verdict,
                       rf.fingerprint_hash,
                       rf.state AS fingerprint_state,
                       rf.shutdown_envelope_id,
                       rf.probe_envelope_id,
                       rf.stack_id
                FROM pods p
                LEFT JOIN images i ON i.id = p.image_id
                LEFT JOIN probes pr ON pr.pod_id = p.id
                LEFT JOIN read_fingerprints rf ON rf.pod_id = p.id
                ORDER BY p.id
                """
            )
        )
