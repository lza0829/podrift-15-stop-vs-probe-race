from __future__ import annotations

from fastapi import APIRouter
from pydantic import BaseModel

from app.db import db
from app.services.common import rows
from app.services.race import RaceError, RaceTimeout, write_probe

router = APIRouter(tags=["探针灯"])


class ProbePatch(BaseModel):
    color: str
    fail_streak: int | None = None
    timeout_sec: float | None = None


@router.get("/探针")
def list_probes():
    with db() as conn:
        return rows(
            conn.execute(
                """
                SELECT pr.*, p.name AS pod_name, p.run_state
                FROM probes pr JOIN pods p ON p.id = pr.pod_id
                ORDER BY pr.pod_id
                """
            )
        )


@router.post("/探针/{pod_id}")
def set_probe(pod_id: int, body: ProbePatch):
    try:
        return write_probe(pod_id, body.color, body.fail_streak, timeout=body.timeout_sec)
    except LookupError:
        return {"ok": False, "错误": "舱体不存在"}
    except RaceTimeout as exc:
        return {
            "ok": False,
            "state": "超时已回滚",
            "错误": str(exc),
            "evidence": exc.evidence,
        }
    except RaceError as exc:
        return {"ok": False, "state": "竞态处理失败", "错误": str(exc)}
