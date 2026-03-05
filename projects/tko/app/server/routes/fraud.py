"""
Fraud queue API routes.

GET  /api/queue          - List pending RED/YELLOW transactions
GET  /api/stats          - KPI summary (counts by label, avg score)
POST /api/decide/{tx_id} - Set final_decision (CLEARED | CONFIRMED_FRAUD)
GET  /api/health         - Health check
"""
from fastapi import APIRouter, HTTPException
from pydantic import BaseModel
import psycopg2.extras
from ..db import get_connection

router = APIRouter()


class DecisionRequest(BaseModel):
    decision: str  # "CLEARED" | "CONFIRMED_FRAUD"


def _rows_to_dicts(cur) -> list[dict]:
    cols = [d.name for d in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


@router.get("/health")
def health():
    return {"status": "ok"}



@router.get("/queue")
def get_queue():
    """Return all pending transactions (no final_decision yet), highest risk first."""
    try:
        conn = get_connection()
        cur  = conn.cursor()
        cur.execute("""
            SELECT
                transaction_id,
                user_id,
                risk_score,
                risk_label,
                automated_action,
                explanation,
                flagged_at,
                final_decision
            FROM real_time_fraud_triage
            WHERE final_decision IS NULL
              AND risk_label IN ('RED', 'YELLOW')
            ORDER BY risk_score DESC
            LIMIT 200
        """)
        rows = _rows_to_dicts(cur)
        cur.close()
        conn.close()
        # Convert datetimes to strings for JSON serialisation
        for r in rows:
            if r.get("flagged_at"):
                r["flagged_at"] = r["flagged_at"].isoformat()
        return {"transactions": rows, "count": len(rows)}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/stats")
def get_stats():
    """Return KPI summary counts."""
    try:
        conn = get_connection()
        cur  = conn.cursor()
        cur.execute("""
            SELECT
                COUNT(*)                                     AS total,
                COUNT(*) FILTER (WHERE risk_label = 'RED')  AS red_count,
                COUNT(*) FILTER (WHERE risk_label = 'YELLOW') AS yellow_count,
                ROUND(AVG(risk_score)::numeric, 3)           AS avg_score,
                COUNT(*) FILTER (WHERE final_decision IS NULL
                    AND risk_label IN ('RED','YELLOW'))       AS pending_count,
                COUNT(*) FILTER (WHERE final_decision = 'CONFIRMED_FRAUD') AS confirmed_fraud,
                COUNT(*) FILTER (WHERE final_decision = 'CLEARED')         AS cleared
            FROM real_time_fraud_triage
        """)
        row  = cur.fetchone()
        cols = [d.name for d in cur.description]
        cur.close()
        conn.close()
        return dict(zip(cols, row))
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/decide/{transaction_id}")
def set_decision(transaction_id: str, body: DecisionRequest):
    """Mark a transaction as CLEARED or CONFIRMED_FRAUD."""
    if body.decision not in ("CLEARED", "CONFIRMED_FRAUD"):
        raise HTTPException(status_code=400, detail="decision must be CLEARED or CONFIRMED_FRAUD")
    try:
        conn = get_connection()
        cur  = conn.cursor()
        cur.execute(
            "UPDATE real_time_fraud_triage SET final_decision = %s WHERE transaction_id = %s",
            (body.decision, transaction_id),
        )
        if cur.rowcount == 0:
            conn.rollback()
            cur.close()
            conn.close()
            raise HTTPException(status_code=404, detail="Transaction not found")
        conn.commit()
        cur.close()
        conn.close()
        return {"transaction_id": transaction_id, "final_decision": body.decision}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
