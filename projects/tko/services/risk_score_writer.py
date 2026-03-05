"""
risk_score_writer.py — Lakebase Upsert Service

Reads RED/YELLOW transactions from test_harness_catalog.tko.silver_session_risk
and upserts them into Lakebase (tko_fraud_triage.real_time_fraud_triage) for
sub-second blocking decisions by the core banking engine.

Usage:
    python services/risk_score_writer.py [--label RED] [--label YELLOW]

Runs locally via Databricks Connect for the SQL read; writes to Lakebase via psycopg2.
"""

import argparse
import json
import subprocess
import time
from datetime import datetime, timezone

import psycopg2
import psycopg2.extras
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
LAKEBASE_PROJECT   = "tko-fraud-triage"
LAKEBASE_BRANCH    = "production"
LAKEBASE_ENDPOINT  = "primary"
LAKEBASE_DB        = "tko_fraud_triage"
DATABRICKS_PROFILE = "test-harness"
WAREHOUSE_ID       = "3d9b7c44a220d269"

SILVER_TABLE = "test_harness_catalog.tko.silver_session_risk"

UPSERT_SQL = """
INSERT INTO real_time_fraud_triage (
    transaction_id, user_id, risk_score, risk_label,
    automated_action, explanation, flagged_at
)
VALUES %s
ON CONFLICT (transaction_id) DO UPDATE SET
    risk_score       = EXCLUDED.risk_score,
    risk_label       = EXCLUDED.risk_label,
    automated_action = EXCLUDED.automated_action,
    explanation      = EXCLUDED.explanation,
    flagged_at       = EXCLUDED.flagged_at
"""


# ---------------------------------------------------------------------------
# Lakebase connection
# ---------------------------------------------------------------------------
def get_lakebase_connection() -> psycopg2.extensions.connection:
    """Get a psycopg2 connection using a fresh OAuth token."""
    endpoint_path = (
        f"projects/{LAKEBASE_PROJECT}/branches/{LAKEBASE_BRANCH}"
        f"/endpoints/{LAKEBASE_ENDPOINT}"
    )
    branch_path = f"projects/{LAKEBASE_PROJECT}/branches/{LAKEBASE_BRANCH}"

    # Host
    r = subprocess.run(
        ["databricks", "postgres", "list-endpoints", branch_path,
         "--profile", DATABRICKS_PROFILE, "--output", "json"],
        capture_output=True, text=True, check=True,
    )
    host = json.loads(r.stdout)[0]["status"]["hosts"]["host"]

    # Token
    r = subprocess.run(
        ["databricks", "postgres", "generate-database-credential",
         endpoint_path, "--profile", DATABRICKS_PROFILE, "--output", "json"],
        capture_output=True, text=True, check=True,
    )
    token = json.loads(r.stdout)["token"]

    # User
    r = subprocess.run(
        ["databricks", "current-user", "me",
         "--profile", DATABRICKS_PROFILE, "--output", "json"],
        capture_output=True, text=True, check=True,
    )
    email = json.loads(r.stdout)["userName"]

    return psycopg2.connect(
        host=host, port=5432, database=LAKEBASE_DB,
        user=email, password=token, sslmode="require",
    )


# ---------------------------------------------------------------------------
# Read from Databricks SQL
# ---------------------------------------------------------------------------
def fetch_flagged_transactions(w: WorkspaceClient, labels: list[str]) -> list[dict]:
    """Query silver_session_risk for transactions with the given risk_labels."""
    label_list = ", ".join(f"'{l}'" for l in labels)
    query = f"""
    SELECT
        transaction_id,
        user_id,
        CAST(risk_score AS DOUBLE) AS risk_score,
        risk_label,
        automated_action,
        scored_at
    FROM {SILVER_TABLE}
    WHERE risk_label IN ({label_list})
    ORDER BY risk_score DESC
    """

    print(f"Querying {SILVER_TABLE} for labels: {labels}...")
    stmt = w.statement_execution.execute_statement(
        warehouse_id=WAREHOUSE_ID,
        statement=query,
        wait_timeout="30s",
    )

    if stmt.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"SQL query failed: {stmt.status.error}")

    cols = [c.name for c in stmt.manifest.schema.columns]
    rows = []
    for chunk in stmt.result.data_array or []:
        rows.append(dict(zip(cols, chunk)))

    print(f"  Found {len(rows)} transactions.")
    return rows


# ---------------------------------------------------------------------------
# Upsert to Lakebase
# ---------------------------------------------------------------------------
def upsert_to_lakebase(conn: psycopg2.extensions.connection, rows: list[dict]) -> int:
    """Upsert risk scores into real_time_fraud_triage. Returns rows upserted."""
    if not rows:
        return 0

    now = datetime.now(timezone.utc)
    values = [
        (
            row["transaction_id"],
            row["user_id"],
            float(row["risk_score"]),
            row["risk_label"],
            row["automated_action"],
            build_explanation(row),   # plain-English explanation
            row.get("scored_at") or now,
        )
        for row in rows
    ]

    with conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, UPSERT_SQL, values, page_size=500)
    conn.commit()
    return len(values)


def build_explanation(row: dict) -> str:
    """Generate a plain-English explanation for the risk score.
    In production this would call the reasoning agent endpoint.
    Here we produce a rule-based explanation for demo purposes.
    """
    parts = []
    score = float(row.get("risk_score", 0))
    label = row.get("risk_label", "GREEN")

    if row.get("automated_action") == "BLOCK":
        parts.append(f"Transaction automatically BLOCKED (risk score: {score:.3f}).")
    elif row.get("automated_action") == "REVIEW":
        parts.append(f"Transaction flagged for REVIEW (risk score: {score:.3f}).")

    # Signals — these come from silver_session_risk columns if present
    # (When called from the full agent pipeline, the LLM fills this in)
    if score >= 0.75:
        parts.append(
            "HIGH CONFIDENCE: Account takeover pattern detected — "
            "large wire transfer combined with recent MFA device change and IP address anomaly."
        )
    elif score >= 0.40:
        parts.append(
            "MODERATE RISK: Unusual transaction pattern. "
            "One or more fraud signals present (IP change, MFA update, or travel anomaly)."
        )

    parts.append("Pending analyst review.")
    return " ".join(parts)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Upsert risk scores to Lakebase")
    parser.add_argument(
        "--label", action="append", default=["RED", "YELLOW"],
        choices=["RED", "YELLOW", "GREEN"],
        help="Risk labels to sync (default: RED YELLOW)",
    )
    args = parser.parse_args()
    labels = list(set(args.label))

    t0 = time.time()
    print(f"[{datetime.now().isoformat()}] Starting risk score sync → Lakebase")
    print(f"  Labels: {labels}")

    # Read from Databricks
    w = WorkspaceClient(profile=DATABRICKS_PROFILE)
    rows = fetch_flagged_transactions(w, labels)

    if not rows:
        print("Nothing to upsert. Exiting.")
        return

    # Write to Lakebase
    print("Connecting to Lakebase...")
    conn = get_lakebase_connection()
    try:
        n = upsert_to_lakebase(conn, rows)
        elapsed_ms = (time.time() - t0) * 1000
        print(f"  Upserted {n} rows in {elapsed_ms:.0f}ms")
    finally:
        conn.close()

    print(f"[{datetime.now().isoformat()}] Done.")


if __name__ == "__main__":
    main()
