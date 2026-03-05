"""
fraud_reasoning_agent.py — Fraud Triage Reasoning Agent

For each RED/YELLOW transaction in silver_session_risk:
  1. Build a text description of the fraud signals
  2. Query Vector Search for the top-3 most similar known fraud signatures
  3. Call Claude to generate a plain-English explanation
  4. Upsert the explanation + risk score into Lakebase

Usage:
    python agents/fraud_reasoning_agent.py [--limit 10] [--label RED]

Requires:
    pip install anthropic databricks-sdk psycopg2-binary
    ANTHROPIC_API_KEY env var set
"""

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone

import anthropic
import psycopg2
import psycopg2.extras
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import StatementState

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
DATABRICKS_PROFILE  = "test-harness"
WAREHOUSE_ID        = "3d9b7c44a220d269"
VS_INDEX            = "test_harness_catalog.tko.fraud_signatures_index"
SILVER_TABLE        = "test_harness_catalog.tko.silver_session_risk"

LAKEBASE_PROJECT    = "tko-fraud-triage"
LAKEBASE_BRANCH     = "production"
LAKEBASE_ENDPOINT   = "primary"
LAKEBASE_DB         = "tko_fraud_triage"

CLAUDE_MODEL        = "claude-sonnet-4-6"
TOP_K_SIGNATURES    = 3


# ---------------------------------------------------------------------------
# Lakebase connection
# ---------------------------------------------------------------------------
def get_lakebase_connection():
    endpoint_path = (
        f"projects/{LAKEBASE_PROJECT}/branches/{LAKEBASE_BRANCH}"
        f"/endpoints/{LAKEBASE_ENDPOINT}"
    )
    branch_path = f"projects/{LAKEBASE_PROJECT}/branches/{LAKEBASE_BRANCH}"

    r = subprocess.run(
        ["databricks", "postgres", "list-endpoints", branch_path,
         "--profile", DATABRICKS_PROFILE, "--output", "json"],
        capture_output=True, text=True, check=True,
    )
    host = json.loads(r.stdout)[0]["status"]["hosts"]["host"]

    r = subprocess.run(
        ["databricks", "postgres", "generate-database-credential",
         endpoint_path, "--profile", DATABRICKS_PROFILE, "--output", "json"],
        capture_output=True, text=True, check=True,
    )
    token = json.loads(r.stdout)["token"]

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
# Step 1: Fetch flagged transactions
# ---------------------------------------------------------------------------
def fetch_flagged_transactions(w: WorkspaceClient, labels: list[str], limit: int) -> list[dict]:
    label_list = ", ".join(f"'{l}'" for l in labels)
    query = f"""
    SELECT
        transaction_id,
        user_id,
        CAST(risk_score AS DOUBLE)  AS risk_score,
        risk_label,
        automated_action,
        transaction_type,
        CAST(amount AS DOUBLE)      AS amount,
        channel,
        ip_address,
        account_takeover_flag,
        wire_risk_flag,
        impossible_travel_flag,
        mfa_changed_recently,
        ip_changed_recently,
        CAST(max_travel_miles AS DOUBLE) AS max_travel_miles,
        CAST(min_travel_minutes AS DOUBLE) AS min_travel_minutes,
        scored_at
    FROM {SILVER_TABLE}
    WHERE risk_label IN ({label_list})
    ORDER BY risk_score DESC
    LIMIT {limit}
    """
    stmt = w.statement_execution.execute_statement(
        warehouse_id=WAREHOUSE_ID,
        statement=query,
        wait_timeout="30s",
    )
    if stmt.status.state != StatementState.SUCCEEDED:
        raise RuntimeError(f"SQL failed: {stmt.status.error}")

    cols = [c.name for c in stmt.manifest.schema.columns]
    return [dict(zip(cols, row)) for row in (stmt.result.data_array or [])]


# ---------------------------------------------------------------------------
# Step 2: Build fraud signal text for VS query
# ---------------------------------------------------------------------------
def build_signal_text(tx: dict) -> str:
    """Convert transaction signals into a natural language description for VS similarity search."""
    parts = []

    if tx.get("account_takeover_flag") in (True, "true", "True"):
        parts.append("account takeover pattern")
    if tx.get("wire_risk_flag") in (True, "true", "True"):
        amount = float(tx.get("amount") or 0)
        parts.append(f"wire transfer of ${amount:,.0f} with recent IP address change")
    if tx.get("impossible_travel_flag") in (True, "true", "True"):
        miles = tx.get("max_travel_miles")
        minutes = tx.get("min_travel_minutes")
        if miles and minutes:
            parts.append(
                f"impossible travel: {float(miles):,.0f} miles in {float(minutes):.0f} minutes"
            )
        else:
            parts.append("impossible travel detected")
    if tx.get("mfa_changed_recently") in (True, "true", "True"):
        parts.append("MFA device changed recently")
    if tx.get("ip_changed_recently") in (True, "true", "True"):
        parts.append("IP address changed before transaction")

    channel = tx.get("channel", "unknown")
    tx_type = tx.get("transaction_type", "transaction")
    return f"{tx_type} via {channel}: " + ", ".join(parts) if parts else f"{tx_type} via {channel}"


# ---------------------------------------------------------------------------
# Step 3: Query Vector Search for similar fraud signatures
# ---------------------------------------------------------------------------
def query_similar_signatures(w: WorkspaceClient, signal_text: str) -> list[dict]:
    try:
        results = w.vector_search_indexes.query_index(
            index_name=VS_INDEX,
            columns=["signature_id", "known_fraud_type", "pattern_description", "severity", "confirmed_cases"],
            query_text=signal_text,
            num_results=TOP_K_SIGNATURES,
        )
        cols = results.manifest.columns if results.manifest else []
        col_names = [c.name for c in cols] if cols else []
        signatures = []
        for row in (results.result.data_array or []):
            sig = dict(zip(col_names, row))
            signatures.append(sig)
        return signatures
    except Exception as e:
        print(f"    VS query failed ({e}), using fallback signatures")
        return []


# ---------------------------------------------------------------------------
# Step 4: Call Claude to generate explanation
# ---------------------------------------------------------------------------
SYSTEM_PROMPT = """You are a fraud analyst AI at a bank. Your job is to explain, in plain English,
why a transaction was flagged as high-risk. Be concise (2-4 sentences), factual, and cite the
specific fraud signals and matching patterns. Write for a human fraud investigator who needs to
decide whether to block or release the transaction. Do NOT include disclaimers or caveats."""

def generate_explanation(client: anthropic.Anthropic, tx: dict, signatures: list[dict]) -> str:
    signal_text = build_signal_text(tx)
    amount = float(tx.get("amount") or 0)
    risk_score = float(tx.get("risk_score") or 0)

    sig_block = "\n".join(
        f"  - [{s.get('known_fraud_type','?')} / {s.get('severity','?')}] "
        f"{s.get('pattern_description','?')} "
        f"(confirmed in {s.get('confirmed_cases','?')} cases)"
        for s in signatures
    ) or "  - No matching patterns found in database."

    user_msg = f"""Transaction flagged for review:
- Transaction ID: {tx['transaction_id']}
- Amount: ${amount:,.2f} ({tx.get('transaction_type','?')})
- Channel: {tx.get('channel','?')}
- Risk Score: {risk_score:.3f} → {tx.get('risk_label','?')} ({tx.get('automated_action','?')})
- Active fraud signals: {signal_text}

Top matching fraud signatures from our database:
{sig_block}

Write a 2-4 sentence plain-English explanation for why this transaction was flagged."""

    msg = client.messages.create(
        model=CLAUDE_MODEL,
        max_tokens=256,
        system=SYSTEM_PROMPT,
        messages=[{"role": "user", "content": user_msg}],
    )
    return msg.content[0].text.strip()


# ---------------------------------------------------------------------------
# Step 5: Upsert explanation to Lakebase
# ---------------------------------------------------------------------------
UPSERT_SQL = """
INSERT INTO real_time_fraud_triage (
    transaction_id, user_id, risk_score, risk_label,
    automated_action, explanation, flagged_at
)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (transaction_id) DO UPDATE SET
    risk_score       = EXCLUDED.risk_score,
    risk_label       = EXCLUDED.risk_label,
    automated_action = EXCLUDED.automated_action,
    explanation      = EXCLUDED.explanation,
    flagged_at       = EXCLUDED.flagged_at
"""

def upsert_row(cur, tx: dict, explanation: str):
    cur.execute(UPSERT_SQL, (
        tx["transaction_id"],
        tx["user_id"],
        float(tx["risk_score"]),
        tx["risk_label"],
        tx["automated_action"],
        explanation,
        tx.get("scored_at") or datetime.now(timezone.utc),
    ))


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--label", action="append", default=["RED", "YELLOW"])
    parser.add_argument("--limit", type=int, default=10,
                        help="Max transactions to process (default: 10)")
    args = parser.parse_args()
    labels = list(set(args.label))

    api_key = os.environ.get("ANTHROPIC_API_KEY")
    if not api_key:
        print("ERROR: ANTHROPIC_API_KEY not set", file=sys.stderr)
        sys.exit(1)

    print(f"[{datetime.now().isoformat()}] Fraud Reasoning Agent starting")
    print(f"  Labels: {labels}  |  Limit: {args.limit}")

    w = WorkspaceClient(profile=DATABRICKS_PROFILE)
    claude = anthropic.Anthropic(api_key=api_key)

    print("Fetching flagged transactions from Databricks...")
    transactions = fetch_flagged_transactions(w, labels, args.limit)
    print(f"  Found {len(transactions)} transactions to process")

    if not transactions:
        print("Nothing to process.")
        return

    print("Connecting to Lakebase...")
    conn = get_lakebase_connection()
    cur = conn.cursor()

    total_t0 = time.time()
    for i, tx in enumerate(transactions, 1):
        t0 = time.time()
        print(f"\n[{i}/{len(transactions)}] {tx['transaction_id']} "
              f"(${float(tx.get('amount',0)):,.0f} {tx.get('transaction_type','?')}, "
              f"score={float(tx.get('risk_score',0)):.3f})")

        # Query VS
        signal_text = build_signal_text(tx)
        print(f"  Signals: {signal_text}")
        signatures = query_similar_signatures(w, signal_text)
        print(f"  VS matches: {len(signatures)}")

        # Generate explanation
        explanation = generate_explanation(claude, tx, signatures)
        print(f"  Explanation: {explanation[:120]}...")

        # Upsert
        upsert_row(cur, tx, explanation)
        conn.commit()

        elapsed = (time.time() - t0) * 1000
        print(f"  Done in {elapsed:.0f}ms")

    cur.close()
    conn.close()

    total_elapsed = time.time() - total_t0
    print(f"\n[{datetime.now().isoformat()}] Processed {len(transactions)} transactions "
          f"in {total_elapsed:.1f}s ({total_elapsed/len(transactions)*1000:.0f}ms avg)")


if __name__ == "__main__":
    main()
