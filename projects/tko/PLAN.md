# Agentic Fraud Triage — Build Plan

**Source:** [Build Brief (Google Doc)](https://docs.google.com/document/d/16jL8Dumj8hTUKLiOZIVdw1YGvTtGNzfs2_Dev8XgY8A/edit)
**Industry:** Banking
**Catalog / Schema:** `test_harness_catalog.tko`
**Workspace:** `https://fevm-test-harness.cloud.databricks.com` (profile: `test-harness`)

---

## Overview

Build an end-to-end "Fraud Triage Agent" on Databricks that demonstrates real-time detection, AI-driven reasoning, and analyst tooling — all on simulated banking data.

**Key capabilities to demo:**
- Real-time ingestion and enrichment (Lakeflow Declarative Pipelines)
- Natural language investigation (Genie Space)
- AI risk scoring with plain-English explanations (Agent / Model Serving)
- Sub-second risk score writes for blocking decisions (Lakebase)
- Analyst review UI (Databricks App)

---

## Phase 1 — Data Foundation

### 1.1 Mock Data Generation

Generate realistic mock datasets using a Python script (Claude-assisted prompt from the brief).

**Script:** `scripts/generate_mock_data.py`

Datasets to generate and upload to Unity Catalog Volume:

| Dataset | Format | Key Fields |
|---|---|---|
| `transactions` | CSV | `transaction_id`, `user_id`, `amount`, `merchant_id`, `timestamp`, `channel`, `ip_address`, `transaction_type` |
| `login_logs` | CSV | `log_id`, `user_id`, `ip_address`, `timestamp`, `geolocation_lat`, `geolocation_lon`, `mfa_change_flag`, `device_id` |
| `fraud_signatures` | JSON | `signature_id`, `pattern_description`, `pattern_embedding`, `known_fraud_type` |

**Volume path:** `test_harness_catalog.tko.fraud_raw_files`
(maps to `/Volumes/test_harness_catalog/tko/fraud_raw_files/`)

Scale: ~100k transactions, ~50k login events, ~1k fraud signatures

**PII masking:** Card numbers stored as masked strings (e.g., `****-****-****-1234`). ABAC tags applied to `user_id` and `ip_address` columns.

### 1.2 Unity Catalog Setup

```sql
-- Schema (already exists as test_harness_catalog.tko)
USE CATALOG test_harness_catalog;
USE SCHEMA tko;

-- Volume for raw source files
CREATE VOLUME IF NOT EXISTS fraud_raw_files;

-- Column tags for PII enforcement
ALTER TABLE tko.transactions
  ALTER COLUMN ip_address SET TAGS ('pii' = 'true');
ALTER TABLE tko.login_logs
  ALTER COLUMN ip_address SET TAGS ('pii' = 'true');
```

---

## Phase 2 — Lakeflow Declarative Pipeline

**Pipeline name:** `tko-fraud-bronze-to-silver`
**Target schema:** `test_harness_catalog.tko`

### Bronze tables (raw ingestion from Volume)
- `tko.bronze_transactions` — raw CSV from volume
- `tko.bronze_login_logs` — raw CSV from volume

### Silver tables (enriched, joined)
- `tko.silver_transactions` — cleaned transactions with `risk_flag` column:
  - Flag wire transfers > $10k within 1hr of an IP change
- `tko.silver_login_events` — enriched login events with `impossible_travel_flag`:
  - Flag if geolocation jumps > 500 miles in 10 minutes for same user
- `tko.silver_session_risk` — join of transactions + login events on `user_id` + time window; computes composite `risk_score` (0.0–1.0)

### Pipeline file: `pipelines/fraud_pipeline.py`

Key logic:
```python
# Impossible travel detection
@dlt.table(name="silver_login_events")
def silver_login_events():
    # Window function: compare consecutive logins per user,
    # compute haversine distance, flag if > 500 miles in < 10 min
    ...

# High-risk wire detection
@dlt.table(name="silver_transactions")
def silver_transactions():
    # Join transactions with login_logs on user_id,
    # flag WHERE amount > 10000 AND transaction_type = 'wire'
    # AND ip_change within 1hr
    ...
```

---

## Phase 3 — Genie Space

**Space name:** `TKO Fraud Investigation`
**Tables curated:** `silver_transactions`, `silver_login_events`, `silver_session_risk`

### Certified SQL (KPIs)

```sql
-- False Positive Ratio (FPR)
-- % of flagged transactions later cleared as legitimate
SELECT
  COUNT_IF(risk_flag = true AND cleared = true) * 1.0 / COUNT_IF(risk_flag = true) AS false_positive_ratio
FROM test_harness_catalog.tko.silver_transactions;

-- Account Takeover Rate
SELECT
  COUNT(DISTINCT user_id) FILTER (WHERE impossible_travel_flag = true OR mfa_change_flag = true) * 1.0
    / COUNT(DISTINCT user_id) AS account_takeover_rate
FROM test_harness_catalog.tko.silver_login_events;

-- Wire transfers over $10k with MFA change in last 24h
SELECT t.*, l.mfa_change_flag, l.ip_address AS login_ip
FROM test_harness_catalog.tko.silver_transactions t
JOIN test_harness_catalog.tko.silver_login_events l
  ON t.user_id = l.user_id
WHERE t.amount > 10000
  AND t.transaction_type = 'wire'
  AND l.mfa_change_flag = true
  AND l.timestamp >= t.timestamp - INTERVAL 24 HOURS;
```

Sample investigator queries to test:
- "Show me all wire transfers over $10k where the user changed their MFA settings in the last 24 hours"
- "Which users had impossible travel events today?"
- "What is our current false positive ratio?"

---

## Phase 4 — Lakebase (Operational Triage Store)

**Database:** `tko_fraud_triage` (Lakebase Postgres instance)
**Table:** `real_time_fraud_triage`

### Schema

```sql
CREATE TABLE real_time_fraud_triage (
    transaction_id      TEXT PRIMARY KEY,
    user_id             TEXT NOT NULL,
    risk_score          NUMERIC(4,3) NOT NULL,  -- 0.000 to 1.000
    risk_label          TEXT NOT NULL,           -- 'GREEN' | 'YELLOW' | 'RED'
    automated_action    TEXT NOT NULL,           -- 'ALLOW' | 'REVIEW' | 'BLOCK'
    explanation         TEXT,                    -- plain-English from AI agent
    flagged_at          TIMESTAMPTZ DEFAULT now(),
    reviewed_by         TEXT,
    reviewed_at         TIMESTAMPTZ,
    final_decision      TEXT                     -- 'CLEARED' | 'CONFIRMED_FRAUD'
);

CREATE INDEX idx_risk_label ON real_time_fraud_triage(risk_label);
CREATE INDEX idx_flagged_at ON real_time_fraud_triage(flagged_at DESC);
```

**Risk thresholds:**
- `risk_score < 0.4` → GREEN / ALLOW
- `0.4 <= risk_score < 0.75` → YELLOW / REVIEW
- `risk_score >= 0.75` → RED / BLOCK

**Upsert service:** `services/risk_score_writer.py`
Uses `psycopg2` with Lakebase-generated credentials.
Target latency: <200ms end-to-end (ingest → score → upsert).

---

## Phase 5 — Reasoning Agent (Model Serving)

### 5.1 Vector Search Index

**Endpoint:** `tko-fraud-vs-endpoint`
**Index:** `test_harness_catalog.tko.fraud_signatures_index`
**Source table:** `test_harness_catalog.tko.fraud_signatures`
**Embedding column:** `pattern_embedding` (ada-002 or BGE-M3)

Used to retrieve top-K similar known fraud patterns for a given transaction profile.

### 5.2 Reasoning Agent

**Model:** Claude 3.5 Sonnet (via Model Serving external model endpoint) or Llama 3.1 70B
**Endpoint name:** `tko-fraud-reasoning-agent`

**Agent logic** (`agents/fraud_reasoning_agent.py`):

```
Input: transaction metadata (amount, channel, ip_velocity, mfa_flag, geolocation_jump)

Step 1: Embed the transaction profile
Step 2: Query Vector Search for top-3 similar fraud signatures
Step 3: Call LLM with:
  - Transaction metadata
  - Top-3 similar fraud patterns
  - Risk score from silver_session_risk
  → Output: plain-English explanation of risk score

Step 4: Upsert explanation + risk_score to Lakebase
```

**Output example:**
> "This transaction was flagged RED (score: 0.87) because: (1) a $15,000 wire transfer was initiated 23 minutes after the account IP address changed from New York to Lagos, Nigeria — a 5,400-mile jump. (2) The user's MFA method was updated 18 hours prior. These patterns closely match 'Account Takeover + Mule Transfer' signature #147 in our fraud database."

---

## Phase 6 — Databricks App ("Live Fraud Queue")

**App name:** `tko-live-fraud-queue`
**Framework:** Dash (Python)
**File:** `app/app.py`

### UI Components

1. **Live Queue Table** — Polls Lakebase for `risk_label = 'YELLOW'` transactions every 5s
   - Columns: Transaction ID, User, Amount, Risk Score, Flagged At, Explanation
   - Color-coded rows (red/yellow/green)

2. **Detail Panel** — Click a row to see:
   - Full AI explanation
   - Matched fraud signatures
   - User's recent login history (from silver_login_events)

3. **Action Buttons** — Per-row:
   - "Release" → sets `final_decision = 'CLEARED'`, `automated_action = 'ALLOW'`
   - "Confirm Fraud" → sets `final_decision = 'CONFIRMED_FRAUD'`, `automated_action = 'BLOCK'`
   - Updates Lakebase in real time

4. **KPI Header Bar** — Live stats pulled from Genie/SQL:
   - Total flagged today | FPR | Avg risk score

---

## Asset Inventory

| Asset | Type | Location / Name |
|---|---|---|
| Raw data files | UC Volume | `test_harness_catalog.tko.fraud_raw_files` |
| Bronze transactions | Delta table | `test_harness_catalog.tko.bronze_transactions` |
| Bronze login logs | Delta table | `test_harness_catalog.tko.bronze_login_logs` |
| Silver transactions | Delta table | `test_harness_catalog.tko.silver_transactions` |
| Silver login events | Delta table | `test_harness_catalog.tko.silver_login_events` |
| Silver session risk | Delta table | `test_harness_catalog.tko.silver_session_risk` |
| Fraud signatures | Delta table | `test_harness_catalog.tko.fraud_signatures` |
| VS index | Vector Search | `test_harness_catalog.tko.fraud_signatures_index` |
| Lakeflow pipeline | DLT | `tko-fraud-bronze-to-silver` |
| Genie Space | Genie | `TKO Fraud Investigation` |
| Lakebase DB | Postgres | `tko_fraud_triage` |
| Reasoning agent | Model Serving | `tko-fraud-reasoning-agent` |
| VS endpoint | Vector Search | `tko-fraud-vs-endpoint` |
| Databricks App | App | `tko-live-fraud-queue` |

---

## Build Order

```
Phase 1: Mock data → Volume
Phase 2: Lakeflow pipeline → Silver tables
Phase 3: Genie Space (can run in parallel with Phase 2)
Phase 4: Lakebase schema + upsert service
Phase 5: Vector Search index → Reasoning agent
Phase 6: Databricks App (depends on Phases 4 + 5)
```

---

## File Structure

```
tko/
├── PLAN.md                          # This file
├── scripts/
│   └── generate_mock_data.py        # Generate + upload mock datasets
├── pipelines/
│   └── fraud_pipeline.py            # Lakeflow declarative pipeline
├── agents/
│   └── fraud_reasoning_agent.py     # AI reasoning + Vector Search
├── services/
│   └── risk_score_writer.py         # Lakebase upsert service
├── genie/
│   └── certified_sql.sql            # Certified KPI queries for Genie
├── app/
│   └── app.py                       # Databricks App (Dash)
└── databricks.yml                   # DABs config (optional)
```
