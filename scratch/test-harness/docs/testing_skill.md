---
name: test-harness-validation
description: Run repeatable validation tests and performance benchmarks for the Test Harness workspace (Delta, SDP, Lakebase, Genie, Dashboard, App, KA).
---

# Test Harness Validation & Benchmark Skill

Repeatable test procedures for verifying all Test Harness features after deployment or changes. Covers functional validation (7 test modules) and Lakebase Autoscale performance benchmarking.

## Prerequisites

- Databricks CLI profile `test-harness` configured and authenticated
- Workspace: `https://fevm-test-harness.cloud.databricks.com`
- Catalog: `test_harness_catalog`
- Lakebase project: `test-harness-db` (Autoscale, PG 17)
- Python 3.10+ with `psycopg[binary]>=3.1.0` and `databricks-sdk>=0.40.0`
- Optional: `pip install rich` for formatted benchmark reports

```bash
# Verify authentication
DATABRICKS_CONFIG_PROFILE=test-harness databricks current-user me
```

---

## 1. Full Validation Suite

Runs all 7 test modules end-to-end. Tests are independent — each module connects, validates, and cleans up on its own.

```bash
DATABRICKS_CONFIG_PROFILE=test-harness python3 -c "
from tests.run_all import run_all
run_all()
"
```

Or as a Databricks job:

```bash
databricks bundle run run_tests --profile test-harness
```

### Test Modules

| Module | What It Validates | Required |
|--------|-------------------|----------|
| `test_delta` | CDF enabled, time travel, row counts, schema validation on bronze tables | Yes |
| `test_sdp` | SDP pipeline completion, silver/gold table row counts > 0 | Yes |
| `test_lakebase` | Postgres connection, CRUD operations, seeded data, token refresh | Yes |
| `test_genie` | Genie Space NL query returns SQL + results | Yes |
| `test_dashboard` | AI/BI dashboard exists, datasets render, publish status | Yes |
| `test_app` | App `/health` endpoint returns HTTP 200 | Optional |
| `test_agent_bricks` | Knowledge Assistant found via API, query returns relevant answer | Optional |

### Expected Output

```
============================================================
  Test Harness Validation - Catalog: test_harness_catalog
============================================================

Running test_delta...
  [ok] test_delta (4.2s)
Running test_sdp...
  [ok] test_sdp (2.8s)
  ...

  SUMMARY
  Total:    7/7 passed
  Required: 5/5 passed
  Test harness validation PASSED (all required tests).
```

### Running Individual Tests

```bash
# Single module
DATABRICKS_CONFIG_PROFILE=test-harness python3 -c "
from tests.test_lakebase import run_all
run_all()
"

# Just check Lakebase connectivity
DATABRICKS_CONFIG_PROFILE=test-harness python3 -c "
from tests.test_lakebase import test_connect
print(test_connect())
"
```

---

## 2. Lakebase Autoscale Benchmark

Measures read query latency (P50/P99) under concurrent load. Uses `ThreadPoolExecutor` with sync `psycopg` — no async dependencies needed.

### Quick Smoke Test

Start here to verify the endpoint is alive and queries work:

```bash
DATABRICKS_CONFIG_PROFILE=test-harness python3 tests/benchmark_lakebase.py --levels 5
```

Expected: ~100 queries, 0 errors, P50 around 25-40ms.

### Full Benchmark (Default: 50, 100, 200 Connections)

```bash
DATABRICKS_CONFIG_PROFILE=test-harness python3 tests/benchmark_lakebase.py
```

### Custom Concurrency Levels

```bash
# Find the connection ceiling
python3 tests/benchmark_lakebase.py --levels 50,100,150,200

# Low-concurrency detailed run
python3 tests/benchmark_lakebase.py --levels 10,25,50 --iterations 50
```

### CLI Options

| Flag | Default | Description |
|------|---------|-------------|
| `--levels` | `50,100,200` | Comma-separated concurrency levels |
| `--iterations` | `20` | Queries per worker per level |
| `--max-fail-pct` | `10` | Max connection failure % before skipping a level |
| `--no-rich` | off | Force plain text output |
| `--json` | off | JSON output to stdout |

### Benchmark Phases

1. **Setup**: Authenticates via Databricks SDK REST API, resolves DNS (with macOS `dig` workaround), discovers table schemas via `information_schema.columns`
2. **Warm-up**: Single connection wakes scale-to-zero, validates tables, warms Postgres caches
3. **Per level**: Pre-creates N connections in parallel (capped at 50 concurrent creates), then each worker runs `--iterations` queries round-robin across 5 query types
4. **Report**: Rich terminal tables or plain text, plus optional JSON export

### Query Mix

| Name | Category | Description |
|------|----------|-------------|
| `point_lookup` | simple | Single-row PK lookup on `customers` |
| `full_scan_count` | simple | `COUNT(*)` on `orders` |
| `filtered_aggregate` | medium | `GROUP BY` aggregate on `orders.status` |
| `join_query` | complex | `customers JOIN orders` with aggregation |
| `subquery_lookup` | complex | Subquery with correlated `IN` filter |

Queries adapt automatically to actual column names discovered at startup.

### Baseline Results (Feb 2026)

Measured against `test-harness-db` Autoscale endpoint (PG 17, us-east-1):

| Concurrency | Conn Failures | P50 (ms) | P99 (ms) | QPS | Query Errors |
|-------------|---------------|----------|----------|-------|-------------|
| 5 | 0 | 30 | 59 | 154 | 0 |
| 50 | 0 | 37 | 124 | 1,018 | 0 |
| 100 | 0 | 39 | 113 | 2,016 | 0 |
| 150 | 0 | 42 | 200 | 2,617 | 0 |
| 200 | 41 | 49 | 339 | 2,205 | 86 |

**Key findings:**
- P50 latency remains stable (~30-50ms) up to 150 connections
- QPS scales near-linearly up to 150 connections (peak: 2,617 QPS)
- Connection ceiling is ~160 concurrent connections for this Autoscale tier
- At 200 connections: 20% connection failures, QPS degrades, P99 spikes to 339ms
- Query complexity has minimal impact at these data sizes (small seeded tables)
- `point_lookup` shows the highest P99 variance under contention

### JSON Export

```bash
# Save to file for later analysis
python3 tests/benchmark_lakebase.py --json > benchmark_results.json

# Pipe to jq for specific metrics
python3 tests/benchmark_lakebase.py --json | jq '.levels[] | {concurrency, p50: .query_latency.p50_ms, p99: .query_latency.p99_ms, qps: .query_latency.qps}'
```

---

## 3. Troubleshooting

### DNS Resolution Failure

macOS may fail to resolve `.cloud.databricks.com` hostnames via Python's `socket.gethostbyname`. The benchmark uses `dig` as a workaround automatically. If both fail:

```bash
# Manual check
dig +short ep-icy-band-d2hde9xy.database.us-east-1.cloud.databricks.com

# If dig also fails, check /etc/resolv.conf or try flushing DNS cache
sudo dscacheutil -flushcache && sudo killall -HUP mDNSResponder
```

### Scale-to-Zero Wake Time

Lakebase Autoscale endpoints scale to zero after idle. The first connection may take 3-10 seconds. The benchmark's warm-up phase handles this — if warm-up exceeds 2 seconds, it notes "scale-from-zero detected" in the report.

### Connection Failures at High Concurrency

The Autoscale tier has a connection limit (~160 observed). To benchmark past this:

```bash
# Raise the failure tolerance threshold
python3 tests/benchmark_lakebase.py --levels 200 --max-fail-pct 30
```

This runs the benchmark with whatever connections succeed (e.g., 159/200).

### Token Expiry

OAuth tokens are valid for 1 hour. The benchmark typically finishes in under 15 minutes. If you see auth errors mid-run, the token may have expired — re-run the benchmark.

### Lakebase Endpoint Not Active

```bash
DATABRICKS_CONFIG_PROFILE=test-harness python3 -c "
from tests.test_lakebase import test_project_exists
print(test_project_exists())
"
```

If state is not `ACTIVE`, the endpoint may be provisioning or suspended. Wait and retry.
