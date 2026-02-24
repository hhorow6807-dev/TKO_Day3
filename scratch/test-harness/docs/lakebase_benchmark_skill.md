---
name: lakebase-autoscale-benchmark
description: "Benchmark Lakebase Autoscale read query latency and connection handling under concurrent load. Measures P50/P99, QPS, and connection ceiling."
---

# Lakebase Autoscale Benchmark

Measure read query latency (P50/P99) and throughput (QPS) under concurrent load against a Lakebase Autoscaling PostgreSQL endpoint. Identifies connection ceilings, latency degradation points, and per-query-type performance characteristics.

## When to Use

Use this skill when:
- Evaluating Lakebase Autoscale connection handling capacity for a customer workload
- Establishing latency baselines before/after configuration changes (CU sizing, autoscaling range)
- Comparing Autoscale performance across regions or PG versions
- Demonstrating Lakebase Autoscale's concurrent connection scaling to customers
- Investigating query latency regressions or connection failures

## Prerequisites

- Databricks CLI profile authenticated to the target workspace
- Lakebase Autoscale project with seeded `customers` and `orders` tables
- Python 3.10+ with `psycopg[binary]>=3.1.0` and `databricks-sdk>=0.40.0`
- Optional: `pip install rich` for formatted terminal reports

```bash
# Verify auth and endpoint
DATABRICKS_CONFIG_PROFILE=test-harness python3 -c "
from tests.test_lakebase import test_project_exists
print(test_project_exists())
"
```

## Quick Start

```bash
# Seed larger test data (1K customers + 10K orders)
DATABRICKS_CONFIG_PROFILE=test-harness python3 scripts/seed_lakebase.py

# Smoke test (5 connections, verifies everything works)
DATABRICKS_CONFIG_PROFILE=test-harness python3 tests/benchmark_lakebase.py --levels 5

# Full benchmark with baseline save
DATABRICKS_CONFIG_PROFILE=test-harness python3 tests/benchmark_lakebase.py --save-baseline

# Multi-run for statistical rigor
DATABRICKS_CONFIG_PROFILE=test-harness python3 tests/benchmark_lakebase.py --levels 50,100,150 --runs 3 --save-baseline

# Find the connection ceiling
DATABRICKS_CONFIG_PROFILE=test-harness python3 tests/benchmark_lakebase.py --levels 50,100,150,200 --max-fail-pct 30
```

## Seed Script

The `scripts/seed_lakebase.py` script populates `customers` and `orders` tables with realistic test data. It runs locally (no Spark) using the same REST API connection pattern as the benchmark.

```bash
# Default: 1K customers + 10K orders
DATABRICKS_CONFIG_PROFILE=test-harness python3 scripts/seed_lakebase.py

# 5x scale: 5K customers + 50K orders
DATABRICKS_CONFIG_PROFILE=test-harness python3 scripts/seed_lakebase.py --scale 5

# 10x scale with larger batches
DATABRICKS_CONFIG_PROFILE=test-harness python3 scripts/seed_lakebase.py --scale 10 --batch-size 1000
```

| Flag | Default | Description |
|------|---------|-------------|
| `--scale` | `1` | Scale factor: 1 = 1K customers + 10K orders |
| `--batch-size` | `500` | Rows per INSERT batch |

The script is idempotent: it TRUNCATEs both tables before inserting. Schema is created automatically (`CREATE TABLE IF NOT EXISTS`) for fresh endpoints.

Data characteristics:
- **Customers**: realistic names from 50 first/last name lists, email, segment (Consumer 60% / Corporate 30% / Enterprise 10%), 5 regions, created_at spread over 180 days
- **Orders**: random customer_id, product names from adjective+noun lists, quantity 1-10, total $5-$2500, status (completed 70% / processing 10% / shipped 10% / cancelled 7% / returned 3%)

## CLI Reference

| Flag | Default | Description |
|------|---------|-------------|
| `--levels` | `50,100,200` | Comma-separated concurrency levels to test |
| `--iterations` | `20` | Queries each worker executes per level |
| `--runs` | `1` | Number of benchmark runs per level (for statistical rigor) |
| `--warmup-queries` | `2` | Exclude first N queries per worker from stats |
| `--save-baseline` | off | Save JSON report to `baselines/` directory with timestamp |
| `--max-fail-pct` | `10` | Max % of connection failures before skipping a level |
| `--no-rich` | off | Force plain text output (skip `rich` tables) |
| `--json` | off | JSON output to stdout for programmatic consumption |

## How It Works

### Phases

1. **Setup** — Authenticates via Databricks SDK REST API, fetches endpoint CU config and PG version, resolves DNS with `dig` fallback (macOS workaround), discovers table column names via `information_schema.columns`
2. **Warm-up** — Opens a single connection to wake scale-to-zero endpoints, runs each query once to warm Postgres caches
3. **Benchmark** (per level, per run) — Pre-creates N connections in parallel (capped at 50 concurrent creates), then each worker runs `--iterations` queries round-robin across 5 query types (first `--warmup-queries` excluded from stats), collecting per-query latency via `time.perf_counter()`
4. **Aggregation** — When `--runs > 1`, computes mean/min/max across runs for P50, P99, QPS, plus stddev
5. **Report** — Renders rich terminal tables, plain text, or JSON; optionally saves to `baselines/`

### Connection Model

- All N connections are pre-created before benchmarking begins (separates connection overhead from query latency)
- Single OAuth token shared across all connections (valid 1 hour; benchmark finishes in ~15 min)
- DNS resolved once via `dig` fallback, passed as `hostaddr` to skip per-connection DNS lookup
- Connection creation parallelized with `ThreadPoolExecutor` (capped at 50 concurrent creates)

### Query Mix

5 read-only queries of increasing complexity, adapted to actual column names at startup:

| Name | Category | SQL Pattern |
|------|----------|-------------|
| `point_lookup` | simple | `SELECT * FROM customers WHERE customer_id = 1` |
| `full_scan_count` | simple | `SELECT COUNT(*) FROM orders` |
| `filtered_aggregate` | medium | `SELECT status, COUNT(*), SUM(total) FROM orders GROUP BY status` |
| `join_query` | complex | `SELECT c.*, COUNT(o.*), SUM(o.total) FROM customers c JOIN orders o ... GROUP BY ...` |
| `subquery_lookup` | complex | `SELECT * FROM customers WHERE customer_id IN (SELECT DISTINCT customer_id FROM orders)` |

### Metrics Collected

| Scope | Metrics |
|-------|---------|
| Per query execution | latency_ms, success/failure, query_name, category, worker_id, timestamp, is_warmup |
| Per concurrency level | P50, P99, mean, min, max, stddev, QPS, error count, connection creation time |
| Per query type | P50/P99 at each concurrency level |
| Aggregated (multi-run) | P50/P99/QPS as mean/min/max across runs, stddev_mean |
| Endpoint config | PG version, CU range (min/max), scale-to-zero, endpoint state |

### Warmup Query Exclusion

The first `--warmup-queries` (default 2) iterations per worker are tagged as warmup and excluded from all statistics. This removes cold-cache effects from the measured results without requiring a separate warmup phase.

### Multi-Run Mode

When `--runs > 1`, the benchmark repeats the full measurement N times per concurrency level:
- Each run creates fresh connections, executes all iterations, computes metrics
- Results are aggregated showing mean and [min-max] ranges for key metrics
- JSON output includes both `aggregated` summary and `per_run` detail
- Useful for establishing confidence intervals and detecting flaky results

### Endpoint Configuration Capture

The benchmark captures and reports the Lakebase endpoint configuration:
- **PG version**: from `GET /api/2.0/postgres/projects/{PROJECT}`
- **CU range**: min/max from endpoint spec `autoscaling_limit_min_cu` / `autoscaling_limit_max_cu`
- **Scale-to-zero**: detected from min_cu == 0
- **Endpoint state**: current state (e.g., `RUNNING`, `SCALING`)

This enables comparing baselines across different CU configurations.

### Baseline Persistence

With `--save-baseline`, the JSON report is saved to `baselines/baseline_YYYYMMDD_HHMMSS.json`. Each baseline includes:
- Full `endpoint_config` (CU range, PG version, state)
- `metadata` (timestamp, hostname, iterations, runs, warmup_queries)
- All level metrics (single-run or aggregated)

### Error Handling

| Scenario | Behavior |
|----------|----------|
| DNS failure | Fatal exit with macOS workaround instructions |
| Connection failures | Logged; level skipped if failures exceed `--max-fail-pct` |
| Query failures | Recorded as failed result, benchmark continues |
| Token expiry | Stops with clear message (unlikely within 15-min window) |
| warmup-queries >= iterations | Fatal exit with validation error |

## Baseline Results (Feb 2026)

Endpoint: `test-harness-db` / Autoscale / PG 17 / us-east-1
Tables: `customers` (~10 rows), `orders` (~25 rows) — small seeded data

### Connection Creation

| Concurrency | Total Time | Avg/Conn | Failures |
|-------------|-----------|----------|----------|
| 5 | 0.4s | 382 ms | 0 |
| 50 | 0.6s | 489 ms | 0 |
| 100 | 1.0s | 429 ms | 0 |
| 150 | 1.4s | 411 ms | 0 |
| 200 | 4.6s | 406 ms | 41 |

### Query Latency

| Concurrency | P50 (ms) | P99 (ms) | Mean (ms) | QPS | Errors |
|-------------|----------|----------|-----------|-------|--------|
| 5 | 30 | 59 | 32 | 154 | 0 |
| 50 | 37 | 124 | 45 | 1,018 | 0 |
| 100 | 39 | 113 | 45 | 2,016 | 0 |
| 150 | 42 | 200 | 52 | 2,617 | 0 |
| 200 | 49 | 339 | 63 | 2,205 | 86 |

### Latency by Query Type (P50/P99 ms)

| Query | Category | 50 conn | 100 conn | 150 conn |
|-------|----------|---------|----------|----------|
| `point_lookup` | simple | 36/129 | 40/160 | 43/217 |
| `full_scan_count` | simple | 34/59 | 39/85 | 41/143 |
| `filtered_aggregate` | medium | 38/91 | 39/87 | 41/88 |
| `join_query` | complex | 40/94 | 39/83 | 43/156 |
| `subquery_lookup` | complex | 39/96 | 39/67 | 41/111 |

### Key Findings

- **P50 latency stable at 30-50ms** across 5-150 connections — Autoscale handles concurrent reads well
- **QPS scales near-linearly** up to 150 connections: 154 → 1,018 → 2,016 → 2,617 (peak)
- **Connection ceiling is ~160** for this Autoscale tier — at 200, 20% of connections fail
- **At 200 connections**: QPS degrades from 2,617 to 2,205, P99 spikes from 200ms to 339ms, 86 query errors
- **Query complexity has minimal impact** on latency at these data sizes — all query types cluster within 5ms of each other at P50
- **`point_lookup` shows highest P99 variance** under contention (217ms at 150 vs 88ms for `filtered_aggregate`) — single-row lookups are more sensitive to connection queueing
- **Scale-to-zero wake time**: ~0.5s when warm, 3-10s after extended idle

## Interpreting Results

### Healthy Benchmark

- Connection failures: 0% at target concurrency
- Query errors: 0
- P50 < 100ms for small datasets
- QPS increases with concurrency (linear or sub-linear)
- Stddev < mean (low variance)

### Signs of Saturation

- P99 > 5x P50 — tail latency blowing up under contention
- QPS plateaus or decreases as concurrency increases
- Connection failures > 0 — hitting the connection limit
- Query errors increasing — connections dropping under load
- High stddev across multi-run — inconsistent performance

### Comparing Across Configurations

Use `--save-baseline` and compare JSON files:

```bash
# Before change
python3 tests/benchmark_lakebase.py --save-baseline --runs 3

# After CU resize, region change, etc.
python3 tests/benchmark_lakebase.py --save-baseline --runs 3

# Compare the two most recent baselines
jq -s '.[0].levels[] as $b | .[1].levels[] as $a |
  select($b.concurrency == $a.concurrency) |
  {concurrency: $b.concurrency,
   before_cu: .[0].endpoint_config.max_cu,
   after_cu: .[1].endpoint_config.max_cu,
   p50_delta: ($a.query_latency.p50_ms - $b.query_latency.p50_ms),
   qps_delta: ($a.query_latency.qps - $b.query_latency.qps)}' \
  baselines/baseline_before.json baselines/baseline_after.json
```

## Customization

### Testing with Different Tables

The benchmark auto-discovers columns from `customers` and `orders` tables. To test different tables, modify the `setup()` function's `discover_columns()` call and `build_queries()` function in `tests/benchmark_lakebase.py`.

### Testing with Larger Data

Use the seed script to scale up:

```bash
# 10x: 10K customers + 100K orders
DATABRICKS_CONFIG_PROFILE=test-harness python3 scripts/seed_lakebase.py --scale 10

# Then benchmark — same script, queries adapt automatically
DATABRICKS_CONFIG_PROFILE=test-harness python3 tests/benchmark_lakebase.py --runs 3 --save-baseline
```

Expect higher absolute latencies with larger data, but the scaling curve shape should be similar.

### Testing Write Workloads

This benchmark is read-only by design. For write benchmarks, add new query definitions to the `build_queries()` function with `INSERT`/`UPDATE` statements wrapped in transactions.

## Troubleshooting

### DNS Resolution Failure

macOS may fail to resolve `.cloud.databricks.com` hostnames via Python's `socket.gethostbyname`. The benchmark uses `dig` automatically as a workaround. If both fail:

```bash
dig +short <endpoint-hostname>
sudo dscacheutil -flushcache && sudo killall -HUP mDNSResponder
```

### Scale-to-Zero Wake Latency

If warm-up takes >5s, the endpoint was scaled to zero. This is normal. The benchmark detects this and notes it in the report. Run twice back-to-back to get a "warm" baseline.

### Connection Failures at High Concurrency

The Autoscale tier has a connection limit (~160 observed). Options:

```bash
# Raise the failure tolerance to benchmark past the limit
python3 tests/benchmark_lakebase.py --levels 200 --max-fail-pct 30

# Or find the exact ceiling by stepping up gradually
python3 tests/benchmark_lakebase.py --levels 140,150,160,170
```

### Inconsistent Results Between Runs

- Use `--runs 3` for statistical rigor (shows min/max ranges)
- Ensure no other workloads are running on the endpoint
- Run smoke test first (`--levels 5`) to warm caches
- Use `--iterations 50` for more samples per worker (reduces variance)
- Allow 2+ seconds between runs (the script does this automatically between levels)

## Related Files

| File | Purpose |
|------|---------|
| `tests/benchmark_lakebase.py` | Benchmark script (standalone, ~750 lines) |
| `scripts/seed_lakebase.py` | Seed script for populating test tables at scale |
| `baselines/` | Persisted JSON baseline reports |
| `tests/test_lakebase.py` | Functional validation tests (connectivity, CRUD, token refresh) |
| `app/backend/main.py` | App connection pattern with host caching |
| `docs/testing_skill.md` | Full test suite runbook including this benchmark |
