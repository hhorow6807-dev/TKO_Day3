#!/usr/bin/env python3
"""
Lakebase Autoscale Benchmark
Measures read query latency (P50/P99) under concurrent load against Lakebase Autoscaling.

Usage:
    python tests/benchmark_lakebase.py                       # defaults: 50,100,200 connections
    python tests/benchmark_lakebase.py --levels 10,25,50     # custom concurrency levels
    python tests/benchmark_lakebase.py --iterations 50       # more queries per worker
    python tests/benchmark_lakebase.py --no-rich             # plain text output
    python tests/benchmark_lakebase.py --json                # JSON output to stdout
"""
import argparse
import json
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field, asdict
from threading import Lock

import psycopg
from databricks.sdk import WorkspaceClient

# --- Configuration ---
PROJECT_NAME = os.environ.get("TEST_HARNESS_LAKEBASE_PROJECT", "test-harness-db")
BRANCH = os.environ.get("TEST_HARNESS_LAKEBASE_BRANCH", "production")
ENDPOINT = os.environ.get("TEST_HARNESS_LAKEBASE_ENDPOINT", "primary")
DATABASE = os.environ.get("TEST_HARNESS_LAKEBASE_DATABASE", "databricks_postgres")

_ENDPOINT_PATH = f"projects/{PROJECT_NAME}/branches/{BRANCH}/endpoints/{ENDPOINT}"

# --- Rich import with graceful fallback ---
_USE_RICH = True
try:
    from rich.console import Console
    from rich.table import Table
    from rich.panel import Panel
    from rich.text import Text
except ImportError:
    _USE_RICH = False


# --- Data classes ---
@dataclass
class QueryResult:
    query_name: str
    category: str
    worker_id: int
    latency_ms: float
    success: bool
    error: str = ""
    timestamp: float = 0.0


@dataclass
class ConnectionResult:
    worker_id: int
    latency_ms: float
    success: bool
    error: str = ""


@dataclass
class LevelMetrics:
    concurrency: int
    conn_total_time_s: float = 0.0
    conn_avg_ms: float = 0.0
    conn_failures: int = 0
    query_results: list = field(default_factory=list)
    p50_ms: float = 0.0
    p99_ms: float = 0.0
    mean_ms: float = 0.0
    min_ms: float = 0.0
    max_ms: float = 0.0
    qps: float = 0.0
    total_queries: int = 0
    errors: int = 0
    per_query: dict = field(default_factory=dict)


# --- Percentile helper ---
def percentile(sorted_values, p):
    """Compute percentile via linear interpolation on a sorted list."""
    if not sorted_values:
        return 0.0
    n = len(sorted_values)
    k = (p / 100.0) * (n - 1)
    f = int(k)
    c = f + 1
    if c >= n:
        return sorted_values[-1]
    d = k - f
    return sorted_values[f] + d * (sorted_values[c] - sorted_values[f])


# --- DNS resolution with macOS dig workaround ---
def resolve_host(hostname):
    """Resolve hostname to IP, using dig as fallback for macOS DNS issues."""
    # Try dig first (more reliable on macOS with .cloud.databricks.com domains)
    try:
        result = subprocess.run(
            ["dig", "+short", hostname],
            capture_output=True, text=True, timeout=10,
        )
        ips = [line.strip() for line in result.stdout.strip().split("\n") if line.strip()]
        # Filter to IPv4 addresses (skip CNAMEs)
        ipv4 = [ip for ip in ips if all(c.isdigit() or c == "." for c in ip)]
        if ipv4:
            return ipv4[0]
    except (subprocess.TimeoutExpired, FileNotFoundError):
        pass

    # Fallback to Python socket
    import socket
    try:
        return socket.gethostbyname(hostname)
    except socket.gaierror:
        return None


# --- Schema discovery ---
def discover_columns(conn, tables):
    """Discover column names for each table via information_schema."""
    schema = {}
    with conn.cursor() as cur:
        for table in tables:
            cur.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name = %s ORDER BY ordinal_position",
                (table,),
            )
            schema[table] = [row[0] for row in cur.fetchall()]
    return schema


# --- Query definitions ---
def build_queries(schema):
    """Build the 5 benchmark queries, adapting to actual column names."""
    cust_cols = schema.get("customers", [])
    order_cols = schema.get("orders", [])

    # Determine key column names with fallbacks
    cust_id = "customer_id" if "customer_id" in cust_cols else (cust_cols[0] if cust_cols else "id")
    cust_name = "name" if "name" in cust_cols else ("customer_name" if "customer_name" in cust_cols else cust_id)

    order_id = "order_id" if "order_id" in order_cols else (order_cols[0] if order_cols else "id")
    order_cust_id = "customer_id" if "customer_id" in order_cols else cust_id
    order_status = "status" if "status" in order_cols else None
    order_amount = next(
        (c for c in ["total", "amount", "total_amount", "order_total", "total_price"] if c in order_cols),
        None,
    )

    queries = [
        {
            "name": "point_lookup",
            "category": "simple",
            "sql": f"SELECT * FROM customers WHERE {cust_id} = 1",
        },
        {
            "name": "full_scan_count",
            "category": "simple",
            "sql": "SELECT COUNT(*) FROM orders",
        },
    ]

    # filtered_aggregate — needs a groupable column and an aggregate column
    if order_status and order_amount:
        queries.append({
            "name": "filtered_aggregate",
            "category": "medium",
            "sql": f"SELECT {order_status}, COUNT(*), SUM({order_amount}) FROM orders GROUP BY {order_status}",
        })
    elif order_status:
        queries.append({
            "name": "filtered_aggregate",
            "category": "medium",
            "sql": f"SELECT {order_status}, COUNT(*) FROM orders GROUP BY {order_status}",
        })
    else:
        queries.append({
            "name": "filtered_aggregate",
            "category": "medium",
            "sql": f"SELECT {order_cust_id}, COUNT(*) FROM orders GROUP BY {order_cust_id}",
        })

    # join_query
    if order_amount:
        queries.append({
            "name": "join_query",
            "category": "complex",
            "sql": (
                f"SELECT c.{cust_id}, c.{cust_name}, COUNT(o.{order_id}) AS order_count, "
                f"SUM(o.{order_amount}) AS total_amount "
                f"FROM customers c JOIN orders o ON c.{cust_id} = o.{order_cust_id} "
                f"GROUP BY c.{cust_id}, c.{cust_name}"
            ),
        })
    else:
        queries.append({
            "name": "join_query",
            "category": "complex",
            "sql": (
                f"SELECT c.{cust_id}, c.{cust_name}, COUNT(o.{order_id}) AS order_count "
                f"FROM customers c JOIN orders o ON c.{cust_id} = o.{order_cust_id} "
                f"GROUP BY c.{cust_id}, c.{cust_name}"
            ),
        })

    # subquery_lookup
    queries.append({
        "name": "subquery_lookup",
        "category": "complex",
        "sql": (
            f"SELECT * FROM customers WHERE {cust_id} IN "
            f"(SELECT DISTINCT {order_cust_id} FROM orders)"
        ),
    })

    return queries


# --- Setup ---
def setup():
    """Authenticate, resolve DNS, discover schema. Returns (conn_params, queries, warmup_time)."""
    w = WorkspaceClient()

    print("Resolving endpoint...")
    endpoint_resp = w.api_client.do(
        "GET",
        f"/api/2.0/postgres/projects/{PROJECT_NAME}/branches/{BRANCH}/endpoints/{ENDPOINT}",
    )
    host = endpoint_resp["status"]["hosts"]["host"]
    state = endpoint_resp["status"]["current_state"]
    print(f"  Endpoint: {host} (state: {state})")

    # DNS resolution
    print("Resolving DNS...")
    hostaddr = resolve_host(host)
    if not hostaddr:
        print(f"FATAL: Cannot resolve {host}")
        print("  On macOS, this is a known issue. Try: dig +short " + host)
        raise RuntimeError(f"DNS resolution failed for {host}")
    print(f"  Resolved: {hostaddr}")

    # Credential
    print("Generating credential...")
    cred_resp = w.api_client.do(
        "POST",
        "/api/2.0/postgres/credentials",
        body={"endpoint": _ENDPOINT_PATH},
    )
    token = cred_resp["token"]
    user = w.current_user.me().user_name
    print(f"  User: {user}")

    conn_params = {
        "host": host,
        "hostaddr": hostaddr,
        "dbname": DATABASE,
        "user": user,
        "password": token,
        "sslmode": "require",
    }

    # Warm-up: first connection wakes scale-to-zero
    print("Warm-up connection (may wake scale-to-zero)...")
    warmup_start = time.perf_counter()
    conn = psycopg.connect(**conn_params)
    with conn.cursor() as cur:
        cur.execute("SELECT 1")
        cur.fetchone()
    warmup_time = time.perf_counter() - warmup_start
    scale_note = " (scale-from-zero detected)" if warmup_time > 2.0 else ""
    print(f"  Warm-up: {warmup_time:.1f}s{scale_note}")

    # Discover schema
    print("Discovering schema...")
    schema = discover_columns(conn, ["customers", "orders"])
    for table, cols in schema.items():
        print(f"  {table}: {', '.join(cols[:8])}")
    conn.close()

    queries = build_queries(schema)
    print(f"  Built {len(queries)} benchmark queries")
    for q in queries:
        print(f"    [{q['category']}] {q['name']}")

    return conn_params, queries, warmup_time


# --- Connection creation ---
def create_connections(conn_params, count, max_parallel=50):
    """Create N connections in parallel. Returns (connections, results, elapsed)."""
    connections = [None] * count
    results = []
    lock = Lock()

    def _create(idx):
        t0 = time.perf_counter()
        try:
            c = psycopg.connect(**conn_params)
            elapsed = (time.perf_counter() - t0) * 1000
            with lock:
                connections[idx] = c
            return ConnectionResult(worker_id=idx, latency_ms=elapsed, success=True)
        except Exception as e:
            elapsed = (time.perf_counter() - t0) * 1000
            return ConnectionResult(worker_id=idx, latency_ms=elapsed, success=False, error=str(e))

    batch_start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=min(count, max_parallel)) as pool:
        futures = {pool.submit(_create, i): i for i in range(count)}
        for f in as_completed(futures):
            results.append(f.result())
    total_time = time.perf_counter() - batch_start

    valid = [c for c in connections if c is not None]
    return valid, results, total_time


def close_connections(connections):
    """Close all connections, ignoring errors."""
    for c in connections:
        try:
            c.close()
        except Exception:
            pass


# --- Benchmark execution ---
def run_benchmark_level(connections, queries, iterations):
    """Run benchmark queries across all connections. Returns list of QueryResult."""
    all_results = []
    lock = Lock()

    def _worker(worker_id, conn):
        local_results = []
        for i in range(iterations):
            q = queries[i % len(queries)]
            t0 = time.perf_counter()
            try:
                with conn.cursor() as cur:
                    cur.execute(q["sql"])
                    cur.fetchall()
                elapsed = (time.perf_counter() - t0) * 1000
                local_results.append(QueryResult(
                    query_name=q["name"],
                    category=q["category"],
                    worker_id=worker_id,
                    latency_ms=elapsed,
                    success=True,
                    timestamp=t0,
                ))
            except Exception as e:
                elapsed = (time.perf_counter() - t0) * 1000
                local_results.append(QueryResult(
                    query_name=q["name"],
                    category=q["category"],
                    worker_id=worker_id,
                    latency_ms=elapsed,
                    success=False,
                    error=str(e),
                    timestamp=t0,
                ))
        with lock:
            all_results.extend(local_results)

    with ThreadPoolExecutor(max_workers=len(connections)) as pool:
        futures = [pool.submit(_worker, i, conn) for i, conn in enumerate(connections)]
        for f in as_completed(futures):
            f.result()  # propagate exceptions

    return all_results


# --- Metrics computation ---
def compute_metrics(concurrency, conn_results, conn_time, query_results):
    """Compute aggregate metrics for a concurrency level."""
    m = LevelMetrics(concurrency=concurrency)

    # Connection metrics
    m.conn_total_time_s = conn_time
    successful_conns = [r for r in conn_results if r.success]
    m.conn_failures = sum(1 for r in conn_results if not r.success)
    if successful_conns:
        m.conn_avg_ms = sum(r.latency_ms for r in successful_conns) / len(successful_conns)

    # Query metrics
    m.query_results = query_results
    successful = [r for r in query_results if r.success]
    m.total_queries = len(query_results)
    m.errors = sum(1 for r in query_results if not r.success)

    if successful:
        latencies = sorted(r.latency_ms for r in successful)
        m.p50_ms = percentile(latencies, 50)
        m.p99_ms = percentile(latencies, 99)
        m.mean_ms = sum(latencies) / len(latencies)
        m.min_ms = latencies[0]
        m.max_ms = latencies[-1]

        # QPS: total successful queries / wall-clock time of benchmark
        timestamps = [r.timestamp for r in successful]
        wall_time = max(timestamps) - min(timestamps) if len(timestamps) > 1 else 1.0
        # Add average query time to account for the last query's execution
        wall_time += m.mean_ms / 1000.0
        m.qps = len(successful) / wall_time if wall_time > 0 else 0

    # Per-query breakdown
    query_names = sorted(set(r.query_name for r in query_results))
    for qn in query_names:
        q_successful = sorted(
            (r.latency_ms for r in successful if r.query_name == qn)
        )
        cat = next((r.category for r in query_results if r.query_name == qn), "?")
        if q_successful:
            m.per_query[qn] = {
                "category": cat,
                "p50": percentile(q_successful, 50),
                "p99": percentile(q_successful, 99),
                "count": len(q_successful),
            }
        else:
            m.per_query[qn] = {"category": cat, "p50": 0, "p99": 0, "count": 0}

    return m


# --- Histogram buckets ---
def latency_histogram(query_results, buckets=None):
    """Build a histogram of latencies for successful queries."""
    if buckets is None:
        buckets = [0, 5, 10, 25, 50, 100, 250, 500, 1000]
    latencies = [r.latency_ms for r in query_results if r.success]
    if not latencies:
        return []
    total = len(latencies)
    hist = []
    for i in range(len(buckets)):
        lo = buckets[i]
        hi = buckets[i + 1] if i + 1 < len(buckets) else float("inf")
        label = f"{lo}-{hi:.0f}ms" if hi != float("inf") else f"{lo}ms+"
        count = sum(1 for l in latencies if lo <= l < hi)
        pct = (count / total) * 100 if total else 0
        hist.append((label, count, pct))
    return hist


# --- Rich report ---
def print_rich_report(all_metrics, warmup_time, levels):
    """Print a rich formatted report."""
    console = Console()

    # Header
    header = Text()
    header.append("Lakebase Autoscale Benchmark Report\n", style="bold")
    header.append(f"Endpoint: {PROJECT_NAME} / {BRANCH}\n")
    scale_note = " (scale-from-zero detected)" if warmup_time > 2.0 else ""
    header.append(f"Warm-up:  {warmup_time:.1f}s{scale_note}")
    console.print(Panel(header, expand=False))
    console.print()

    # Connection creation table
    console.rule("Connection Creation")
    t = Table()
    t.add_column("Concurrency", justify="right")
    t.add_column("Total Time", justify="right")
    t.add_column("Avg/Conn", justify="right")
    t.add_column("Failures", justify="right")
    for m in all_metrics:
        t.add_row(
            str(m.concurrency),
            f"{m.conn_total_time_s:.1f}s",
            f"{m.conn_avg_ms:.0f} ms",
            str(m.conn_failures),
        )
    console.print(t)
    console.print()

    # Query latency summary
    console.rule("Query Latency Summary")
    t = Table()
    t.add_column("Concurrency", justify="right")
    t.add_column("P50 (ms)", justify="right")
    t.add_column("P99 (ms)", justify="right")
    t.add_column("Mean", justify="right")
    t.add_column("QPS", justify="right")
    t.add_column("Errors", justify="right")
    for m in all_metrics:
        t.add_row(
            str(m.concurrency),
            f"{m.p50_ms:.1f}",
            f"{m.p99_ms:.1f}",
            f"{m.mean_ms:.1f}",
            f"{m.qps:,.0f}",
            str(m.errors),
        )
    console.print(t)
    console.print()

    # Per-query breakdown
    console.rule("Latency by Query Type")
    t = Table()
    t.add_column("Query")
    t.add_column("Category")
    for m in all_metrics:
        t.add_column(f"{m.concurrency} conn\nP50/P99", justify="right")
    # Collect all query names
    all_qnames = []
    for m in all_metrics:
        for qn in m.per_query:
            if qn not in all_qnames:
                all_qnames.append(qn)
    for qn in all_qnames:
        row = [qn]
        cat = "?"
        for m in all_metrics:
            pq = m.per_query.get(qn, {})
            cat = pq.get("category", cat)
            p50 = pq.get("p50", 0)
            p99 = pq.get("p99", 0)
            row.append(f"{p50:.0f}/{p99:.0f}")
        row.insert(1, cat)
        t.add_row(*row)
    console.print(t)
    console.print()

    # Histogram for the highest concurrency level
    if all_metrics:
        highest = all_metrics[-1]
        console.rule(f"Latency Distribution ({highest.concurrency} connections)")
        hist = latency_histogram(highest.query_results)
        if hist:
            max_pct = max(h[2] for h in hist) if hist else 1
            for label, count, pct in hist:
                if count == 0:
                    continue
                bar_len = int((pct / max_pct) * 30) if max_pct > 0 else 0
                bar = "\u2588" * bar_len + "\u2591" * (30 - bar_len)
                console.print(f"  {label:>10s}  {bar}  {pct:4.1f}%  ({count})")
        console.print()


# --- Plain text report ---
def print_plain_report(all_metrics, warmup_time, levels):
    """Print a plain text report (no rich dependency)."""
    print("=" * 60)
    print("  Lakebase Autoscale Benchmark Report")
    print(f"  Endpoint: {PROJECT_NAME} / {BRANCH}")
    scale_note = " (scale-from-zero detected)" if warmup_time > 2.0 else ""
    print(f"  Warm-up:  {warmup_time:.1f}s{scale_note}")
    print("=" * 60)

    print("\n-- Connection Creation --")
    print(f"  {'Concurrency':>12s}  {'Total Time':>10s}  {'Avg/Conn':>10s}  {'Failures':>8s}")
    for m in all_metrics:
        print(f"  {m.concurrency:>12d}  {m.conn_total_time_s:>9.1f}s  {m.conn_avg_ms:>8.0f}ms  {m.conn_failures:>8d}")

    print("\n-- Query Latency Summary --")
    print(f"  {'Concurrency':>12s}  {'P50(ms)':>8s}  {'P99(ms)':>8s}  {'Mean':>8s}  {'QPS':>8s}  {'Errors':>6s}")
    for m in all_metrics:
        print(f"  {m.concurrency:>12d}  {m.p50_ms:>8.1f}  {m.p99_ms:>8.1f}  {m.mean_ms:>8.1f}  {m.qps:>8.0f}  {m.errors:>6d}")

    print("\n-- Latency by Query Type --")
    header = f"  {'Query':<22s}  {'Cat':<8s}"
    for m in all_metrics:
        header += f"  {m.concurrency} conn P50/P99"
    print(header)
    all_qnames = []
    for m in all_metrics:
        for qn in m.per_query:
            if qn not in all_qnames:
                all_qnames.append(qn)
    for qn in all_qnames:
        row = f"  {qn:<22s}"
        cat = "?"
        for m in all_metrics:
            pq = m.per_query.get(qn, {})
            cat = pq.get("category", cat)
            p50 = pq.get("p50", 0)
            p99 = pq.get("p99", 0)
            row += f"  {p50:>5.0f}/{p99:<5.0f}       "
        row = f"  {qn:<22s}  {cat:<8s}" + "".join(
            f"  {m.per_query.get(qn, {}).get('p50', 0):>5.0f}/{m.per_query.get(qn, {}).get('p99', 0):<5.0f}       "
            for m in all_metrics
        )
        print(row)

    # Histogram
    if all_metrics:
        highest = all_metrics[-1]
        print(f"\n-- Latency Distribution ({highest.concurrency} connections) --")
        hist = latency_histogram(highest.query_results)
        if hist:
            max_pct = max(h[2] for h in hist) if hist else 1
            for label, count, pct in hist:
                if count == 0:
                    continue
                bar_len = int((pct / max_pct) * 20) if max_pct > 0 else 0
                bar = "#" * bar_len + "." * (20 - bar_len)
                print(f"  {label:>10s}  {bar}  {pct:4.1f}%  ({count})")

    print()


# --- JSON output ---
def json_report(all_metrics, warmup_time):
    """Return a JSON-serializable dict of the full report."""
    report = {
        "endpoint": PROJECT_NAME,
        "branch": BRANCH,
        "warmup_time_s": round(warmup_time, 2),
        "levels": [],
    }
    for m in all_metrics:
        level = {
            "concurrency": m.concurrency,
            "connection": {
                "total_time_s": round(m.conn_total_time_s, 2),
                "avg_ms": round(m.conn_avg_ms, 1),
                "failures": m.conn_failures,
            },
            "query_latency": {
                "p50_ms": round(m.p50_ms, 1),
                "p99_ms": round(m.p99_ms, 1),
                "mean_ms": round(m.mean_ms, 1),
                "min_ms": round(m.min_ms, 1),
                "max_ms": round(m.max_ms, 1),
                "qps": round(m.qps, 1),
                "total_queries": m.total_queries,
                "errors": m.errors,
            },
            "per_query": {
                qn: {
                    "category": v["category"],
                    "p50_ms": round(v["p50"], 1),
                    "p99_ms": round(v["p99"], 1),
                    "count": v["count"],
                }
                for qn, v in m.per_query.items()
            },
        }
        report["levels"].append(level)
    return report


# --- Main ---
def main():
    parser = argparse.ArgumentParser(description="Lakebase Autoscale Benchmark")
    parser.add_argument(
        "--levels", type=str, default="50,100,200",
        help="Comma-separated concurrency levels (default: 50,100,200)",
    )
    parser.add_argument(
        "--iterations", type=int, default=20,
        help="Queries per worker per level (default: 20)",
    )
    parser.add_argument(
        "--no-rich", action="store_true",
        help="Force plain text output (no rich tables)",
    )
    parser.add_argument(
        "--json", dest="json_output", action="store_true",
        help="Output JSON to stdout",
    )
    parser.add_argument(
        "--max-fail-pct", type=float, default=10.0,
        help="Max connection failure %% before skipping a level (default: 10)",
    )
    args = parser.parse_args()

    levels = [int(x.strip()) for x in args.levels.split(",")]
    use_rich = _USE_RICH and not args.no_rich and not args.json_output

    print(f"Lakebase Autoscale Benchmark")
    print(f"  Levels: {levels}")
    print(f"  Iterations per worker: {args.iterations}")
    print()

    # Setup
    conn_params, queries, warmup_time = setup()
    print()

    all_metrics = []

    for level in levels:
        print(f"--- Benchmarking {level} connections ---")

        # Create connections
        print(f"  Creating {level} connections...")
        connections, conn_results, conn_time = create_connections(conn_params, level)
        effective = len(connections)
        failures = level - effective
        print(f"  Created {effective}/{level} connections in {conn_time:.1f}s ({failures} failures)")

        fail_pct = (failures / level) * 100 if level else 0
        if fail_pct > args.max_fail_pct:
            print(f"  SKIPPING: {fail_pct:.0f}% connection failures exceeds --max-fail-pct {args.max_fail_pct:.0f}%")
            close_connections(connections)
            time.sleep(2)
            continue

        if not connections:
            print(f"  SKIPPING: no connections established")
            time.sleep(2)
            continue

        # Warm caches: run each query once on the first connection
        print(f"  Warming query caches...")
        for q in queries:
            try:
                with connections[0].cursor() as cur:
                    cur.execute(q["sql"])
                    cur.fetchall()
            except Exception as e:
                print(f"    WARNING: {q['name']} failed: {e}")

        # Run benchmark
        total_queries = effective * args.iterations
        print(f"  Running {total_queries} queries across {effective} workers...")
        query_results = run_benchmark_level(connections, queries, args.iterations)

        # Compute metrics
        metrics = compute_metrics(level, conn_results, conn_time, query_results)
        all_metrics.append(metrics)

        print(f"  P50={metrics.p50_ms:.1f}ms  P99={metrics.p99_ms:.1f}ms  "
              f"QPS={metrics.qps:,.0f}  Errors={metrics.errors}")

        # Cleanup
        close_connections(connections)
        print(f"  Connections closed. Settling 2s...")
        time.sleep(2)
        print()

    if not all_metrics:
        print("No levels completed successfully.")
        return 1

    # Report
    if args.json_output:
        print(json.dumps(json_report(all_metrics, warmup_time), indent=2))
    elif use_rich:
        print_rich_report(all_metrics, warmup_time, levels)
    else:
        print_plain_report(all_metrics, warmup_time, levels)

    return 0


if __name__ == "__main__":
    sys.exit(main())
