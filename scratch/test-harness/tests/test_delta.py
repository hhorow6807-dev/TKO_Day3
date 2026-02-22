"""Delta table validation tests."""
import os
from databricks.sdk import WorkspaceClient

CATALOG = os.environ.get("TEST_HARNESS_CATALOG", "test_harness_catalog")
SILVER_SCHEMA = os.environ.get("TEST_HARNESS_SILVER_SCHEMA", "dev_howard_horowitz_silver")
GOLD_SCHEMA = os.environ.get("TEST_HARNESS_GOLD_SCHEMA", "dev_howard_horowitz_gold")
WAREHOUSE_ID = os.environ.get("TEST_HARNESS_WAREHOUSE_ID", "3d9b7c44a220d269")


def test_bronze_tables_exist():
    """Verify all bronze tables exist with expected row counts."""
    w = WorkspaceClient()
    expected = {
        "customers": (9000, 11000),
        "products": (900, 1100),
        "orders": (90000, 110000),
        "order_events": (450000, 550000),
        "product_reviews": (18000, 22000),
        "support_tickets": (4500, 5500),
    }
    results = {}
    for table, (min_rows, max_rows) in expected.items():
        full_name = f"{CATALOG}.bronze.{table}"
        resp = w.statement_execution.execute_statement(
            warehouse_id=WAREHOUSE_ID,
            statement=f"SELECT COUNT(*) as cnt FROM {full_name}",
            wait_timeout="30s",
        )
        count = int(resp.result.data_array[0][0])
        passed = min_rows <= count <= max_rows
        results[table] = {"count": count, "expected_range": (min_rows, max_rows), "passed": passed}
    return results


def test_cdf_enabled():
    """Verify Change Data Feed is enabled on orders and order_events."""
    w = WorkspaceClient()
    results = {}
    for table in ["orders", "order_events"]:
        full_name = f"{CATALOG}.bronze.{table}"
        props_resp = w.statement_execution.execute_statement(
            warehouse_id=WAREHOUSE_ID,
            statement=f"SHOW TBLPROPERTIES {full_name}",
            wait_timeout="30s",
        )
        cdf_found = False
        for row in props_resp.result.data_array:
            if row[0] == "delta.enableChangeDataFeed" and row[1] == "true":
                cdf_found = True
        results[table] = {"cdf_enabled": cdf_found, "passed": cdf_found}
    return results


def test_time_travel():
    """Test time travel by reading table as of version 0."""
    w = WorkspaceClient()
    results = {}
    for table in ["customers", "orders"]:
        full_name = f"{CATALOG}.bronze.{table}"
        try:
            resp = w.statement_execution.execute_statement(
                warehouse_id=WAREHOUSE_ID,
                statement=f"SELECT COUNT(*) as cnt FROM {full_name} VERSION AS OF 0",
                wait_timeout="30s",
            )
            count = int(resp.result.data_array[0][0])
            results[table] = {"version_0_count": count, "passed": count > 0}
        except Exception as e:
            results[table] = {"error": str(e), "passed": False}
    return results


def test_table_schemas():
    """Verify table schemas match expected columns."""
    w = WorkspaceClient()
    expected_schemas = {
        "customers": ["customer_id", "name", "email", "region", "segment", "created_at"],
        "products": ["product_id", "name", "category", "price", "description"],
        "orders": ["order_id", "customer_id", "product_id", "quantity", "total", "order_date", "status"],
        "order_events": ["event_id", "order_id", "event_type", "event_timestamp"],
        "product_reviews": ["review_id", "product_id", "customer_id", "rating", "review_text", "created_at"],
        "support_tickets": ["ticket_id", "customer_id", "subject", "body", "priority", "status", "created_at"],
    }
    results = {}
    for table, expected_cols in expected_schemas.items():
        full_name = f"{CATALOG}.bronze.{table}"
        try:
            resp = w.statement_execution.execute_statement(
                warehouse_id=WAREHOUSE_ID,
                statement=f"DESCRIBE TABLE {full_name}",
                wait_timeout="30s",
            )
            actual_cols = [row[0] for row in resp.result.data_array if row[0] and not row[0].startswith("#")]
            missing = [c for c in expected_cols if c not in actual_cols]
            passed = len(missing) == 0
            results[table] = {
                "expected_columns": expected_cols,
                "actual_columns": actual_cols,
                "missing_columns": missing,
                "passed": passed,
            }
        except Exception as e:
            results[table] = {"error": str(e), "passed": False}
    return results


def test_silver_gold_tables_exist():
    """Verify SDP pipeline created silver and gold tables."""
    w = WorkspaceClient()
    silver_tables = [
        "silver_customers", "silver_products", "silver_orders",
        "silver_order_events", "silver_product_reviews", "silver_support_tickets",
    ]
    gold_tables = [
        "gold_customer_summary", "gold_order_metrics", "gold_product_performance",
        "gold_category_trends", "gold_regional_summary",
    ]

    results = {}
    schema_map = {"silver": SILVER_SCHEMA, "gold": GOLD_SCHEMA}
    for schema_key, tables in [("silver", silver_tables), ("gold", gold_tables)]:
        schema = schema_map[schema_key]
        for table in tables:
            full_name = f"{CATALOG}.{schema}.{table}"
            try:
                resp = w.statement_execution.execute_statement(
                    warehouse_id=WAREHOUSE_ID,
                    statement=f"SELECT COUNT(*) as cnt FROM {full_name}",
                    wait_timeout="30s",
                )
                count = int(resp.result.data_array[0][0])
                results[f"{schema}.{table}"] = {"count": count, "passed": count > 0}
            except Exception as e:
                results[f"{schema}.{table}"] = {"error": str(e), "passed": False}
    return results


def run_all():
    """Run all delta table tests and return True if all pass."""
    print("=== Delta Table Tests ===")
    all_passed = True
    for name, func in [
        ("bronze_tables", test_bronze_tables_exist),
        ("cdf_enabled", test_cdf_enabled),
        ("time_travel", test_time_travel),
        ("table_schemas", test_table_schemas),
        ("silver_gold_tables", test_silver_gold_tables_exist),
    ]:
        try:
            result = func()
            section_passed = all(v.get("passed", False) for v in result.values())
            status = "PASS" if section_passed else "FAIL"
            if not section_passed:
                all_passed = False
            print(f"  [{status}] {name}")
            for key, val in result.items():
                marker = "ok" if val.get("passed") else "FAIL"
                print(f"    [{marker}] {key}: {val}")
        except Exception as e:
            all_passed = False
            print(f"  [ERROR] {name}: {e}")
    return all_passed
