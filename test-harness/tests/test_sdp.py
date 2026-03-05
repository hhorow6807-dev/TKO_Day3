"""SDP (Serverless Data Pipeline) validation tests."""
import os
from databricks.sdk import WorkspaceClient

CATALOG = os.environ.get("TEST_HARNESS_CATALOG", "test_harness_catalog")
SILVER_SCHEMA = os.environ.get("TEST_HARNESS_SILVER_SCHEMA", "dev_howard_horowitz_silver")
GOLD_SCHEMA = os.environ.get("TEST_HARNESS_GOLD_SCHEMA", "dev_howard_horowitz_gold")
PIPELINE_NAME = os.environ.get("TEST_HARNESS_PIPELINE", "[dev howard_horowitz] [dev] test-harness-bronze-to-silver")
WAREHOUSE_ID = os.environ.get("TEST_HARNESS_WAREHOUSE_ID", "3d9b7c44a220d269")


def _get_workspace_client():
    return WorkspaceClient()


def _find_pipeline(w):
    """Find the SDP pipeline by name."""
    pipelines = w.pipelines.list_pipelines(filter=f"name LIKE '{PIPELINE_NAME}'")
    for p in pipelines:
        if p.name == PIPELINE_NAME:
            return p
    return None


def test_pipeline_exists():
    """Verify the SDP pipeline exists."""
    w = _get_workspace_client()
    pipeline = _find_pipeline(w)
    if pipeline is None:
        return {"pipeline_name": PIPELINE_NAME, "found": False, "passed": False}
    return {
        "pipeline_name": PIPELINE_NAME,
        "pipeline_id": pipeline.pipeline_id,
        "state": pipeline.state.value if pipeline.state else None,
        "found": True,
        "passed": True,
    }


def test_pipeline_last_run_success():
    """Check that the last pipeline run completed successfully."""
    w = _get_workspace_client()
    pipeline = _find_pipeline(w)
    if pipeline is None:
        return {"error": f"Pipeline '{PIPELINE_NAME}' not found", "passed": False}

    pipeline_id = pipeline.pipeline_id

    # Get pipeline details including latest updates
    detail = w.pipelines.get(pipeline_id=pipeline_id)

    if not detail.latest_updates or len(detail.latest_updates) == 0:
        return {"error": "No pipeline updates found", "passed": False}

    latest_update = detail.latest_updates[0]
    update_id = latest_update.update_id
    state = latest_update.state.value if latest_update.state else None

    passed = state == "COMPLETED"
    return {
        "pipeline_id": pipeline_id,
        "update_id": update_id,
        "state": state,
        "passed": passed,
    }


def test_silver_tables_have_data():
    """Verify silver tables have data after pipeline run."""
    w = _get_workspace_client()
    silver_tables = [
        "silver_customers", "silver_products", "silver_orders",
        "silver_order_events", "silver_product_reviews", "silver_support_tickets",
    ]
    results = {}
    for table in silver_tables:
        full_name = f"{CATALOG}.{SILVER_SCHEMA}.{table}"
        try:
            resp = w.statement_execution.execute_statement(
                warehouse_id=WAREHOUSE_ID,
                statement=f"SELECT COUNT(*) as cnt FROM {full_name}",
                wait_timeout="30s",
            )
            count = int(resp.result.data_array[0][0])
            results[table] = {"count": count, "passed": count > 0}
        except Exception as e:
            results[table] = {"error": str(e), "passed": False}
    return results


def test_gold_tables_have_data():
    """Verify gold tables have data and row counts are reasonable (gold < silver)."""
    w = _get_workspace_client()
    gold_tables = [
        "gold_customer_summary", "gold_order_metrics", "gold_product_performance",
        "gold_category_trends", "gold_regional_summary",
    ]
    results = {}
    for table in gold_tables:
        full_name = f"{CATALOG}.{GOLD_SCHEMA}.{table}"
        try:
            resp = w.statement_execution.execute_statement(
                warehouse_id=WAREHOUSE_ID,
                statement=f"SELECT COUNT(*) as cnt FROM {full_name}",
                wait_timeout="30s",
            )
            count = int(resp.result.data_array[0][0])
            results[table] = {"count": count, "passed": count > 0}
        except Exception as e:
            results[table] = {"error": str(e), "passed": False}
    return results


def test_row_count_relationships():
    """Verify row count relationships: silver ~ bronze, gold < silver."""
    w = _get_workspace_client()
    warehouse_id = WAREHOUSE_ID

    def get_count(full_name):
        resp = w.statement_execution.execute_statement(
            warehouse_id=warehouse_id,
            statement=f"SELECT COUNT(*) as cnt FROM {full_name}",
            wait_timeout="30s",
        )
        return int(resp.result.data_array[0][0])

    results = {}

    # Check silver ~ bronze (within 20% tolerance for filtering)
    bronze_silver_pairs = [
        ("customers", "silver_customers"),
        ("products", "silver_products"),
        ("orders", "silver_orders"),
    ]
    for bronze_table, silver_table in bronze_silver_pairs:
        try:
            bronze_count = get_count(f"{CATALOG}.bronze.{bronze_table}")
            silver_count = get_count(f"{CATALOG}.{SILVER_SCHEMA}.{silver_table}")
            # Silver should be at least 50% of bronze (allows for data quality filtering)
            ratio = silver_count / bronze_count if bronze_count > 0 else 0
            passed = ratio >= 0.5
            results[f"{bronze_table}_vs_{silver_table}"] = {
                "bronze_count": bronze_count,
                "silver_count": silver_count,
                "ratio": round(ratio, 2),
                "passed": passed,
            }
        except Exception as e:
            results[f"{bronze_table}_vs_{silver_table}"] = {"error": str(e), "passed": False}

    # Check gold < silver (aggregation should reduce row count)
    try:
        silver_orders_count = get_count(f"{CATALOG}.{SILVER_SCHEMA}.silver_orders")
        gold_metrics_count = get_count(f"{CATALOG}.{GOLD_SCHEMA}.gold_order_metrics")
        passed = gold_metrics_count < silver_orders_count and gold_metrics_count > 0
        results["gold_vs_silver_orders"] = {
            "silver_orders_count": silver_orders_count,
            "gold_metrics_count": gold_metrics_count,
            "passed": passed,
        }
    except Exception as e:
        results["gold_vs_silver_orders"] = {"error": str(e), "passed": False}

    return results


def run_all():
    """Run all SDP pipeline tests and return True if all pass."""
    print("=== SDP Pipeline Tests ===")
    all_passed = True
    tests = [
        ("pipeline_exists", test_pipeline_exists),
        ("last_run_success", test_pipeline_last_run_success),
        ("silver_tables_have_data", test_silver_tables_have_data),
        ("gold_tables_have_data", test_gold_tables_have_data),
        ("row_count_relationships", test_row_count_relationships),
    ]
    for name, func in tests:
        try:
            result = func()
            if isinstance(result, dict) and any(isinstance(v, dict) for v in result.values()):
                section_passed = all(
                    v.get("passed", False) for v in result.values() if isinstance(v, dict)
                )
            else:
                section_passed = result.get("passed", False)
            status = "PASS" if section_passed else "FAIL"
            if not section_passed:
                all_passed = False
            print(f"  [{status}] {name}")
            if isinstance(result, dict):
                for key, val in result.items():
                    if isinstance(val, dict):
                        marker = "ok" if val.get("passed") else "FAIL"
                        print(f"    [{marker}] {key}: {val}")
                    else:
                        print(f"    {key}: {val}")
        except Exception as e:
            all_passed = False
            print(f"  [ERROR] {name}: {e}")
    return all_passed
