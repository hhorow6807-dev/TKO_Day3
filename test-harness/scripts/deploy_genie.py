"""Deploy Genie Space for the test harness."""
import os
import json
from databricks.sdk import WorkspaceClient

CATALOG = os.environ.get("TEST_HARNESS_CATALOG", "test_harness_catalog")
WAREHOUSE_ID = os.environ.get("TEST_HARNESS_WAREHOUSE_ID")
STATE_FILE = os.path.join(os.path.dirname(__file__), ".deploy_state.json")


def _load_state():
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE) as f:
            return json.load(f)
    return {}


def _save_state(state):
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2)


def deploy():
    w = WorkspaceClient()

    space_name = "Test Harness Analytics"
    description = "Natural language analytics over e-commerce data"

    tables = [
        f"{CATALOG}.gold.gold_customer_summary",
        f"{CATALOG}.gold.gold_order_metrics",
        f"{CATALOG}.gold.gold_product_performance",
        f"{CATALOG}.gold.gold_category_trends",
        f"{CATALOG}.gold.gold_regional_summary",
    ]

    sample_questions = [
        "What are the top 10 products by revenue?",
        "Which customer segments have the highest order frequency?",
        "What is the monthly revenue trend?",
        "Which regions generate the most revenue?",
        "What are the most popular product categories?",
        "Show me the daily order volume for the last 30 days",
        "Which customers have the highest average order value?",
        "What percentage of orders are cancelled?",
    ]

    body = {
        "title": space_name,
        "description": description,
        "warehouse_id": WAREHOUSE_ID,
        "table_identifiers": tables,
        "curated_questions": [{"question": q} for q in sample_questions],
    }

    # Check if exists
    existing = None
    try:
        response = w.api_client.do("GET", "/api/2.0/genie/spaces")
        for space in response.get("spaces", []):
            if space.get("title") == space_name:
                existing = space
                break
    except Exception:
        pass

    if existing:
        space_id = existing["space_id"]
        print(f"Updating existing Genie Space: {space_id}")
        w.api_client.do("PATCH", f"/api/2.0/genie/spaces/{space_id}", body=body)
    else:
        print("Creating new Genie Space...")
        result = w.api_client.do("POST", "/api/2.0/genie/spaces", body=body)
        space_id = result["space_id"]

    print(f"Genie Space deployed: {space_id}")
    print(f"  Name: {space_name}")
    print(f"  Tables: {len(tables)}")
    print(f"  Sample questions: {len(sample_questions)}")

    state = _load_state()
    state["genie_space_id"] = space_id
    state["genie_space_name"] = space_name
    _save_state(state)

    return space_id


if __name__ == "__main__":
    deploy()
