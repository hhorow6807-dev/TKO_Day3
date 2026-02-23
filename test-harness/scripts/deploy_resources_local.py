"""Deploy Genie Space, Dashboard, and Agent Bricks using Databricks SDK.
Runs locally using the test-harness CLI profile.
"""
import json
import os
import sys
from databricks.sdk import WorkspaceClient

# Use the test-harness profile
w = WorkspaceClient(profile="test-harness")

CATALOG = "test_harness_catalog"
GOLD_SCHEMA = "dev_howard_horowitz_gold"
SILVER_SCHEMA = "dev_howard_horowitz_silver"
WAREHOUSE_ID = "3d9b7c44a220d269"

# =============================================================================
# 1. GENIE SPACE
# =============================================================================
print("=== Deploying Genie Space ===")

tables = [
    f"{CATALOG}.{GOLD_SCHEMA}.gold_customer_summary",
    f"{CATALOG}.{GOLD_SCHEMA}.gold_order_metrics",
    f"{CATALOG}.{GOLD_SCHEMA}.gold_product_performance",
    f"{CATALOG}.{GOLD_SCHEMA}.gold_category_trends",
    f"{CATALOG}.{GOLD_SCHEMA}.gold_regional_summary",
]

sample_questions = [
    "What are the top 10 products by revenue?",
    "Which customer segments have the highest order frequency?",
    "What is the monthly revenue trend?",
    "Which regions generate the most revenue?",
    "What percentage of orders are cancelled?",
]

# Check for existing
genie_space_id = None
try:
    resp = w.api_client.do("GET", "/api/2.0/genie/spaces")
    for space in resp.get("spaces", []):
        if space.get("title") == "Test Harness Analytics":
            genie_space_id = space["space_id"]
            print(f"  Found existing Genie Space: {genie_space_id}")
            break
except Exception as e:
    print(f"  Could not list spaces: {e}")

if genie_space_id is None:
    # Try creating via the Genie API
    try:
        from databricks.sdk.service.dashboards import GenieCreateRequestV2, GenieTableIdentifier

        result = w.genie.create(
            display_name="Test Harness Analytics",
            description="Natural language analytics over e-commerce data",
            warehouse_id=WAREHOUSE_ID,
            table_identifiers=[
                GenieTableIdentifier(table_name=t) for t in tables
            ],
            curated_questions=[
                {"question": q} for q in sample_questions
            ],
        )
        genie_space_id = result.space_id
        print(f"  Created Genie Space: {genie_space_id}")
    except Exception as e1:
        print(f"  SDK Genie create failed: {e1}")
        # Try REST API with different format
        try:
            result = w.api_client.do("POST", "/api/2.0/genie/spaces", body={
                "display_name": "Test Harness Analytics",
                "description": "Natural language analytics over e-commerce data",
                "warehouse_id": WAREHOUSE_ID,
                "table_identifiers": tables,
                "curated_questions": [{"question": q} for q in sample_questions],
            })
            genie_space_id = result.get("space_id")
            print(f"  Created Genie Space via REST: {genie_space_id}")
        except Exception as e2:
            print(f"  REST Genie create also failed: {e2}")
            print("  Genie Space will need manual creation.")

print(f"  Genie Space ID: {genie_space_id or 'NOT CREATED'}")

# =============================================================================
# 2. AI/BI DASHBOARD
# =============================================================================
print("\n=== Deploying AI/BI Dashboard ===")

dashboard_name = "[test-harness] E-Commerce Analytics"

datasets = [
    {
        "name": "revenue_by_month",
        "displayName": "Revenue by Month",
        "query": f"SELECT DATE_TRUNC('month', order_date) as month, SUM(daily_revenue) as revenue, SUM(daily_orders) as orders FROM {CATALOG}.{GOLD_SCHEMA}.gold_order_metrics GROUP BY 1 ORDER BY 1",
    },
    {
        "name": "orders_by_status",
        "displayName": "Orders by Status",
        "query": f"SELECT status, COUNT(*) as count, SUM(total) as revenue FROM {CATALOG}.{SILVER_SCHEMA}.silver_orders GROUP BY status ORDER BY count DESC",
    },
    {
        "name": "top_products",
        "displayName": "Top Products",
        "query": f"SELECT name, category, total_revenue, total_sold, avg_rating FROM {CATALOG}.{GOLD_SCHEMA}.gold_product_performance ORDER BY total_revenue DESC LIMIT 20",
    },
    {
        "name": "customer_segments",
        "displayName": "Customer Segments",
        "query": f"SELECT segment, COUNT(*) as customers, SUM(total_orders) as total_orders, SUM(total_revenue) as total_revenue, AVG(avg_order_value) as avg_order_value FROM {CATALOG}.{GOLD_SCHEMA}.gold_customer_summary GROUP BY segment",
    },
    {
        "name": "regional_performance",
        "displayName": "Regional Performance",
        "query": f"SELECT region, customer_count, total_orders, total_revenue, avg_order_value FROM {CATALOG}.{GOLD_SCHEMA}.gold_regional_summary ORDER BY total_revenue DESC",
    },
    {
        "name": "kpi_summary",
        "displayName": "KPI Summary",
        "query": f"SELECT SUM(daily_revenue) as total_revenue, SUM(daily_orders) as total_orders, AVG(avg_order_value) as avg_order_value, SUM(cancelled_count) as total_cancelled FROM {CATALOG}.{GOLD_SCHEMA}.gold_order_metrics",
    },
]

dashboard_def = {
    "pages": [
        {
            "name": "overview",
            "displayName": "Overview",
            "layout": [
                {
                    "widget": {
                        "name": "total_revenue_kpi",
                        "queries": [{"name": "main_query", "query": {"datasetName": "kpi_summary", "fields": [{"name": "total_revenue", "expression": "`total_revenue`"}], "disaggregated": True}}],
                        "spec": {"version": 2, "widgetType": "counter", "encodings": {"value": {"fieldName": "total_revenue", "displayName": "Total Revenue"}}},
                    },
                    "position": {"x": 0, "y": 0, "width": 2, "height": 3},
                },
                {
                    "widget": {
                        "name": "total_orders_kpi",
                        "queries": [{"name": "main_query", "query": {"datasetName": "kpi_summary", "fields": [{"name": "total_orders", "expression": "`total_orders`"}], "disaggregated": True}}],
                        "spec": {"version": 2, "widgetType": "counter", "encodings": {"value": {"fieldName": "total_orders", "displayName": "Total Orders"}}},
                    },
                    "position": {"x": 2, "y": 0, "width": 2, "height": 3},
                },
                {
                    "widget": {
                        "name": "avg_order_kpi",
                        "queries": [{"name": "main_query", "query": {"datasetName": "kpi_summary", "fields": [{"name": "avg_order_value", "expression": "`avg_order_value`"}], "disaggregated": True}}],
                        "spec": {"version": 2, "widgetType": "counter", "encodings": {"value": {"fieldName": "avg_order_value", "displayName": "Avg Order Value"}}},
                    },
                    "position": {"x": 4, "y": 0, "width": 2, "height": 3},
                },
                {
                    "widget": {
                        "name": "revenue_trend",
                        "queries": [{"name": "main_query", "query": {"datasetName": "revenue_by_month", "fields": [{"name": "month", "expression": "`month`"}, {"name": "revenue", "expression": "`revenue`"}], "disaggregated": True}}],
                        "spec": {"version": 3, "widgetType": "bar", "encodings": {"x": {"fieldName": "month", "scale": {"type": "temporal"}, "displayName": "Month"}, "y": {"fieldName": "revenue", "scale": {"type": "quantitative"}, "displayName": "Revenue"}}},
                    },
                    "position": {"x": 0, "y": 3, "width": 3, "height": 5},
                },
                {
                    "widget": {
                        "name": "order_status",
                        "queries": [{"name": "main_query", "query": {"datasetName": "orders_by_status", "fields": [{"name": "status", "expression": "`status`"}, {"name": "count", "expression": "`count`"}], "disaggregated": True}}],
                        "spec": {"version": 3, "widgetType": "pie", "encodings": {"angle": {"fieldName": "count", "displayName": "Count"}, "color": {"fieldName": "status", "displayName": "Status"}}},
                    },
                    "position": {"x": 3, "y": 3, "width": 3, "height": 5},
                },
                {
                    "widget": {
                        "name": "top_products_table",
                        "queries": [{"name": "main_query", "query": {"datasetName": "top_products", "fields": [{"name": "name", "expression": "`name`"}, {"name": "category", "expression": "`category`"}, {"name": "total_revenue", "expression": "`total_revenue`"}, {"name": "total_sold", "expression": "`total_sold`"}, {"name": "avg_rating", "expression": "`avg_rating`"}], "disaggregated": True}}],
                        "spec": {"version": 2, "widgetType": "table", "encodings": {"columns": [{"fieldName": "name", "displayName": "Product"}, {"fieldName": "category", "displayName": "Category"}, {"fieldName": "total_revenue", "displayName": "Revenue"}, {"fieldName": "total_sold", "displayName": "Units Sold"}, {"fieldName": "avg_rating", "displayName": "Avg Rating"}]}},
                    },
                    "position": {"x": 0, "y": 8, "width": 6, "height": 5},
                },
            ],
        },
        {
            "name": "segments",
            "displayName": "Segments & Regions",
            "layout": [
                {
                    "widget": {
                        "name": "segment_revenue",
                        "queries": [{"name": "main_query", "query": {"datasetName": "customer_segments", "fields": [{"name": "segment", "expression": "`segment`"}, {"name": "total_revenue", "expression": "`total_revenue`"}], "disaggregated": True}}],
                        "spec": {"version": 3, "widgetType": "bar", "encodings": {"x": {"fieldName": "segment", "scale": {"type": "categorical"}, "displayName": "Segment"}, "y": {"fieldName": "total_revenue", "scale": {"type": "quantitative"}, "displayName": "Revenue"}}},
                    },
                    "position": {"x": 0, "y": 0, "width": 3, "height": 5},
                },
                {
                    "widget": {
                        "name": "regional_perf",
                        "queries": [{"name": "main_query", "query": {"datasetName": "regional_performance", "fields": [{"name": "region", "expression": "`region`"}, {"name": "total_revenue", "expression": "`total_revenue`"}], "disaggregated": True}}],
                        "spec": {"version": 3, "widgetType": "bar", "encodings": {"x": {"fieldName": "region", "scale": {"type": "categorical"}, "displayName": "Region"}, "y": {"fieldName": "total_revenue", "scale": {"type": "quantitative"}, "displayName": "Revenue"}}},
                    },
                    "position": {"x": 3, "y": 0, "width": 3, "height": 5},
                },
            ],
        },
    ],
    "datasets": datasets,
}

# Check existing
dashboard_id = None
try:
    for d in w.lakeview.list():
        if d.display_name == dashboard_name:
            dashboard_id = d.dashboard_id
            print(f"  Found existing dashboard: {dashboard_id}")
            break
except Exception as e:
    print(f"  Could not list dashboards: {e}")

try:
    if dashboard_id:
        w.lakeview.update(
            dashboard_id=dashboard_id,
            display_name=dashboard_name,
            warehouse_id=WAREHOUSE_ID,
            serialized_dashboard=json.dumps(dashboard_def),
        )
        print(f"  Updated dashboard: {dashboard_id}")
    else:
        result = w.lakeview.create(
            display_name=dashboard_name,
            warehouse_id=WAREHOUSE_ID,
            serialized_dashboard=json.dumps(dashboard_def),
        )
        dashboard_id = result.dashboard_id
        print(f"  Created dashboard: {dashboard_id}")

    # Publish
    try:
        w.lakeview.publish(dashboard_id=dashboard_id, warehouse_id=WAREHOUSE_ID)
        print(f"  Published dashboard: {dashboard_id}")
    except Exception as e:
        print(f"  Warning: Could not publish: {e}")
except Exception as e:
    print(f"  Dashboard deployment failed: {e}")

print(f"  Dashboard ID: {dashboard_id or 'NOT CREATED'}")

# =============================================================================
# 3. KNOWLEDGE ASSISTANT (upload docs + create via UI - API may not exist)
# =============================================================================
print("\n=== Uploading Knowledge Base Documents ===")

# Create docs volume
try:
    w.api_client.do("POST", "/api/2.1/unity-catalog/volumes", body={
        "catalog_name": CATALOG,
        "schema_name": "bronze",
        "name": "docs",
        "volume_type": "MANAGED",
    })
    print(f"  Created volume: {CATALOG}.bronze.docs")
except Exception:
    print(f"  Volume {CATALOG}.bronze.docs already exists")

# Upload product guide
docs_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "docs")
guide_path = os.path.join(docs_dir, "product_guide.md")
if os.path.exists(guide_path):
    with open(guide_path, "rb") as f:
        try:
            w.files.upload(f"/Volumes/{CATALOG}/bronze/docs/product_guide.md", f, overwrite=True)
            print(f"  Uploaded product_guide.md")
        except Exception as e:
            print(f"  Upload failed: {e}")
else:
    print(f"  Warning: {guide_path} not found")

# =============================================================================
# SUMMARY
# =============================================================================
print("\n" + "=" * 60)
print("  RESOURCE DEPLOYMENT SUMMARY")
print("=" * 60)
print(f"  Genie Space: {genie_space_id or 'MANUAL SETUP REQUIRED'}")
print(f"  Dashboard:   {dashboard_id or 'MANUAL SETUP REQUIRED'}")
print(f"  KA Docs:     /Volumes/{CATALOG}/bronze/docs/")
print(f"  Agent Bricks: Create via UI (Agent Bricks API requires workspace UI)")
print("=" * 60)
