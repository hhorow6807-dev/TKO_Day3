"""Deploy AI/BI Lakeview Dashboard for the test harness."""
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


def build_dashboard_definition():
    """Build the Lakeview dashboard JSON definition."""
    datasets = [
        {
            "name": "revenue_by_month",
            "displayName": "Revenue by Month",
            "query": f"SELECT DATE_TRUNC('month', order_date) as month, SUM(daily_revenue) as revenue, SUM(daily_orders) as orders FROM {CATALOG}.gold.gold_order_metrics GROUP BY 1 ORDER BY 1",
        },
        {
            "name": "orders_by_status",
            "displayName": "Orders by Status",
            "query": f"SELECT status, COUNT(*) as count, SUM(total) as revenue FROM {CATALOG}.silver.silver_orders GROUP BY status ORDER BY count DESC",
        },
        {
            "name": "top_products",
            "displayName": "Top Products",
            "query": f"SELECT name, category, total_revenue, total_sold, avg_rating FROM {CATALOG}.gold.gold_product_performance ORDER BY total_revenue DESC LIMIT 20",
        },
        {
            "name": "customer_segments",
            "displayName": "Customer Segments",
            "query": f"SELECT segment, COUNT(*) as customers, SUM(total_orders) as total_orders, SUM(total_revenue) as total_revenue, AVG(avg_order_value) as avg_order_value FROM {CATALOG}.gold.gold_customer_summary GROUP BY segment",
        },
        {
            "name": "regional_performance",
            "displayName": "Regional Performance",
            "query": f"SELECT region, customer_count, total_orders, total_revenue, avg_order_value FROM {CATALOG}.gold.gold_regional_summary ORDER BY total_revenue DESC",
        },
        {
            "name": "kpi_summary",
            "displayName": "KPI Summary",
            "query": f"SELECT SUM(daily_revenue) as total_revenue, SUM(daily_orders) as total_orders, AVG(avg_order_value) as avg_order_value, SUM(cancelled_count) as total_cancelled FROM {CATALOG}.gold.gold_order_metrics",
        },
        {
            "name": "category_trends",
            "displayName": "Category Trends",
            "query": f"SELECT category, month, monthly_revenue, monthly_orders FROM {CATALOG}.gold.gold_category_trends ORDER BY category, month",
        },
    ]

    dashboard = {
        "pages": [
            {
                "name": "overview",
                "displayName": "Overview",
                "layout": [
                    {
                        "widget": {
                            "name": "total_revenue_kpi",
                            "queries": [{"name": "main_query", "query": {"datasetName": "kpi_summary", "fields": [{"name": "total_revenue", "expression": "`total_revenue`"}], "disaggregated": True}}],
                            "spec": {"version": 3, "widgetType": "counter", "encodings": {"value": {"fieldName": "total_revenue", "displayName": "Total Revenue"}}},
                        },
                        "position": {"x": 0, "y": 0, "width": 3, "height": 2},
                    },
                    {
                        "widget": {
                            "name": "total_orders_kpi",
                            "queries": [{"name": "main_query", "query": {"datasetName": "kpi_summary", "fields": [{"name": "total_orders", "expression": "`total_orders`"}], "disaggregated": True}}],
                            "spec": {"version": 3, "widgetType": "counter", "encodings": {"value": {"fieldName": "total_orders", "displayName": "Total Orders"}}},
                        },
                        "position": {"x": 3, "y": 0, "width": 3, "height": 2},
                    },
                    {
                        "widget": {
                            "name": "avg_order_kpi",
                            "queries": [{"name": "main_query", "query": {"datasetName": "kpi_summary", "fields": [{"name": "avg_order_value", "expression": "`avg_order_value`"}], "disaggregated": True}}],
                            "spec": {"version": 3, "widgetType": "counter", "encodings": {"value": {"fieldName": "avg_order_value", "displayName": "Avg Order Value"}}},
                        },
                        "position": {"x": 6, "y": 0, "width": 3, "height": 2},
                    },
                    {
                        "widget": {
                            "name": "revenue_trend",
                            "queries": [{"name": "main_query", "query": {"datasetName": "revenue_by_month", "fields": [{"name": "month", "expression": "`month`"}, {"name": "revenue", "expression": "`revenue`"}]}}],
                            "spec": {"version": 3, "widgetType": "bar", "encodings": {"x": {"fieldName": "month", "scale": {"type": "temporal"}, "displayName": "Month"}, "y": {"fieldName": "revenue", "scale": {"type": "quantitative"}, "displayName": "Revenue"}}},
                        },
                        "position": {"x": 0, "y": 2, "width": 6, "height": 4},
                    },
                    {
                        "widget": {
                            "name": "order_status",
                            "queries": [{"name": "main_query", "query": {"datasetName": "orders_by_status", "fields": [{"name": "status", "expression": "`status`"}, {"name": "count", "expression": "`count`"}]}}],
                            "spec": {"version": 3, "widgetType": "pie", "encodings": {"angle": {"fieldName": "count", "displayName": "Count"}, "color": {"fieldName": "status", "displayName": "Status"}}},
                        },
                        "position": {"x": 6, "y": 2, "width": 6, "height": 4},
                    },
                    {
                        "widget": {
                            "name": "top_products_table",
                            "queries": [{"name": "main_query", "query": {"datasetName": "top_products", "fields": [{"name": "name", "expression": "`name`"}, {"name": "category", "expression": "`category`"}, {"name": "total_revenue", "expression": "`total_revenue`"}, {"name": "total_sold", "expression": "`total_sold`"}, {"name": "avg_rating", "expression": "`avg_rating`"}]}}],
                            "spec": {"version": 3, "widgetType": "table", "encodings": {"columns": [{"fieldName": "name", "displayName": "Product"}, {"fieldName": "category", "displayName": "Category"}, {"fieldName": "total_revenue", "displayName": "Revenue"}, {"fieldName": "total_sold", "displayName": "Units Sold"}, {"fieldName": "avg_rating", "displayName": "Avg Rating"}]}},
                        },
                        "position": {"x": 0, "y": 6, "width": 12, "height": 4},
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
                            "queries": [{"name": "main_query", "query": {"datasetName": "customer_segments", "fields": [{"name": "segment", "expression": "`segment`"}, {"name": "total_revenue", "expression": "`total_revenue`"}]}}],
                            "spec": {"version": 3, "widgetType": "bar", "encodings": {"x": {"fieldName": "segment", "scale": {"type": "categorical"}, "displayName": "Segment"}, "y": {"fieldName": "total_revenue", "scale": {"type": "quantitative"}, "displayName": "Revenue"}}},
                        },
                        "position": {"x": 0, "y": 0, "width": 6, "height": 4},
                    },
                    {
                        "widget": {
                            "name": "regional_perf",
                            "queries": [{"name": "main_query", "query": {"datasetName": "regional_performance", "fields": [{"name": "region", "expression": "`region`"}, {"name": "total_revenue", "expression": "`total_revenue`"}]}}],
                            "spec": {"version": 3, "widgetType": "bar", "encodings": {"x": {"fieldName": "region", "scale": {"type": "categorical"}, "displayName": "Region"}, "y": {"fieldName": "total_revenue", "scale": {"type": "quantitative"}, "displayName": "Revenue"}}},
                        },
                        "position": {"x": 6, "y": 0, "width": 6, "height": 4},
                    },
                    {
                        "widget": {
                            "name": "category_trend",
                            "queries": [{"name": "main_query", "query": {"datasetName": "category_trends", "fields": [{"name": "month", "expression": "`month`"}, {"name": "monthly_revenue", "expression": "`monthly_revenue`"}, {"name": "category", "expression": "`category`"}]}}],
                            "spec": {"version": 3, "widgetType": "bar", "encodings": {"x": {"fieldName": "month", "scale": {"type": "temporal"}, "displayName": "Month"}, "y": {"fieldName": "monthly_revenue", "scale": {"type": "quantitative"}, "displayName": "Revenue"}, "color": {"fieldName": "category", "displayName": "Category"}}},
                        },
                        "position": {"x": 0, "y": 4, "width": 12, "height": 4},
                    },
                ],
            },
        ],
        "datasets": datasets,
    }
    return dashboard


def deploy():
    w = WorkspaceClient()

    dashboard_name = "[test-harness] E-Commerce Analytics"
    dashboard_def = build_dashboard_definition()

    # Check if exists
    existing = None
    try:
        for d in w.lakeview.list():
            if d.display_name == dashboard_name:
                existing = d
                break
    except Exception:
        pass

    if existing:
        print(f"Updating existing dashboard: {existing.dashboard_id}")
        w.lakeview.update(
            dashboard_id=existing.dashboard_id,
            display_name=dashboard_name,
            warehouse_id=WAREHOUSE_ID,
            serialized_dashboard=json.dumps(dashboard_def),
        )
        dashboard_id = existing.dashboard_id
    else:
        print("Creating new dashboard...")
        result = w.lakeview.create(
            display_name=dashboard_name,
            warehouse_id=WAREHOUSE_ID,
            serialized_dashboard=json.dumps(dashboard_def),
        )
        dashboard_id = result.dashboard_id

    # Publish
    try:
        w.lakeview.publish(dashboard_id=dashboard_id, warehouse_id=WAREHOUSE_ID)
        print(f"Dashboard published: {dashboard_id}")
    except Exception as e:
        print(f"Warning: Could not publish dashboard: {e}")

    print(f"Dashboard deployed: {dashboard_id}")

    state = _load_state()
    state["dashboard_id"] = dashboard_id
    state["dashboard_name"] = dashboard_name
    _save_state(state)

    return dashboard_id


if __name__ == "__main__":
    deploy()
