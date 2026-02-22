"""
Test Harness FastAPI Backend
Integrates Lakebase Autoscaling (PostgreSQL), Foundation Model API, and SQL Warehouse.
All API calls use the app's service principal credentials via the Databricks SDK.
"""
import os
import logging
from datetime import datetime
from contextlib import asynccontextmanager
from typing import Optional

import psycopg
from psycopg.rows import dict_row
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

logger = logging.getLogger("test-harness")
logging.basicConfig(level=logging.INFO)

# --- Configuration ---
CATALOG = os.environ.get("DATABRICKS_CATALOG", "test_harness_catalog")
WAREHOUSE_ID = os.environ.get("DATABRICKS_WAREHOUSE_ID", "")
GOLD_SCHEMA = os.environ.get("DATABRICKS_GOLD_SCHEMA", "gold")
SILVER_SCHEMA = os.environ.get("DATABRICKS_SILVER_SCHEMA", "silver")
LAKEBASE_PROJECT = os.environ.get("DATABRICKS_LAKEBASE_PROJECT", "")
LAKEBASE_BRANCH = os.environ.get("DATABRICKS_LAKEBASE_BRANCH", "production")
LAKEBASE_ENDPOINT_NAME = os.environ.get("DATABRICKS_LAKEBASE_ENDPOINT", "primary")
LAKEBASE_DATABASE = os.environ.get("DATABRICKS_LAKEBASE_DATABASE", "databricks_postgres")
FM_ENDPOINT = os.environ.get("DATABRICKS_FM_ENDPOINT", "databricks-claude-sonnet-4-5")

_ENDPOINT_PATH = f"projects/{LAKEBASE_PROJECT}/branches/{LAKEBASE_BRANCH}/endpoints/{LAKEBASE_ENDPOINT_NAME}"

# --- State ---
_lakebase_host: Optional[str] = None
_workspace_client = None


def _get_workspace_client():
    """Get or create a cached WorkspaceClient."""
    global _workspace_client
    if _workspace_client is None:
        from databricks.sdk import WorkspaceClient
        _workspace_client = WorkspaceClient()
    return _workspace_client


# --- SQL Warehouse Helper (Statement Execution API) ---
def query_warehouse(sql: str) -> list[dict]:
    """Execute SQL via the Statement Execution API using the app's service principal."""
    if not WAREHOUSE_ID:
        raise HTTPException(status_code=503, detail="SQL Warehouse not configured")

    from databricks.sdk.service.sql import StatementState

    w = _get_workspace_client()
    response = w.statement_execution.execute_statement(
        warehouse_id=WAREHOUSE_ID,
        statement=sql,
        catalog=CATALOG,
        wait_timeout="30s",
    )

    if response.status.state != StatementState.SUCCEEDED:
        error_msg = str(response.status.error) if response.status.error else "Unknown SQL error"
        raise HTTPException(status_code=500, detail=f"SQL error: {error_msg}")

    if not response.result or not response.result.data_array:
        return []

    columns = [col.name for col in response.manifest.schema.columns]
    return [dict(zip(columns, row)) for row in response.result.data_array]


# --- Lakebase Helper ---
def _get_lakebase_connection() -> psycopg.Connection:
    """Create a psycopg connection to Lakebase Autoscaling via REST API."""
    global _lakebase_host

    if not LAKEBASE_PROJECT:
        raise HTTPException(status_code=503, detail="Lakebase not configured")

    w = _get_workspace_client()

    if not _lakebase_host:
        endpoint_resp = w.api_client.do(
            "GET",
            f"/api/2.0/postgres/projects/{LAKEBASE_PROJECT}/branches/{LAKEBASE_BRANCH}/endpoints/{LAKEBASE_ENDPOINT_NAME}",
        )
        _lakebase_host = endpoint_resp["status"]["hosts"]["host"]

    cred_resp = w.api_client.do(
        "POST",
        "/api/2.0/postgres/credentials",
        body={"endpoint": _ENDPOINT_PATH},
    )
    token = cred_resp["token"]
    user = w.current_user.me().user_name

    conn_str = (
        f"host={_lakebase_host} "
        f"dbname={LAKEBASE_DATABASE} "
        f"user={user} "
        f"password={token} "
        f"sslmode=require"
    )
    return psycopg.connect(conn_str)


# --- Lifecycle ---
@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Test Harness app starting up")

    # Initialize Lakebase bookmarks table
    try:
        conn = _get_lakebase_connection()
        with conn:
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS bookmarks (
                        id SERIAL PRIMARY KEY,
                        name TEXT NOT NULL,
                        query TEXT NOT NULL,
                        description TEXT DEFAULT '',
                        created_at TIMESTAMP DEFAULT NOW()
                    )
                """)
        conn.close()
        logger.info("Lakebase bookmarks table ready")
    except Exception as e:
        logger.warning(f"Lakebase not available: {e}")

    yield
    logger.info("Test Harness app shut down")


# --- App ---
app = FastAPI(title="Test Harness API", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# --- Pydantic Models ---
class ChatRequest(BaseModel):
    message: str
    context: Optional[str] = None


class ChatResponse(BaseModel):
    response: str


class BookmarkCreate(BaseModel):
    name: str
    query: str
    description: Optional[str] = ""


class BookmarkOut(BaseModel):
    id: int
    name: str
    query: str
    description: str
    created_at: Optional[str] = None


# =============================================================================
# Health & Info
# =============================================================================
@app.get("/health")
async def health():
    checks = {"warehouse": False, "lakebase": False}
    try:
        query_warehouse("SELECT 1")
        checks["warehouse"] = True
    except Exception:
        pass
    try:
        conn = _get_lakebase_connection()
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
        conn.close()
        checks["lakebase"] = True
    except Exception:
        pass

    status = "healthy" if any(checks.values()) else "degraded"
    return {"status": status, "timestamp": datetime.utcnow().isoformat(), "checks": checks}


@app.get("/api/info")
async def info():
    return {
        "catalog": CATALOG,
        "warehouse_id": WAREHOUSE_ID or None,
        "fm_endpoint": FM_ENDPOINT,
        "lakebase_configured": bool(LAKEBASE_PROJECT),
    }


# =============================================================================
# Product Catalog (SQL Warehouse)
# =============================================================================
@app.get("/api/products")
async def list_products(limit: int = 20):
    sql = f"""
        SELECT product_id, name, category, list_price, total_sold, total_revenue, avg_rating, review_count
        FROM {CATALOG}.{GOLD_SCHEMA}.gold_product_performance
        ORDER BY total_revenue DESC
        LIMIT {limit}
    """
    return query_warehouse(sql)


@app.get("/api/products/{product_id}")
async def get_product(product_id: int):
    sql = f"""
        SELECT p.*, r.avg_rating, r.review_count
        FROM {CATALOG}.{SILVER_SCHEMA}.silver_products p
        LEFT JOIN (
            SELECT product_id, AVG(rating) as avg_rating, COUNT(*) as review_count
            FROM {CATALOG}.{SILVER_SCHEMA}.silver_product_reviews
            GROUP BY product_id
        ) r ON p.product_id = r.product_id
        WHERE p.product_id = {product_id}
    """
    rows = query_warehouse(sql)
    if not rows:
        raise HTTPException(status_code=404, detail="Product not found")
    return rows[0]


@app.get("/api/products/search")
async def search_products(q: str = "", limit: int = 20):
    sql = f"""
        SELECT product_id, name, category, list_price, total_revenue, avg_rating
        FROM {CATALOG}.{GOLD_SCHEMA}.gold_product_performance
        WHERE LOWER(name) LIKE LOWER('%{q}%') OR LOWER(category) LIKE LOWER('%{q}%')
        ORDER BY total_revenue DESC
        LIMIT {limit}
    """
    return query_warehouse(sql)


# =============================================================================
# Order Analytics (SQL Warehouse)
# =============================================================================
@app.get("/api/analytics/orders")
async def order_analytics(date_from: Optional[str] = None, date_to: Optional[str] = None):
    where = ""
    conditions = []
    if date_from:
        conditions.append(f"order_date >= '{date_from}'")
    if date_to:
        conditions.append(f"order_date <= '{date_to}'")
    if conditions:
        where = "WHERE " + " AND ".join(conditions)

    sql = f"""
        SELECT order_date, daily_orders, daily_revenue, avg_order_value, cancelled_count
        FROM {CATALOG}.{GOLD_SCHEMA}.gold_order_metrics
        {where}
        ORDER BY order_date
    """
    return query_warehouse(sql)


@app.get("/api/analytics/categories")
async def category_analytics():
    sql = f"""
        SELECT category, month, monthly_orders, monthly_revenue, avg_order_value
        FROM {CATALOG}.{GOLD_SCHEMA}.gold_category_trends
        ORDER BY category, month
    """
    return query_warehouse(sql)


@app.get("/api/analytics/regions")
async def region_analytics():
    sql = f"""
        SELECT region, customer_count, total_orders, total_revenue, avg_order_value
        FROM {CATALOG}.{GOLD_SCHEMA}.gold_regional_summary
        ORDER BY total_revenue DESC
    """
    return query_warehouse(sql)


# =============================================================================
# Customer Insights (SQL Warehouse)
# =============================================================================
@app.get("/api/customers/top")
async def top_customers(limit: int = 20):
    sql = f"""
        SELECT customer_id, name, segment, region, total_orders, total_revenue, avg_order_value
        FROM {CATALOG}.{GOLD_SCHEMA}.gold_customer_summary
        ORDER BY total_revenue DESC
        LIMIT {limit}
    """
    return query_warehouse(sql)


@app.get("/api/customers/{customer_id}")
async def get_customer(customer_id: int):
    sql = f"""
        SELECT *
        FROM {CATALOG}.{GOLD_SCHEMA}.gold_customer_summary
        WHERE customer_id = {customer_id}
    """
    rows = query_warehouse(sql)
    if not rows:
        raise HTTPException(status_code=404, detail="Customer not found")
    return rows[0]


# =============================================================================
# AI Chat (Foundation Model API via SDK)
# =============================================================================
@app.post("/api/chat", response_model=ChatResponse)
async def chat(body: ChatRequest):
    w = _get_workspace_client()

    system_prompt = (
        "You are a helpful e-commerce analytics assistant. "
        "Answer questions about products, orders, customers, and trends. "
        "Be concise and data-driven."
    )
    if body.context:
        system_prompt += f"\n\nAdditional context: {body.context}"

    payload = {
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": body.message},
        ],
        "max_tokens": 1024,
    }

    try:
        data = w.api_client.do(
            "POST",
            f"/serving-endpoints/{FM_ENDPOINT}/invocations",
            body=payload,
        )
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"FM API error: {str(e)}")

    answer = data.get("choices", [{}])[0].get("message", {}).get("content", "No response")
    return ChatResponse(response=answer)


# =============================================================================
# App State - Bookmarks (Lakebase)
# =============================================================================
@app.get("/api/state/bookmarks", response_model=list[BookmarkOut])
async def list_bookmarks():
    try:
        conn = _get_lakebase_connection()
    except Exception:
        return []
    try:
        with conn.cursor(row_factory=dict_row) as cur:
            cur.execute("SELECT id, name, query, description, created_at FROM bookmarks ORDER BY created_at DESC")
            rows = cur.fetchall()
            return [
                BookmarkOut(
                    id=r["id"],
                    name=r["name"],
                    query=r["query"],
                    description=r["description"] or "",
                    created_at=r["created_at"].isoformat() if r["created_at"] else None,
                )
                for r in rows
            ]
    finally:
        conn.close()


@app.post("/api/state/bookmarks", response_model=BookmarkOut)
async def create_bookmark(body: BookmarkCreate):
    conn = _get_lakebase_connection()
    try:
        with conn:
            with conn.cursor(row_factory=dict_row) as cur:
                cur.execute(
                    "INSERT INTO bookmarks (name, query, description) VALUES (%s, %s, %s) RETURNING id, name, query, description, created_at",
                    (body.name, body.query, body.description or ""),
                )
                row = cur.fetchone()
        return BookmarkOut(
            id=row["id"],
            name=row["name"],
            query=row["query"],
            description=row["description"] or "",
            created_at=row["created_at"].isoformat() if row["created_at"] else None,
        )
    finally:
        conn.close()


@app.delete("/api/state/bookmarks/{bookmark_id}")
async def delete_bookmark(bookmark_id: int):
    conn = _get_lakebase_connection()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM bookmarks WHERE id = %s", (bookmark_id,))
                if cur.rowcount == 0:
                    raise HTTPException(status_code=404, detail="Bookmark not found")
        return {"deleted": True}
    finally:
        conn.close()


# --- Static files (frontend) ---
frontend_dir = os.path.join(os.path.dirname(__file__), "..", "frontend", "src")
if os.path.isdir(frontend_dir):
    app.mount("/", StaticFiles(directory=frontend_dir, html=True), name="frontend")
