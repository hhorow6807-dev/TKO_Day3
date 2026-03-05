"""Lakebase Autoscaling connectivity and operations validation tests."""
import os
import psycopg
from databricks.sdk import WorkspaceClient

PROJECT_NAME = os.environ.get("TEST_HARNESS_LAKEBASE_PROJECT", "test-harness-db")
BRANCH = os.environ.get("TEST_HARNESS_LAKEBASE_BRANCH", "production")
ENDPOINT = os.environ.get("TEST_HARNESS_LAKEBASE_ENDPOINT", "primary")
DATABASE = os.environ.get("TEST_HARNESS_LAKEBASE_DATABASE", "databricks_postgres")
TEST_TABLE = "test_harness_validation"

_ENDPOINT_PATH = f"projects/{PROJECT_NAME}/branches/{BRANCH}/endpoints/{ENDPOINT}"


def _get_workspace_client():
    return WorkspaceClient()


def _get_connection(w=None):
    """Establish a psycopg connection via REST API (works with any SDK version)."""
    if w is None:
        w = _get_workspace_client()

    # Get endpoint host via REST API
    endpoint_resp = w.api_client.do(
        "GET",
        f"/api/2.0/postgres/projects/{PROJECT_NAME}/branches/{BRANCH}/endpoints/{ENDPOINT}",
    )
    host = endpoint_resp["status"]["hosts"]["host"]

    # Generate credential via REST API
    cred_resp = w.api_client.do(
        "POST",
        "/api/2.0/postgres/credentials",
        body={"endpoint": _ENDPOINT_PATH},
    )
    token = cred_resp["token"]
    user = w.current_user.me().user_name

    conn_str = (
        f"host={host} "
        f"dbname={DATABASE} "
        f"user={user} "
        f"password={token} "
        f"sslmode=require"
    )
    return psycopg.connect(conn_str)


def test_project_exists():
    """Verify the Lakebase project and endpoint exist and are active."""
    w = _get_workspace_client()
    try:
        project_resp = w.api_client.do(
            "GET", f"/api/2.0/postgres/projects/{PROJECT_NAME}"
        )
        endpoint_resp = w.api_client.do(
            "GET",
            f"/api/2.0/postgres/projects/{PROJECT_NAME}/branches/{BRANCH}/endpoints/{ENDPOINT}",
        )
        state = endpoint_resp["status"]["current_state"]
        pg_version = project_resp.get("status", {}).get("pg_version")
        return {
            "project": PROJECT_NAME,
            "pg_version": pg_version,
            "endpoint_state": state,
            "passed": state == "ACTIVE",
        }
    except Exception as e:
        return {"error": str(e), "passed": False}


def test_connect():
    """Verify we can connect and run a query."""
    try:
        conn = _get_connection()
        with conn:
            with conn.cursor() as cur:
                cur.execute("SELECT version()")
                version = cur.fetchone()[0]
        conn.close()
        passed = version is not None and "PostgreSQL" in version
        return {"connected": True, "version": version[:80], "passed": passed}
    except Exception as e:
        return {"connected": False, "error": str(e), "passed": False}


def test_seeded_data():
    """Verify the seeded tables have expected data."""
    try:
        conn = _get_connection()
        results = {}
        with conn:
            with conn.cursor() as cur:
                for table, min_rows in [("customers", 5), ("orders", 5), ("app_state", 2)]:
                    cur.execute(f"SELECT COUNT(*) FROM {table}")
                    count = cur.fetchone()[0]
                    results[table] = {"count": count, "passed": count >= min_rows}
        conn.close()
        return results
    except Exception as e:
        return {"error": str(e), "passed": False}


def test_crud_operations():
    """Create a test table, insert, read, update, delete rows."""
    results = {}
    try:
        conn = _get_connection()
        with conn:
            with conn.cursor() as cur:
                # Create table
                cur.execute(f"""
                    CREATE TABLE IF NOT EXISTS {TEST_TABLE} (
                        id SERIAL PRIMARY KEY,
                        name TEXT NOT NULL,
                        value INTEGER NOT NULL,
                        created_at TIMESTAMP DEFAULT NOW()
                    )
                """)
                conn.commit()
                results["create_table"] = {"passed": True}

                # Insert rows
                cur.execute(f"""
                    INSERT INTO {TEST_TABLE} (name, value) VALUES
                    ('test_row_1', 100),
                    ('test_row_2', 200),
                    ('test_row_3', 300)
                """)
                conn.commit()
                results["insert_rows"] = {"passed": True}

                # Read rows
                cur.execute(f"SELECT * FROM {TEST_TABLE} ORDER BY id")
                rows = cur.fetchall()
                results["read_rows"] = {"count": len(rows), "passed": len(rows) >= 3}

                # Update a row
                cur.execute(f"UPDATE {TEST_TABLE} SET value = 999 WHERE name = 'test_row_1'")
                conn.commit()
                cur.execute(f"SELECT value FROM {TEST_TABLE} WHERE name = 'test_row_1'")
                updated = cur.fetchone()
                results["update_row"] = {
                    "new_value": updated[0] if updated else None,
                    "passed": updated is not None and updated[0] == 999,
                }

                # Delete a row
                cur.execute(f"DELETE FROM {TEST_TABLE} WHERE name = 'test_row_3'")
                conn.commit()
                cur.execute(f"SELECT name FROM {TEST_TABLE}")
                remaining = [r[0] for r in cur.fetchall()]
                results["delete_row"] = {
                    "remaining_count": len(remaining),
                    "passed": "test_row_3" not in remaining,
                }

                # Clean up
                cur.execute(f"DROP TABLE IF EXISTS {TEST_TABLE}")
                conn.commit()
        conn.close()
    except Exception as e:
        results["error"] = {"error": str(e), "passed": False}
    return results


def test_token_refresh():
    """Verify that we can obtain a fresh credential and reconnect."""
    try:
        # First connection
        conn1 = _get_connection()
        with conn1:
            with conn1.cursor() as cur:
                cur.execute("SELECT 1")
                val1 = cur.fetchone()[0]
        conn1.close()

        # Second connection (forces new credential generation)
        conn2 = _get_connection()
        with conn2:
            with conn2.cursor() as cur:
                cur.execute("SELECT 1")
                val2 = cur.fetchone()[0]
        conn2.close()

        passed = val1 == 1 and val2 == 1
        return {"first_connection": val1 == 1, "second_connection": val2 == 1, "passed": passed}
    except Exception as e:
        return {"error": str(e), "passed": False}


def run_all():
    """Run all Lakebase tests and return True if all pass."""
    print("=== Lakebase Autoscaling Tests ===")
    all_passed = True
    tests = [
        ("project_exists", test_project_exists),
        ("connect", test_connect),
        ("seeded_data", test_seeded_data),
        ("crud_operations", test_crud_operations),
        ("token_refresh", test_token_refresh),
    ]
    for name, func in tests:
        try:
            result = func()
            if isinstance(result, dict):
                section_passed = all(
                    v.get("passed", False) for v in result.values() if isinstance(v, dict)
                ) if any(isinstance(v, dict) for v in result.values()) else result.get("passed", False)
            else:
                section_passed = bool(result)
            status = "PASS" if section_passed else "FAIL"
            if not section_passed:
                all_passed = False
            print(f"  [{status}] {name}: {result}")
        except Exception as e:
            all_passed = False
            print(f"  [ERROR] {name}: {e}")
    return all_passed
