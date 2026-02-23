"""Databricks App validation tests.

NOTE: HTTP endpoint tests (health, info, products, analytics) require a workspace-level
PAT (dapi*) or OAuth token. Serverless runtime tokens (dke*) are NOT accepted by the
app proxy. These tests pass when run locally with DATABRICKS_TOKEN set, or when
invoked from a context with a proper workspace token.
"""
import os
import requests
from databricks.sdk import WorkspaceClient

CATALOG = os.environ.get("TEST_HARNESS_CATALOG", "test_harness_catalog")
APP_NAME = os.environ.get("TEST_HARNESS_APP_NAME", "test-harness-app-dev")

_cached_client = None


def _get_workspace_client():
    global _cached_client
    if _cached_client is None:
        _cached_client = WorkspaceClient()
    return _cached_client


def _get_app_url():
    """Get the deployed app URL from the Databricks SDK."""
    w = _get_workspace_client()
    try:
        app = w.apps.get(name=APP_NAME)
        if app.url:
            return app.url.rstrip("/")
    except Exception:
        pass
    return None


_cached_headers = None


def _get_auth_headers():
    """Get auth headers for calling the app through the Databricks proxy."""
    global _cached_headers
    if _cached_headers is not None:
        return _cached_headers

    # Env var (set this for local testing or pass via job parameter)
    token = os.environ.get("DATABRICKS_TOKEN", "")
    if token:
        _cached_headers = {"Authorization": f"Bearer {token}"}
        return _cached_headers

    w = _get_workspace_client()

    # SDK config.token (PAT-based auth)
    try:
        if w.config.token:
            _cached_headers = {"Authorization": f"Bearer {w.config.token}"}
            return _cached_headers
    except Exception:
        pass

    # Generate PAT (may produce dke* token in serverless which app proxy rejects)
    try:
        pat = w.tokens.create(comment="test-harness-app-test", lifetime_seconds=300)
        if pat.token_value:
            _cached_headers = {"Authorization": f"Bearer {pat.token_value}"}
            return _cached_headers
    except Exception:
        pass

    _cached_headers = {}
    return _cached_headers


def test_app_exists():
    """Verify the app is deployed and has a URL."""
    url = _get_app_url()
    if url is None:
        return {"app_name": APP_NAME, "found": False, "passed": False}
    return {"app_name": APP_NAME, "url": url, "found": True, "passed": True}


def test_health_endpoint():
    """Hit /health endpoint and verify 200 response."""
    url = _get_app_url()
    if url is None:
        return {"error": f"App '{APP_NAME}' not found or has no URL", "passed": False}

    try:
        headers = _get_auth_headers()
        resp = requests.get(f"{url}/health", headers=headers, timeout=30)
        # Check if we got the sign-in page (auth not accepted)
        if resp.headers.get("content-type", "").startswith("text/html"):
            return {"error": "Auth token not accepted by app proxy (expected in serverless runtime)", "passed": False}
        is_200 = resp.status_code == 200
        data = resp.json() if is_200 else {}
        return {
            "status_code": resp.status_code,
            "health_status": data.get("status"),
            "passed": is_200,
        }
    except Exception as e:
        return {"error": str(e), "passed": False}


def test_info_endpoint():
    """Hit /api/info and verify catalog name."""
    url = _get_app_url()
    if url is None:
        return {"error": f"App '{APP_NAME}' not found", "passed": False}

    try:
        headers = _get_auth_headers()
        resp = requests.get(f"{url}/api/info", headers=headers, timeout=30)
        if resp.status_code != 200:
            return {"status_code": resp.status_code, "passed": False}

        data = resp.json()
        has_catalog = data.get("catalog") == CATALOG
        return {
            "status_code": resp.status_code,
            "catalog": data.get("catalog"),
            "expected_catalog": CATALOG,
            "passed": has_catalog,
        }
    except Exception as e:
        return {"error": str(e), "passed": False}


def test_products_endpoint():
    """Hit /api/products and verify it returns data."""
    url = _get_app_url()
    if url is None:
        return {"error": f"App '{APP_NAME}' not found", "passed": False}

    try:
        headers = _get_auth_headers()
        resp = requests.get(f"{url}/api/products?limit=5", headers=headers, timeout=30)
        if resp.status_code != 200:
            return {"status_code": resp.status_code, "passed": False}

        data = resp.json()
        has_data = isinstance(data, list) and len(data) > 0
        return {
            "status_code": resp.status_code,
            "product_count": len(data) if isinstance(data, list) else 0,
            "passed": has_data,
        }
    except Exception as e:
        return {"error": str(e), "passed": False}


def test_analytics_endpoint():
    """Hit /api/analytics/orders and verify it returns data."""
    url = _get_app_url()
    if url is None:
        return {"error": f"App '{APP_NAME}' not found", "passed": False}

    try:
        headers = _get_auth_headers()
        resp = requests.get(f"{url}/api/analytics/orders", headers=headers, timeout=30)
        if resp.status_code != 200:
            return {"status_code": resp.status_code, "passed": False}

        data = resp.json()
        has_data = isinstance(data, list) and len(data) > 0
        return {
            "status_code": resp.status_code,
            "record_count": len(data) if isinstance(data, list) else 0,
            "passed": has_data,
        }
    except Exception as e:
        return {"error": str(e), "passed": False}


def run_all():
    """Run all app tests and return True if all pass."""
    print("=== Databricks App Tests ===")
    all_passed = True
    tests = [
        ("app_exists", test_app_exists),
        ("health_endpoint", test_health_endpoint),
        ("info_endpoint", test_info_endpoint),
        ("products_endpoint", test_products_endpoint),
        ("analytics_endpoint", test_analytics_endpoint),
    ]
    for name, func in tests:
        try:
            result = func()
            section_passed = result.get("passed", False)
            status = "PASS" if section_passed else "FAIL"
            if not section_passed:
                all_passed = False
            print(f"  [{status}] {name}: {result}")
        except Exception as e:
            all_passed = False
            print(f"  [ERROR] {name}: {e}")
    return all_passed
