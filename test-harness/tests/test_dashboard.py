"""AI/BI Dashboard validation tests."""
import os
from databricks.sdk import WorkspaceClient

CATALOG = os.environ.get("TEST_HARNESS_CATALOG", "test_harness_catalog")
DASHBOARD_NAME = os.environ.get("TEST_HARNESS_DASHBOARD", "[test-harness] E-Commerce Analytics")


def _get_workspace_client():
    return WorkspaceClient()


def _find_dashboard(w):
    """Find the dashboard by name."""
    dashboards = w.lakeview.list()
    for d in dashboards:
        if d.display_name == DASHBOARD_NAME:
            return d
    return None


def test_dashboard_exists():
    """Verify the dashboard exists by listing dashboards."""
    w = _get_workspace_client()
    dashboard = _find_dashboard(w)
    if dashboard is None:
        return {"dashboard_name": DASHBOARD_NAME, "found": False, "passed": False}
    return {
        "dashboard_name": DASHBOARD_NAME,
        "dashboard_id": dashboard.dashboard_id,
        "found": True,
        "passed": True,
    }


def test_dashboard_definition():
    """Get dashboard definition and verify it has expected datasets and widgets."""
    w = _get_workspace_client()
    dashboard = _find_dashboard(w)
    if dashboard is None:
        return {"error": f"Dashboard '{DASHBOARD_NAME}' not found", "passed": False}

    # Get the full dashboard definition
    full_dashboard = w.lakeview.get(dashboard_id=dashboard.dashboard_id)

    if full_dashboard.serialized_dashboard is None:
        return {"error": "Dashboard has no serialized definition", "passed": False}

    import json
    try:
        definition = json.loads(full_dashboard.serialized_dashboard)
    except (json.JSONDecodeError, TypeError) as e:
        return {"error": f"Failed to parse dashboard definition: {e}", "passed": False}

    # Check for datasets
    datasets = definition.get("datasets", [])
    has_datasets = len(datasets) > 0

    # Check for pages/widgets
    pages = definition.get("pages", [])
    widget_count = 0
    for page in pages:
        widgets = page.get("layout", [])
        widget_count += len(widgets)
    has_widgets = widget_count > 0

    passed = has_datasets and has_widgets
    return {
        "dashboard_id": dashboard.dashboard_id,
        "dataset_count": len(datasets),
        "page_count": len(pages),
        "widget_count": widget_count,
        "has_datasets": has_datasets,
        "has_widgets": has_widgets,
        "passed": passed,
    }


def test_dashboard_published():
    """Check that the dashboard is published."""
    w = _get_workspace_client()
    dashboard = _find_dashboard(w)
    if dashboard is None:
        return {"error": f"Dashboard '{DASHBOARD_NAME}' not found", "passed": False}

    try:
        published = w.lakeview.get_published(dashboard_id=dashboard.dashboard_id)
        is_published = published is not None
    except Exception:
        is_published = False

    return {
        "dashboard_id": dashboard.dashboard_id,
        "is_published": is_published,
        "passed": is_published,
    }


def run_all():
    """Run all dashboard tests and return True if all pass."""
    print("=== AI/BI Dashboard Tests ===")
    all_passed = True
    tests = [
        ("dashboard_exists", test_dashboard_exists),
        ("dashboard_definition", test_dashboard_definition),
        ("dashboard_published", test_dashboard_published),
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
