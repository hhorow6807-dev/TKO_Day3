"""
Test Harness Validation Runner
Runs all feature tests and reports results.
"""
import sys
import os
import time
import importlib
import traceback

CATALOG = os.environ.get("TEST_HARNESS_CATALOG", "test_harness_catalog")

# Ensure test modules are importable.
# In Databricks spark_python_task, the cwd is the script's directory (tests/).
# We add both the script's directory and parent to sys.path to handle both
# `import test_delta` and `import tests.test_delta` patterns.
_cwd = os.getcwd()
_parent = os.path.dirname(_cwd)

for p in [_cwd, _parent]:
    if p not in sys.path:
        sys.path.insert(0, p)

# Modules that are optional (won't cause overall failure if they error/fail)
OPTIONAL_MODULES = {"test_app", "test_agent_bricks"}


def run_test_module(module_name):
    """Run a test module and return results."""
    start = time.time()
    try:
        # Try importing as top-level module first (when cwd is tests/)
        # then as tests.module_name (when cwd is project root)
        try:
            mod = importlib.import_module(module_name)
        except ImportError:
            mod = importlib.import_module(f"tests.{module_name}")
        result = mod.run_all()
        elapsed = time.time() - start
        return {
            "module": module_name,
            "status": "PASS" if result else "FAIL",
            "elapsed": f"{elapsed:.1f}s",
        }
    except Exception as e:
        elapsed = time.time() - start
        return {
            "module": module_name,
            "status": "ERROR",
            "elapsed": f"{elapsed:.1f}s",
            "error": str(e),
            "traceback": traceback.format_exc(),
        }


def main():
    print("=" * 60)
    print(f"  Test Harness Validation - Catalog: {CATALOG}")
    print(f"  Working dir: {_cwd}")
    print("=" * 60)

    test_modules = [
        "test_delta",
        "test_sdp",
        "test_genie",
        "test_dashboard",
        "test_lakebase",
        "test_app",
        "test_agent_bricks",
    ]

    results = []
    for module in test_modules:
        print(f"\nRunning {module}...")
        result = run_test_module(module)
        results.append(result)
        status_map = {"PASS": "ok", "FAIL": "FAIL", "ERROR": "ERROR"}
        status_icon = status_map[result["status"]]
        optional_tag = " (optional)" if module in OPTIONAL_MODULES else ""
        print(f"  [{status_icon}] {module}{optional_tag} ({result['elapsed']})")
        if result.get("error"):
            print(f"    Error: {result['error']}")

    # Summary
    print("\n" + "=" * 60)
    print("  SUMMARY")
    print("=" * 60)

    # Separate required vs optional results
    required_results = [r for r in results if r["module"] not in OPTIONAL_MODULES]
    optional_results = [r for r in results if r["module"] in OPTIONAL_MODULES]

    passed = sum(1 for r in results if r["status"] == "PASS")
    failed = sum(1 for r in results if r["status"] == "FAIL")
    errors = sum(1 for r in results if r["status"] == "ERROR")
    total = len(results)

    req_passed = sum(1 for r in required_results if r["status"] == "PASS")
    req_total = len(required_results)

    for r in results:
        icon = {"PASS": "ok", "FAIL": "FAIL", "ERROR": "ERR"}[r["status"]]
        opt = " (opt)" if r["module"] in OPTIONAL_MODULES else ""
        print(f"  [{icon}] {r['module']:25s} {r['elapsed']:>8s}{opt}")

    print(f"\n  Total:    {passed}/{total} passed")
    print(f"  Required: {req_passed}/{req_total} passed")
    print(f"  Failed:   {failed}")
    print(f"  Errors:   {errors}")
    print("=" * 60)

    # Only fail on required module failures
    req_failures = sum(1 for r in required_results if r["status"] in ("FAIL", "ERROR"))
    if req_failures > 0:
        print("\nTest harness validation FAILED (required tests).")
        # Use raise instead of sys.exit to avoid IPython SystemExit warning
        raise RuntimeError(f"Test harness validation FAILED: {req_failures} required test(s) did not pass.")
    else:
        print("\nTest harness validation PASSED (all required tests).")
        if any(r["status"] != "PASS" for r in optional_results):
            print("  Note: Some optional tests did not pass.")


# Always run - Databricks spark_python_task uses exec()
main()
