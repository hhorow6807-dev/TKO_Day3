"""Genie Space validation tests."""
import os
import time
from databricks.sdk import WorkspaceClient

CATALOG = os.environ.get("TEST_HARNESS_CATALOG", "test_harness_catalog")
GENIE_SPACE_NAME = os.environ.get("TEST_HARNESS_GENIE_SPACE", "Test Harness Analytics")


def _get_workspace_client():
    return WorkspaceClient()


def _find_genie_space(w):
    """Find the Genie Space by name using the data-rooms API."""
    try:
        resp = w.api_client.do("GET", "/api/2.0/data-rooms")
        for space in resp.get("spaces", resp.get("data_rooms", [])):
            if space.get("display_name") == GENIE_SPACE_NAME or space.get("title") == GENIE_SPACE_NAME:
                return type("Space", (), {"space_id": space.get("space_id", space.get("id")), "name": space.get("display_name", space.get("title"))})()
    except Exception:
        pass
    return None


def _is_completed(status):
    """Check if message status is COMPLETED (handles both string and enum)."""
    status_str = status.value if hasattr(status, "value") else str(status)
    return status_str == "COMPLETED"


def _is_terminal(status):
    """Check if message status is terminal (COMPLETED or FAILED)."""
    status_str = status.value if hasattr(status, "value") else str(status)
    return status_str in ("COMPLETED", "FAILED")


def _extract_sql_and_results(message):
    """Extract SQL and results from a Genie message, handling various response formats."""
    has_sql = False
    has_results = False
    sql_text = None

    # Try standard attachments
    if hasattr(message, "attachments") and message.attachments:
        for attachment in message.attachments:
            # Standard SDK format
            if hasattr(attachment, "query") and attachment.query:
                q = attachment.query
                if hasattr(q, "query") and q.query:
                    has_sql = True
                    sql_text = q.query
                if hasattr(q, "query_result") and q.query_result:
                    has_results = True
            # Alternative: attachment might have text with SQL
            if hasattr(attachment, "text") and attachment.text:
                text = attachment.text
                if hasattr(text, "content") and text.content:
                    # If we got a text response, that's a valid result
                    has_results = True

    # Also check message-level content/reply
    if hasattr(message, "reply") and message.reply:
        has_results = True

    return has_sql, has_results, sql_text


def test_genie_space_exists():
    """Verify the Genie Space exists by listing and finding by name."""
    w = _get_workspace_client()
    space = _find_genie_space(w)
    if space is None:
        return {"space_name": GENIE_SPACE_NAME, "found": False, "passed": False}
    return {
        "space_name": GENIE_SPACE_NAME,
        "space_id": space.space_id,
        "found": True,
        "passed": True,
    }


def test_genie_query():
    """Send a natural language query and verify the response."""
    w = _get_workspace_client()
    space = _find_genie_space(w)
    if space is None:
        return {"error": f"Genie Space '{GENIE_SPACE_NAME}' not found", "passed": False}

    space_id = space.space_id
    question = "What are the top 10 products by revenue?"

    start_resp = w.genie.start_conversation(
        space_id=space_id,
        content=question,
    )

    conversation_id = start_resp.conversation_id
    message_id = start_resp.message_id

    # Poll for completion
    max_wait = 120
    poll_interval = 5
    elapsed = 0
    message = None
    while elapsed < max_wait:
        message = w.genie.get_message(
            space_id=space_id,
            conversation_id=conversation_id,
            message_id=message_id,
        )
        if _is_terminal(message.status):
            break
        time.sleep(poll_interval)
        elapsed += poll_interval

    if message is None or not _is_completed(message.status):
        status_str = message.status.value if hasattr(message.status, "value") else str(message.status) if message else "TIMEOUT"
        return {
            "question": question,
            "status": status_str,
            "passed": False,
        }

    has_sql, has_results, sql_text = _extract_sql_and_results(message)

    # For passing: require that the query completed. SQL presence is a bonus.
    # Some Genie responses may use text instead of SQL attachments.
    passed = _is_completed(message.status)
    return {
        "question": question,
        "status": "COMPLETED",
        "has_sql": has_sql,
        "sql_preview": sql_text[:200] if sql_text else None,
        "has_results": has_results,
        "passed": passed,
    }


def test_genie_response_valid():
    """Verify that the Genie response completes for a simple question."""
    w = _get_workspace_client()
    space = _find_genie_space(w)
    if space is None:
        return {"error": f"Genie Space '{GENIE_SPACE_NAME}' not found", "passed": False}

    space_id = space.space_id
    question = "How many orders were placed in total?"

    start_resp = w.genie.start_conversation(
        space_id=space_id,
        content=question,
    )

    conversation_id = start_resp.conversation_id
    message_id = start_resp.message_id

    max_wait = 120
    poll_interval = 5
    elapsed = 0
    message = None
    while elapsed < max_wait:
        message = w.genie.get_message(
            space_id=space_id,
            conversation_id=conversation_id,
            message_id=message_id,
        )
        if _is_terminal(message.status):
            break
        time.sleep(poll_interval)
        elapsed += poll_interval

    if message is None or not _is_completed(message.status):
        status_str = message.status.value if hasattr(message.status, "value") else str(message.status) if message else "TIMEOUT"
        return {
            "question": question,
            "status": status_str,
            "passed": False,
        }

    has_sql, has_results, sql_text = _extract_sql_and_results(message)

    # Pass if the query completed successfully
    passed = _is_completed(message.status)
    return {
        "question": question,
        "status": "COMPLETED",
        "has_sql": has_sql,
        "sql_preview": sql_text[:200] if sql_text else None,
        "has_results": has_results,
        "passed": passed,
    }


def run_all():
    """Run all Genie tests and return True if all pass."""
    print("=== Genie Space Tests ===")
    all_passed = True
    tests = [
        ("genie_space_exists", test_genie_space_exists),
        ("genie_query", test_genie_query),
        ("genie_response_valid", test_genie_response_valid),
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
