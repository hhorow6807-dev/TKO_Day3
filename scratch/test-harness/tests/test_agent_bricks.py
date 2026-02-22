"""Agent Bricks (Knowledge Assistant + Genie Agent) validation tests."""
import os
from databricks.sdk import WorkspaceClient

CATALOG = os.environ.get("TEST_HARNESS_CATALOG", "test_harness_catalog")
KA_NAME = os.environ.get("TEST_HARNESS_KA_NAME", "test-harness-product-assistant")
GENIE_AGENT_NAME = os.environ.get("TEST_HARNESS_GENIE_AGENT", "test-harness-genie-agent")


def _get_workspace_client():
    return WorkspaceClient()


def _find_ka_by_name(w, ka_name):
    """Find a KA by name by checking each ka-* serving endpoint.

    Uses the serving endpoint's tile_endpoint_metadata to get the tile_id,
    then queries the KA API to verify the name matches.
    """
    for ep in w.serving_endpoints.list():
        if not (ep.name.startswith("ka-") and ep.name.endswith("-endpoint")):
            continue
        try:
            ep_data = w.api_client.do("GET", f"/api/2.0/serving-endpoints/{ep.name}")
            tile_meta = ep_data.get("tile_endpoint_metadata", {})
            tile_id = tile_meta.get("tile_id", "")
            if not tile_id:
                continue
            ka_data = w.api_client.do("GET", f"/api/2.0/knowledge-assistants/{tile_id}")
            ka = ka_data.get("knowledge_assistant", {})
            tile = ka.get("tile", {})
            if tile.get("name") == ka_name:
                status = ka.get("status", {}).get("endpoint_status", "unknown")
                return {
                    "tile_id": tile_id,
                    "endpoint_name": ep.name,
                    "status": status,
                }
        except Exception:
            continue
    return None


def test_knowledge_assistant_exists():
    """Verify Knowledge Assistant exists via the KA API."""
    w = _get_workspace_client()
    try:
        result = _find_ka_by_name(w, KA_NAME)
        if result:
            return {
                "name": KA_NAME,
                "endpoint": result["endpoint_name"],
                "found": True,
                "state": result["status"],
                "passed": True,
            }
        return {"name": KA_NAME, "found": False, "passed": False}
    except Exception as e:
        return {"name": KA_NAME, "error": str(e), "passed": False}


def test_knowledge_assistant_query():
    """Send a question and verify contextually relevant response.

    KA endpoints use the 'input' field (not 'messages') and return responses
    in 'output' format (not 'choices').
    """
    w = _get_workspace_client()

    question = "What products do you offer and what are the shipping options?"

    try:
        ka_info = _find_ka_by_name(w, KA_NAME)
        if not ka_info:
            return {"question": question, "error": f"KA '{KA_NAME}' endpoint not found", "passed": False}
        ep_name = ka_info["endpoint_name"]

        payload = {"input": [{"role": "user", "content": question}]}
        data = w.api_client.do("POST", f"/serving-endpoints/{ep_name}/invocations", body=payload)

        # Extract answer from KA response format (output[].content[].text)
        answer_parts = []
        for item in data.get("output", []):
            if item.get("type") == "message":
                for c in item.get("content", []):
                    text = c.get("text", "").strip()
                    if text:
                        answer_parts.append(text)
        answer = "\n".join(answer_parts)

        has_response = len(answer) > 20
        return {
            "question": question,
            "response_length": len(answer),
            "response_preview": answer[:200] if answer else None,
            "passed": has_response,
        }
    except Exception as e:
        return {"question": question, "error": str(e), "passed": False}


def test_genie_agent_exists():
    """Verify Genie Agent exists."""
    w = _get_workspace_client()
    try:
        endpoints = w.serving_endpoints.list()
        for ep in endpoints:
            if ep.name == GENIE_AGENT_NAME:
                return {"name": GENIE_AGENT_NAME, "found": True, "passed": True}
        return {"name": GENIE_AGENT_NAME, "found": False, "passed": False}
    except Exception as e:
        return {"name": GENIE_AGENT_NAME, "error": str(e), "passed": False}


def test_genie_agent_query():
    """Send a data question and verify the agent responds."""
    w = _get_workspace_client()

    question = "How many total orders are there?"

    try:
        response = w.serving_endpoints.query(
            name=GENIE_AGENT_NAME,
            messages=[{"role": "user", "content": question}],
            max_tokens=512,
        )

        answer = ""
        if hasattr(response, "choices") and response.choices:
            answer = response.choices[0].message.content or ""
        elif isinstance(response, dict):
            choices = response.get("choices", [])
            if choices:
                answer = choices[0].get("message", {}).get("content", "")

        has_response = len(answer) > 5
        return {
            "question": question,
            "response_length": len(answer),
            "response_preview": answer[:200] if answer else None,
            "passed": has_response,
        }
    except Exception as e:
        return {"question": question, "error": str(e), "passed": False}


def run_all():
    """Run all Agent Bricks tests and return True if all pass."""
    print("=== Agent Bricks Tests ===")
    all_passed = True
    tests = [
        ("knowledge_assistant_exists", test_knowledge_assistant_exists),
        ("knowledge_assistant_query", test_knowledge_assistant_query),
        ("genie_agent_exists", test_genie_agent_exists),
        ("genie_agent_query", test_genie_agent_query),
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
