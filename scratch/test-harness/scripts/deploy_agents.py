"""Deploy Agent Bricks (Knowledge Assistant + Genie Agent) for the test harness."""
import os
import json
from databricks.sdk import WorkspaceClient

CATALOG = os.environ.get("TEST_HARNESS_CATALOG", "test_harness_catalog")
STATE_FILE = os.path.join(os.path.dirname(__file__), ".deploy_state.json")


def _load_state():
    if os.path.exists(STATE_FILE):
        with open(STATE_FILE) as f:
            return json.load(f)
    return {}


def _save_state(state):
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2)


def deploy_knowledge_assistant(w):
    """Create a Knowledge Assistant backed by product guide docs in a UC volume."""
    print("Deploying Knowledge Assistant...")

    volume_path = f"/Volumes/{CATALOG}/bronze/docs"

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
    docs_dir = os.path.join(os.path.dirname(__file__), "..", "docs")
    guide_path = os.path.join(docs_dir, "product_guide.md")
    if os.path.exists(guide_path):
        with open(guide_path, "rb") as f:
            try:
                w.files.upload(f"{volume_path}/product_guide.md", f, overwrite=True)
                print(f"  Uploaded product_guide.md to {volume_path}")
            except Exception as e:
                print(f"  Warning: Could not upload product guide: {e}")
    else:
        print(f"  Warning: {guide_path} not found")

    # Create Knowledge Assistant via API
    ka_name = "test-harness-product-assistant"
    ka_config = {
        "name": ka_name,
        "description": "Knowledge Assistant for e-commerce product guide and policies",
        "llm_endpoint": "databricks-claude-sonnet-4-5",
        "instruction": (
            "You are a helpful product guide assistant for an e-commerce platform. "
            "Answer questions about products, categories, shipping, returns, and customer segments "
            "based on the provided documents."
        ),
    }

    try:
        result = w.api_client.do("POST", "/api/2.0/knowledge-assistants", body=ka_config)
        ka_id = result.get("name", ka_name)
        print(f"  Knowledge Assistant created: {ka_id}")
        return ka_id
    except Exception as e:
        print(f"  Warning: Could not create Knowledge Assistant via API: {e}")
        print(f"  You may need to create it manually via the Databricks UI")
        return ka_name


def deploy_genie_agent(w):
    """Create a Genie-backed agent pointing at the deployed Genie Space."""
    print("Deploying Genie Agent...")

    state = _load_state()
    genie_space_id = state.get("genie_space_id")
    if not genie_space_id:
        print("  Warning: No Genie Space ID found. Run deploy_genie.py first.")
        return None

    agent_name = "test-harness-genie-agent"
    agent_config = {
        "name": agent_name,
        "description": "Genie-backed agent for natural language data queries",
        "genie_space_id": genie_space_id,
        "llm_endpoint": "databricks-claude-sonnet-4-5",
        "instruction": (
            "You are a data analytics assistant. Help users explore e-commerce data "
            "including orders, products, customers, and regional performance."
        ),
    }

    try:
        result = w.api_client.do("POST", "/api/2.0/genie-agents", body=agent_config)
        agent_id = result.get("name", agent_name)
        print(f"  Genie Agent created: {agent_id}")

        state["genie_agent_id"] = agent_id
        _save_state(state)
        return agent_id
    except Exception as e:
        print(f"  Warning: Could not create Genie Agent via API: {e}")
        print(f"  You may need to create it manually via the Databricks UI")
        return None


def deploy():
    w = WorkspaceClient()

    print("=== Deploying Agent Bricks ===")
    ka_id = deploy_knowledge_assistant(w)
    genie_agent_id = deploy_genie_agent(w)

    print(f"\n=== Agent Bricks Deployment Complete ===")
    print(f"  Knowledge Assistant: {ka_id or 'MANUAL SETUP REQUIRED'}")
    print(f"  Genie Agent: {genie_agent_id or 'MANUAL SETUP REQUIRED'}")

    return ka_id, genie_agent_id


if __name__ == "__main__":
    deploy()
