"""Deploy all MCP-managed resources (Genie, Dashboard, Agent Bricks)."""
import sys
import os

sys.path.insert(0, os.path.dirname(__file__))


def main():
    print("=" * 60)
    print("  Test Harness - Post-Data Resource Deployment")
    print("=" * 60)

    # 1. Genie Space (needed by Genie Agent)
    print("\n--- Step 1: Genie Space ---")
    from deploy_genie import deploy as deploy_genie
    genie_id = deploy_genie()

    # 2. Dashboard
    print("\n--- Step 2: AI/BI Dashboard ---")
    from deploy_dashboard import deploy as deploy_dashboard
    dashboard_id = deploy_dashboard()

    # 3. Agent Bricks (depends on Genie Space)
    print("\n--- Step 3: Agent Bricks ---")
    from deploy_agents import deploy as deploy_agents
    ka_id, genie_agent_id = deploy_agents()

    print("\n" + "=" * 60)
    print("  Deployment Complete!")
    print("=" * 60)
    print(f"  Genie Space:          {genie_id}")
    print(f"  Dashboard:            {dashboard_id}")
    print(f"  Knowledge Assistant:  {ka_id or 'Manual setup required'}")
    print(f"  Genie Agent:          {genie_agent_id or 'Manual setup required'}")


if __name__ == "__main__":
    main()
