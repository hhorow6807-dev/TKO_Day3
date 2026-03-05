# Test Harness: Prompts Used

The complete sequence of user prompts that built this project across multiple Claude Code sessions. The entire test harness — 24 files, 7 Databricks features deployed and tested — was driven by one plan and a handful of imperative prompts.

---

## Prompt 1: The Plan

> Implement the following plan:
>
> # Comprehensive Databricks Test Harness: Plan
>
> ## Context
>
> You want a repeatable methodology for spinning up an FE Vending Machine workspace pre-loaded with sample data and configured to test a wide range of Databricks features: Lakebase autoscaling, Delta tables, Genie Spaces, AI/BI Dashboards, Databricks Apps, Spark Declarative Pipelines (SDP), and Agent Bricks. The goal is a "push-button" test harness you can reuse across demos, feature validation, and customer prep.

This prompt included the full architecture overview, all 8 phases, table schemas, DAB YAML structure, deployment sequence, and key decisions. It scaffolded 24 files: `databricks.yml`, `generate_data.py`, SDP pipeline SQL, FastAPI backend, React frontend, deployment scripts, test suite, and README.

**Result:** Full project scaffold created in parallel via background agents.

---

## Prompt 2: Planning

> What are the steps to implement this

**Result:** Generated the step-by-step deployment sequence.

---

## Prompt 3: Approval

> yes

**Result:** Started execution — bundle validation, deployment, data generation.

---

## Prompt 4: Workspace Handoff

> I provisioned the workspace - 7474649093817099

Claude had attempted to provision via CLI but hit API issues. After the user provisioned manually, this prompt triggered: CLI authentication, warehouse discovery, `databricks.yml` configuration, bundle deploy, data generation, SDP pipeline runs, Genie Space creation, and Dashboard creation.

**Result:** Bronze/silver/gold tables populated, SDP pipelines running, Genie Space and Dashboard created. Multiple auto-fix iterations for date format bugs, missing ID columns, dev-mode schema prefixes, and Genie API endpoint discovery.

---

## Prompt 5: Lakebase

> provision, seed and test an autoscaling lakebase instance

**Result:** Created Lakebase autoscale instance (Postgres 17), generated credentials, seeded with test data (customers, orders, app_state), rewrote `test_lakebase.py` to use REST API (serverless runtime SDK too old for `w.postgres`). All 5 Lakebase tests passing.

---

## Prompt 6: App

> provision, seed, test and deploy app

**Result:** Fixed `main.py` (asyncpg to psycopg, Lakebase autoscale API, parameterized schemas), updated `app.yaml` env vars, granted SP permissions on UC objects, deployed and started app. Multiple iterations fixing auth (serverless runtime tokens vs workspace PATs) and frontend bugs.

---

## Prompt 7: App Debugging

> How can I test and see the app with a workspace PAT from outside the runtime

**Result:** Provided curl commands with `databricks auth token` and browser SSO URL.

---

## Prompt 8: App Debugging (screenshot)

> This is what's being returned when I navigate to the URL.

User sent a screenshot of a blank page. Claude identified two frontend bugs: ES module imports with CDN-loaded React (UMD globals), and string-to-number conversion issues on API values. Fixed `App.jsx`.

**Result:** App rendering correctly with KPIs, product table, and regional data.

---

## Prompt 9: Clarification

> what tables is this pointing to

**Result:** Listed all tables: 6 gold schema tables, 2 silver schema tables, 1 Lakebase table, and the FM API endpoint.

---

## Prompt 10: Knowledge Assistant

> provision, seed, test and deploy an agent bricks knowledge assistant

**Result:** Created UC volume, uploaded `product_guide.md`, created KA via `manage_ka` MCP tool, waited for endpoint + knowledge source indexing, tested query, rewrote `test_agent_bricks.py` to use KA API format (`input` not `messages`, `output` not `choices`). Both KA tests passing.

---

## Prompt 11: Documentation

> save the plan to a markdown file so that I can repeat the process against a new workspace. We created and seeded tables, loaded them with test data, tested SDP, created, seeded and tested autoscaling lakebase instance, created and tested a genie space, created and tested a dashboard, created and tested an app and created and tested a knowledge assistant agent. Want to document the steps for a repeatable process.

**Result:** `DEPLOY_RUNBOOK.md` — 12-phase runbook with exact MCP tool calls, variable reference, gotchas, and teardown steps.

---

## Prompt 12: Ship It

> commit this

> push it

**Result:** Committed 27 files (4,458 lines) and pushed to GitHub.

---

## Summary

| Prompts | What was built |
|---------|---------------|
| 1 plan + 1 approval | 24 files scaffolded, `databricks.yml`, all code |
| 1 workspace handoff | Data gen, SDP pipelines, Genie Space, Dashboard |
| 1 prompt | Lakebase autoscale instance, seeded and tested |
| 1 prompt + 2 debug | Full-stack app deployed and working |
| 1 prompt | Knowledge Assistant with RAG, tested |
| 1 prompt | Deploy runbook documented |
| 2 prompts | Committed and pushed |

**Total: ~12 prompts to build and deploy a 7-feature Databricks test harness.**
