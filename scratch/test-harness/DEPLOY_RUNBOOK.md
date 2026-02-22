# Test Harness Deployment Runbook

Step-by-step guide to deploy the full test harness on a new FE-VM Serverless workspace. Covers all features: Delta tables, SDP pipelines, Lakebase, Genie Space, AI/BI Dashboard, Databricks App, and Knowledge Assistant.

**Total time:** ~30-40 minutes (including provisioning wait times)

---

## Prerequisites

- Databricks CLI v0.281.0+ (`databricks --version`)
- Python 3.10+
- FE Vending Machine access (for workspace provisioning)
- Claude Code with `databricks-ai-dev-kit` plugin (for MCP tool calls)

---

## Phase 1: Provision Workspace

Deploy an FE-VM Serverless workspace. Serverless is required for Apps and Lakebase.

```bash
# Option A: Use Claude Code skill
/databricks-fe-vm-workspace-deployment deploy-serverless --name test-harness --region us-east-1 --lifetime 14

# Option B: Manual CLI
python3 ~/.claude/plugins/.../fe_vm_client.py deploy-serverless \
  --name test-harness --region us-east-1 --lifetime 14 --wait
```

### Authenticate

```bash
databricks auth login https://<WORKSPACE_URL> --profile=test-harness
```

### Set DEFAULT profile for MCP tools

The Databricks MCP tools use the `[DEFAULT]` profile in `~/.databrickscfg`. Update it to point to the new workspace:

```ini
# ~/.databrickscfg
[DEFAULT]
host      = https://<WORKSPACE_URL>
auth_type = databricks-cli

[test-harness]
host      = https://<WORKSPACE_URL>
auth_type = databricks-cli
```

### Find Warehouse ID

```bash
# Via MCP tool:
list_warehouses

# Via CLI:
databricks warehouses list --profile test-harness --output json | jq '.[].id'
```

Record the warehouse ID for later steps. If the workspace has a "Serverless Starter Warehouse", use that.

---

## Phase 2: Create Catalog (if needed)

FE-VM workspaces with Default Storage enabled require catalog creation through the UI or with a managed location. If the catalog already exists (some FE-VM deployments pre-create it), skip this step.

```sql
-- Via SQL Warehouse (if metastore has a root storage location):
CREATE CATALOG IF NOT EXISTS test_harness_catalog;
```

> **Note:** If you get "Metastore storage root URL does not exist", create the catalog through the Databricks UI (Catalog Explorer > Create Catalog) which uses Default Storage automatically.

---

## Phase 3: Deploy DAB Bundle

### Configure target variables

Edit `databricks.yml` target to match the new workspace:

```yaml
targets:
  dev:
    default: true
    mode: development
    workspace:
      profile: test-harness       # <-- your CLI profile
    variables:
      warehouse_id: "<WAREHOUSE_ID>"  # <-- from Phase 1
      silver_schema: dev_<username>_silver  # <-- dev mode adds prefix
```

> **Important (DABs dev mode):** `mode: development` forces `dev_<username>_` prefix on pipeline target schemas. The `silver_schema` variable must match this prefixed name so the gold pipeline can reference silver tables correctly.

### Deploy

```bash
cd test-harness
databricks bundle validate
databricks bundle deploy --var warehouse_id=<WAREHOUSE_ID>
```

This creates:
- Schemas: `bronze`, `silver`, `gold` (plus dev-prefixed variants)
- Jobs: data-gen, test-runner, deploy-resources
- SDP Pipelines: bronze-to-silver, silver-to-gold
- App: test-harness-app

---

## Phase 4: Generate Sample Data

```bash
databricks bundle run generate_data
```

Creates 6 tables in `test_harness_catalog.bronze`:

| Table | Rows | Key Columns |
|-------|------|-------------|
| `customers` | 10K | id, name, email, segment, region |
| `products` | 1K | id, name, category, price |
| `orders` | 100K | id, customer_id, product_id, total, status |
| `order_events` | 500K | id, order_id, event_type, timestamp |
| `product_reviews` | 20K | id, product_id, rating, review_text |
| `support_tickets` | 5K | id, customer_id, subject, status, priority |

### Verify

```sql
-- Via execute_sql MCP tool or SQL Warehouse:
SELECT count(*) FROM test_harness_catalog.bronze.customers;
SELECT count(*) FROM test_harness_catalog.bronze.orders;
```

---

## Phase 5: Run SDP Pipelines

```bash
# Bronze to Silver (clean, validate, deduplicate)
databricks bundle run bronze_to_silver

# Silver to Gold (aggregate into business views)
databricks bundle run silver_to_gold
```

### Verify

```sql
SELECT count(*) FROM test_harness_catalog.<silver_schema>.silver_customers;
SELECT count(*) FROM test_harness_catalog.<gold_schema>.gold_customer_summary;
SELECT count(*) FROM test_harness_catalog.<gold_schema>.gold_order_metrics;
```

> **Dev mode note:** Replace `<silver_schema>` with `dev_<username>_silver` and `<gold_schema>` with `dev_<username>_gold`.

---

## Phase 6: Create Lakebase Instance

Use the `create_or_update_lakebase_database` MCP tool:

```
Tool: create_or_update_lakebase_database
Parameters:
  name: "test-harness-db"
  type: "autoscale"
  pg_version: "17"
```

### Wait for provisioning (~2-5 min)

Poll with `get_lakebase_database`:

```
Tool: get_lakebase_database
Parameters:
  name: "test-harness-db"
  type: "autoscale"
```

Wait until status is `ACTIVE`.

### Generate credentials

```
Tool: generate_lakebase_credential
Parameters:
  endpoint: "projects/test-harness-db/branches/production/endpoints/primary"
```

This returns the `host`, `port`, `username`, and `password` for connecting.

### Seed and test

Connect via `psycopg` or `psql` and create tables, insert test data, verify CRUD operations. The test suite (`test_lakebase.py`) handles this automatically.

---

## Phase 7: Create Genie Space

Use the `create_or_update_genie` MCP tool:

```
Tool: create_or_update_genie
Parameters:
  display_name: "Test Harness Analytics"
  description: "Natural language analytics over e-commerce data"
  warehouse_id: "<WAREHOUSE_ID>"
  table_identifiers:
    - "test_harness_catalog.<gold_schema>.gold_customer_summary"
    - "test_harness_catalog.<gold_schema>.gold_order_metrics"
    - "test_harness_catalog.<gold_schema>.gold_product_performance"
    - "test_harness_catalog.<gold_schema>.gold_category_trends"
    - "test_harness_catalog.<gold_schema>.gold_regional_summary"
  sample_questions:
    - "What are the top 10 products by revenue?"
    - "Which customer segments have the highest order frequency?"
    - "What is the monthly revenue trend?"
    - "Which regions generate the most revenue?"
    - "What percentage of orders are cancelled?"
```

> **Note:** Replace `<gold_schema>` with the actual schema name (e.g., `dev_<username>_gold` in dev mode, or `gold` in prod).

### Verify

Use `ask_genie` MCP tool to send a test question:

```
Tool: ask_genie
Parameters:
  space_id: "<returned_space_id>"
  question: "What are the top 5 products by revenue?"
```

---

## Phase 8: Create AI/BI Dashboard

Use the `create_or_update_dashboard` MCP tool. The dashboard queries the gold schema tables.

```
Tool: create_or_update_dashboard
Parameters:
  display_name: "Test Harness E-Commerce Dashboard"
  warehouse_id: "<WAREHOUSE_ID>"
  serialized_dashboard: <dashboard JSON with datasets and widgets>
```

The dashboard should include:
- **KPI counters:** Total revenue, order count, average order value, customer count
- **Charts:** Revenue by month (bar), orders by status (pie), top 10 products (bar), customer segments (bar)
- **Filters:** Date range, customer segment

### Publish

```
Tool: publish_dashboard
Parameters:
  dashboard_id: "<returned_dashboard_id>"
  warehouse_id: "<WAREHOUSE_ID>"
```

### Verify

```
Tool: get_dashboard
Parameters:
  dashboard_id: "<returned_dashboard_id>"
```

---

## Phase 9: Grant Permissions for App Service Principal

The Databricks App runs under a service principal that needs access to UC objects. Find the SP ID from the app deployment output.

```sql
-- Via execute_sql_multi MCP tool:
GRANT USE_CATALOG ON CATALOG test_harness_catalog TO `<service_principal_id>`;
GRANT USE_SCHEMA ON SCHEMA test_harness_catalog.<gold_schema> TO `<service_principal_id>`;
GRANT USE_SCHEMA ON SCHEMA test_harness_catalog.<silver_schema> TO `<service_principal_id>`;
GRANT SELECT ON SCHEMA test_harness_catalog.<gold_schema> TO `<service_principal_id>`;
GRANT SELECT ON SCHEMA test_harness_catalog.<silver_schema> TO `<service_principal_id>`;
```

---

## Phase 10: Deploy and Test App

### Update app.yaml

Edit `app/app.yaml` environment variables to match the new workspace:

```yaml
env:
  - name: DATABRICKS_LAKEBASE_PROJECT
    value: "test-harness-db"
  - name: DATABRICKS_LAKEBASE_DATABASE
    value: "databricks_postgres"
  - name: DATABRICKS_WAREHOUSE_ID
    value: "<WAREHOUSE_ID>"
  - name: DATABRICKS_CATALOG
    value: "test_harness_catalog"
  - name: DATABRICKS_GOLD_SCHEMA
    value: "<gold_schema>"
  - name: DATABRICKS_SILVER_SCHEMA
    value: "<silver_schema>"
  - name: DATABRICKS_FM_ENDPOINT
    value: "databricks-claude-sonnet-4-5"
```

### Deploy

```bash
databricks bundle deploy  # redeploys with updated app.yaml
```

The app deploys automatically. Check status:

```
Tool: get_app
Parameters:
  name: "test-harness-app-dev"
```

### Verify

Open the app URL and check the `/health` endpoint returns 200.

---

## Phase 11: Create Knowledge Assistant

### Step 1: Create UC Volume for documents

```
Tool: manage_uc_objects
Parameters:
  object_type: "volume"
  action: "create"
  name: "docs"
  catalog_name: "test_harness_catalog"
  schema_name: "bronze"
```

> Skip if the volume already exists (check with `action: "list"`).

### Step 2: Upload product guide

```
Tool: upload_to_volume
Parameters:
  local_path: "./docs/product_guide.md"
  volume_path: "/Volumes/test_harness_catalog/bronze/docs/product_guide.md"
  overwrite: true
```

### Step 3: Create Knowledge Assistant

```
Tool: manage_ka
Parameters:
  action: "create_or_update"
  name: "test-harness-product-assistant"
  volume_path: "/Volumes/test_harness_catalog/bronze/docs"
  description: "E-commerce product knowledge assistant for the Test Harness demo. Answers questions about product categories, pricing, shipping, returns, and customer segments."
  instructions: "You are a helpful e-commerce product assistant. Answer questions about products, categories, pricing, shipping options, return policies, and customer segments based on the product guide documentation. Be concise and accurate. If you don't know the answer, say so."
  add_examples_from_volume: false
```

Returns a `tile_id` and endpoint name like `ka-<prefix>-endpoint`.

### Step 4: Wait for endpoint + indexing (~5-10 min)

There are two things to wait for:

1. **Serving endpoint** becomes `READY` (~2-3 min):
   ```
   Tool: get_serving_endpoint_status
   Parameters:
     name: "ka-<prefix>-endpoint"
   ```

2. **Knowledge source indexing** completes (~5-10 min):
   ```bash
   # Via REST API:
   curl -s "${HOST}/api/2.0/knowledge-assistants/<tile_id>" \
     -H "Authorization: Bearer ${TOKEN}" | jq '.knowledge_assistant.knowledge_sources[0].state'
   ```
   Wait until state changes from `KNOWLEDGE_SOURCE_STATE_UPDATING` to `KNOWLEDGE_SOURCE_STATE_UPDATED`.

> **Critical:** The endpoint may show `READY` before the knowledge source is indexed. Queries will return generic responses until indexing completes. Always verify the knowledge source state.

### Step 5: Test the KA

```bash
# KA endpoints use 'input' field (not 'messages'):
curl -s -X POST "${HOST}/serving-endpoints/ka-<prefix>-endpoint/invocations" \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "Content-Type: application/json" \
  -d '{"input": [{"role": "user", "content": "What products do you offer and what are the shipping options?"}]}'
```

Verify:
- `custom_outputs.sources_used` is `true`
- Response mentions product categories and shipping options from the guide

---

## Phase 12: Run Validation Tests

```bash
# Run the full test suite as a Databricks job:
databricks bundle run run_tests

# Or run locally:
DATABRICKS_CONFIG_PROFILE=test-harness python3 -c "
from tests.run_all import run_all
run_all()
"
```

### Expected results

| Test | Validates |
|------|-----------|
| `test_delta` | CDF enabled, time travel, row counts, schema validation |
| `test_sdp` | Pipeline completion, silver/gold table row counts > 0 |
| `test_lakebase` | Connection, CRUD operations, token refresh |
| `test_genie` | NL query returns SQL + results |
| `test_dashboard` | Dashboard exists, datasets render, publish status |
| `test_app` | Health endpoint returns HTTP 200 |
| `test_agent_bricks` | KA found via API, query returns relevant answer > 20 chars |

---

## Variable Reference

Values that change per workspace deployment:

| Variable | Where Used | How to Find |
|----------|-----------|-------------|
| `WORKSPACE_URL` | CLI profile, MCP DEFAULT | FE-VM deploy output |
| `WAREHOUSE_ID` | databricks.yml, app.yaml, Genie, Dashboard | `list_warehouses` MCP tool |
| `<username>` | Dev mode schema prefix | `get_current_user` MCP tool |
| `<gold_schema>` | Genie tables, app.yaml, grants | `dev_<username>_gold` in dev mode |
| `<silver_schema>` | databricks.yml, app.yaml, grants | `dev_<username>_silver` in dev mode |
| `<service_principal_id>` | UC grants | App deployment output |
| `<tile_id>` | KA status checks | `manage_ka` create output |
| `<genie_space_id>` | Genie test queries | `create_or_update_genie` output |
| `<dashboard_id>` | Dashboard publish/verify | `create_or_update_dashboard` output |

---

## Gotchas and Lessons Learned

### DABs Dev Mode
- `mode: development` adds `dev_<username>_` prefix to ALL pipeline target schemas
- This cannot be overridden at the pipeline level
- The `silver_schema` variable in databricks.yml must use the prefixed name so gold pipeline queries resolve correctly

### KA API Quirks
- KA endpoints use `input` field, not `messages` (unlike standard chat endpoints)
- Response format is `output[].content[].text`, not `choices[].message.content`
- The serving endpoint shows `READY` before document indexing completes; always check `knowledge_sources[0].state`
- No list API for KAs; look up by tile_id (found in serving endpoint's `tile_endpoint_metadata`)
- The SDK's `w.serving_endpoints.query()` doesn't work with KA endpoints; use `w.api_client.do("POST", ...)` or REST directly

### Lakebase Autoscale
- Credential endpoint path: `projects/<name>/branches/production/endpoints/primary`
- The database name is always `databricks_postgres` (not configurable)
- Autoscale instances scale to zero when idle; first connection after idle may take a few seconds

### Catalog Creation
- FE-VM workspaces with Default Storage require creating catalogs through the UI
- SQL `CREATE CATALOG` fails with "Metastore storage root URL does not exist" on these workspaces
- Use the Databricks UI Catalog Explorer instead

### MCP Tool Auth
- MCP tools use the `[DEFAULT]` profile in `~/.databrickscfg`
- Always verify MCP is connected to the right workspace: `get_current_user` MCP tool
- The Databricks SDK uses OAuth (`databricks-cli` auth_type), so `w.config.token` returns None; use `w.api_client.do()` for REST calls

---

## Teardown

To clean up all resources on a workspace:

```bash
# Remove DAB resources
databricks bundle destroy --auto-approve

# Delete KA (need tile_id)
manage_ka action=delete tile_id=<tile_id>

# Delete Genie Space
delete_genie space_id=<space_id>

# Delete Dashboard
trash_dashboard dashboard_id=<dashboard_id>

# Delete Lakebase
delete_lakebase_database name=test-harness-db type=autoscale

# Delete UC Volume
manage_uc_objects object_type=volume action=delete full_name=test_harness_catalog.bronze.docs

# Optionally delete the catalog
DROP CATALOG test_harness_catalog CASCADE;
```
