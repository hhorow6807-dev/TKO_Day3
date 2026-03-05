# Databricks Test Harness

A push-button test environment that deploys sample e-commerce data and validates a wide range of Databricks features: Delta tables, Spark Declarative Pipelines (SDP), Lakebase, Genie Spaces, AI/BI Dashboards, Databricks Apps, and Agent Bricks.

## Architecture

```
FE-VM Serverless Workspace
├── Unity Catalog (test_harness_catalog)
│   ├── bronze schema  ← raw sample data (dbldatagen)
│   ├── silver schema  ← SDP pipeline outputs (cleaned)
│   └── gold schema    ← aggregated views for dashboards/Genie
│
├── Lakebase Instance (CU_1)
│   └── app_state DB   ← App backend state (bookmarks)
│
├── SQL Warehouse (serverless)
│   ├── Genie Space    ← NL queries over gold tables
│   └── AI/BI Dashboard ← KPI counters, charts, filters
│
├── Spark Declarative Pipelines
│   ├── bronze → silver (clean + validate)
│   └── silver → gold   (aggregate)
│
├── Databricks App (React + FastAPI)
│   └── integrates: Lakebase, FM API, SQL Warehouse
│
├── Agent Bricks
│   ├── Knowledge Assistant ← product guide docs
│   └── Genie Agent ← gold schema tables
│
└── Test Runner Job
    └── validates each feature end-to-end
```

## Prerequisites

- Databricks CLI (`databricks` v0.281.0+)
- FE Vending Machine access (for workspace provisioning)
- Python 3.10+

## Quick Start

### 1. Provision Workspace

```bash
# Deploy an FE-VM Serverless workspace (us-east-1 for best FM API latency)
python3 ~/.claude/plugins/.../fe_vm_client.py deploy-serverless \
  --name test-harness \
  --region us-east-1 \
  --lifetime 14 \
  --wait

# Authenticate
databricks auth login https://<workspace-url> --profile=test-harness
export DATABRICKS_CONFIG_PROFILE=test-harness
```

### 2. Configure Variables

```bash
# Set your warehouse ID (find it in the workspace SQL Warehouses page)
export TEST_HARNESS_WAREHOUSE_ID="<your-warehouse-id>"
export TEST_HARNESS_CATALOG="test_harness_catalog"
```

### 3. Deploy Bundle

```bash
cd test-harness

# Validate the bundle
databricks bundle validate

# Deploy all resources
databricks bundle deploy --var warehouse_id=$TEST_HARNESS_WAREHOUSE_ID
```

### 4. Generate Sample Data

```bash
databricks bundle run generate_data
```

This creates 6 tables in `test_harness_catalog.bronze`:
| Table | Rows | Description |
|-------|------|-------------|
| `customers` | 10K | Customer profiles with segments and regions |
| `products` | 1K | Product catalog with categories and prices |
| `orders` | 100K | Order transactions over last 6 months |
| `order_events` | 500K | Order lifecycle events (CDF enabled) |
| `product_reviews` | 20K | Product ratings and review text |
| `support_tickets` | 5K | Customer support tickets |

### 5. Run SDP Pipelines

```bash
# Bronze → Silver (clean + validate)
databricks bundle run bronze_to_silver

# Silver → Gold (aggregate)
databricks bundle run silver_to_gold
```

### 6. Deploy Post-Data Resources

```bash
# Deploy Genie Space, Dashboard, and Agent Bricks
databricks bundle run deploy_resources
```

Or deploy individually:
```bash
python scripts/deploy_genie.py
python scripts/deploy_dashboard.py
python scripts/deploy_agents.py
```

### 7. Start the App

```bash
databricks bundle run test_app
```

### 8. Run Validation Tests

```bash
databricks bundle run run_tests
```

## Project Structure

```
test-harness/
├── databricks.yml              # Bundle definition (all resources)
├── generate_data.py            # Data generation (dbldatagen, serverless)
├── pipeline/
│   ├── bronze_to_silver.sql    # SDP: clean + dedupe
│   └── silver_to_gold.sql      # SDP: aggregations
├── app/
│   ├── app.yaml                # Databricks App config
│   ├── requirements.txt        # Python dependencies
│   ├── backend/
│   │   └── main.py             # FastAPI backend
│   └── frontend/
│       └── src/                # React frontend
├── docs/
│   └── product_guide.md        # For Knowledge Assistant
├── scripts/
│   ├── deploy_genie.py         # Genie Space deployment
│   ├── deploy_dashboard.py     # AI/BI Dashboard deployment
│   ├── deploy_agents.py        # Agent Bricks deployment
│   └── deploy_all.py           # Deploy all resources
├── tests/
│   ├── run_all.py              # Test orchestrator
│   ├── test_delta.py           # Delta table validations
│   ├── test_lakebase.py        # Lakebase connectivity
│   ├── test_genie.py           # Genie Space NL queries
│   ├── test_dashboard.py       # Dashboard validation
│   ├── test_sdp.py             # Pipeline validation
│   ├── test_app.py             # App health checks
│   └── test_agent_bricks.py    # Agent response checks
└── README.md
```

## Variables Reference

| Variable | Environment Variable | Description |
|----------|---------------------|-------------|
| `catalog` | `TEST_HARNESS_CATALOG` | Unity Catalog name (default: `test_harness_catalog`) |
| `warehouse_id` | `TEST_HARNESS_WAREHOUSE_ID` | SQL Warehouse ID |
| `lakebase_host` | `DATABRICKS_LAKEBASE_HOST` | Lakebase database host |
| `lakebase_db_name` | `DATABRICKS_LAKEBASE_DATABASE` | Lakebase database name |

## Features Tested

| Feature | Resource | Test |
|---------|----------|------|
| Delta Tables | bronze schema tables | `test_delta.py` - CDF, time travel, schema validation |
| SDP Pipelines | bronze→silver→gold | `test_sdp.py` - Pipeline run, output validation |
| Lakebase | Provisioned CU_1 | `test_lakebase.py` - CRUD, token refresh |
| Genie Spaces | Gold schema tables | `test_genie.py` - NL query, SQL generation |
| AI/BI Dashboard | Lakeview dashboard | `test_dashboard.py` - Render, datasets, publish |
| Databricks App | React + FastAPI | `test_app.py` - Health, API endpoints |
| Agent Bricks | KA + Genie Agent | `test_agent_bricks.py` - Doc Q&A, data queries |

## Deployment Sequence

```
1. Provision FE-VM Serverless workspace         (~5-10 min)
2. databricks bundle deploy                     (~2 min)
3. databricks bundle run generate_data          (~5 min)
4. databricks bundle run bronze_to_silver       (~3 min)
5. databricks bundle run silver_to_gold         (~3 min)
6. databricks bundle run deploy_resources       (~3 min)
7. databricks bundle run test_app               (~2 min)
8. databricks bundle run run_tests              (~3 min)
```

Total: ~25 minutes from zero to fully validated.

## Customization

### Changing the Data Domain

Edit `generate_data.py` to modify table schemas, row counts, and distributions. The SDP pipeline SQL files and dashboard queries will need corresponding updates.

### Adding New Features

1. Add resource to `databricks.yml`
2. Write deployment script in `scripts/` (if not DAB-native)
3. Add test in `tests/test_<feature>.py`
4. Update `tests/run_all.py` to include the new test

### Multi-Environment

The bundle supports `dev` and `prod` targets. Override variables per target in `databricks.yml`:

```yaml
targets:
  prod:
    variables:
      catalog: prod_test_harness_catalog
```
