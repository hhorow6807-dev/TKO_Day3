"""
Lakebase connection manager for the Live Fraud Queue app.

In Databricks Apps: uses LAKEBASE_PAT (injected from secret tko-app/lakebase-pat)
  to call generate-database-credential as the admin user (howard.horowitz@databricks.com).

In local dev: uses the Databricks CLI profile directly.
"""
import os
import json
import subprocess
import urllib.request
import psycopg2

LAKEBASE_ENDPOINT  = "projects/tko-fraud-triage/branches/production/endpoints/primary"
LAKEBASE_HOST      = "ep-solitary-boat-d2zl1j41.database.us-east-1.cloud.databricks.com"
LAKEBASE_DB        = "tko_fraud_triage"
DATABRICKS_PROFILE = os.environ.get("DATABRICKS_PROFILE", "test-harness")
IS_DATABRICKS_APP  = bool(os.environ.get("DATABRICKS_APP_NAME"))


def _generate_db_token(pat: str) -> tuple[str, str]:
    """Generate a Lakebase DB credential using a PAT. Returns (db_token, pg_user)."""
    host = os.environ.get("DATABRICKS_HOST", "fevm-test-harness.cloud.databricks.com")
    if not host.startswith("http"):
        host = f"https://{host}"

    req = urllib.request.Request(
        f"{host}/api/2.0/postgres/credentials",
        data=json.dumps({"endpoint": LAKEBASE_ENDPOINT}).encode(),
        headers={"Authorization": f"Bearer {pat}", "Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req) as resp:
        db_token = json.loads(resp.read())["token"]

    req = urllib.request.Request(
        f"{host}/api/2.0/preview/scim/v2/Me",
        headers={"Authorization": f"Bearer {pat}"},
    )
    with urllib.request.urlopen(req) as resp:
        user = json.loads(resp.read())["userName"]

    return db_token, user


def get_connection(database: str = LAKEBASE_DB) -> psycopg2.extensions.connection:
    """Return a fresh psycopg2 connection with a Lakebase database credential."""
    host = os.environ.get("PGHOST", LAKEBASE_HOST)
    port = int(os.environ.get("PGPORT", "5432"))
    db   = os.environ.get("PGDATABASE", database)

    if IS_DATABRICKS_APP:
        pat = os.environ.get("LAKEBASE_PAT")
        if not pat:
            raise RuntimeError(
                "LAKEBASE_PAT env var not set. "
                "Ensure the secret resource 'lakebase-pat' is configured in app.yaml."
            )
        db_token, user = _generate_db_token(pat)
    else:
        r = subprocess.run(
            ["databricks", "postgres", "generate-database-credential",
             LAKEBASE_ENDPOINT, "--profile", DATABRICKS_PROFILE, "--output", "json"],
            capture_output=True, text=True, check=True,
        )
        db_token = json.loads(r.stdout)["token"]
        r = subprocess.run(
            ["databricks", "current-user", "me",
             "--profile", DATABRICKS_PROFILE, "--output", "json"],
            capture_output=True, text=True, check=True,
        )
        user = json.loads(r.stdout)["userName"]

    return psycopg2.connect(
        host=host, port=port, database=db,
        user=user, password=db_token, sslmode="require",
    )
