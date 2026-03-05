import os

IS_DATABRICKS_APP = bool(os.environ.get("DATABRICKS_APP_NAME"))
DATABRICKS_PROFILE = os.environ.get("DATABRICKS_PROFILE", "test-harness")
