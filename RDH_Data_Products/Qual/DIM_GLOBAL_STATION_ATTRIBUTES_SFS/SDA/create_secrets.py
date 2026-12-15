# Databricks notebook source
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

w.secrets.create_scope(
    scope="sharepoint-secrets"
)

print("Scope created successfully")

# COMMAND ----------

from databricks.sdk import WorkspaceClient

w = WorkspaceClient()

w.secrets.put_secret(
    scope="sharepoint-secrets",
    key="host",
    string_value="https://totalworkspace.sharepoint.com/sites/SuiviSIS"
)

w.secrets.put_secret(
    scope="sharepoint-secrets",
    key="client-id",
    string_value="e797e715-dbe7-47a2-86c3-ddcf9567b24f"
)

w.secrets.put_secret(
    scope="sharepoint-secrets",
    key="client-secret",
    string_value="MlhxOFF+LUVkTkJEYTZ6Nk5mUVhodjFVZnpCZUFJNlpUQUM5RWFaWA=="
)

# COMMAND ----------

dbutils.secrets.listScopes()

# COMMAND ----------

for scope in dbutils.secrets.listScopes():
    print(f"\nScope: {scope.name}")
    try:
        for secret in dbutils.secrets.list(scope.name):
            print(f"  - {secret.key}")
    except Exception as e:
        print(f"  Cannot access: {e}")

# COMMAND ----------

import inspect

print(inspect.getsource(authent))