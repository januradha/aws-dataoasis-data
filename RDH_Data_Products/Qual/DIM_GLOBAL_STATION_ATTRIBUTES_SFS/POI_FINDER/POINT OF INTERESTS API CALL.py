# Databricks notebook source
# MAGIC %sh
# MAGIC apt-get update
# MAGIC apt-get install -y ca-certificates

# COMMAND ----------

import requests
import json
from requests.exceptions import HTTPError

# ----------------------------------
# Load secrets from Databricks
# ----------------------------------
SCOPE_NAME = "prod-poi-secrets"   

try:
    client_id = dbutils.secrets.get(scope=SCOPE_NAME, key="client_id")
    client_secret = dbutils.secrets.get(scope=SCOPE_NAME, key="client_secret")
except Exception as e:
    raise RuntimeError(
        f"Failed to read secrets from scope '{SCOPE_NAME}'. "
        f"Ensure keys 'client_id' and 'client_secret' exist.\nError: {e}"
    )

# ----------------------------------
# API Configuration
# ----------------------------------
TOKEN_URL = "https://login.microsoftonline.com/329e91b0-e21f-48fb-a071-456717ecc28e/oauth2/v2.0/token"
BASE_API_URL = "https://apis.poifinder.alzp.tgscloud.net/poi-finder/api/v1/point-of-interest-full"
API_SCOPE = "api://1e1571f4-467d-415f-ab94-cdedb7a6bf83/.default"

SIZE = 11000
PAGE = 0   # as requested

# ----------------------------------
# Get OAuth Token
# ----------------------------------
payload = {
    "grant_type": "client_credentials",
    "scope": API_SCOPE
}

print("Fetching access token...")

token_resp = requests.post(
    TOKEN_URL,
    auth=(client_id, client_secret),
    data=payload,
    timeout=60
)

token_resp.raise_for_status()

access_token = token_resp.json().get("access_token")

if not access_token:
    raise RuntimeError("Failed to retrieve access token")

print("✅ Access token retrieved")

HEADERS = {
    "Authorization": f"Bearer {access_token}",
    "Content-Type": "application/x-www-form-urlencoded"
}

# ----------------------------------
# Single API Call
# ----------------------------------
def call_api():
    url = f"{BASE_API_URL}?page={PAGE}&size={SIZE}"

    print(f"📡 Calling API (page={PAGE}, size={SIZE})")

    resp = requests.get(url, headers=HEADERS, timeout=60)
    resp.raise_for_status()
    return resp.json()

try:
    response = call_api()
    data = response.get("data", [])

    print(f"✅ Records fetched: {len(data)}")

except HTTPError as e:
    raise RuntimeError(f"API call failed: {e}")

# ----------------------------------
# Save Data to DBFS
# ----------------------------------
output_path = "dbfs:/tmp/poi_raw_test.json"

dbutils.fs.put(
    output_path,
    json.dumps(data),
    overwrite=True
)

# ----------------------------------
# Summary
# ----------------------------------
print("\n========== SUMMARY ==========")
print(f"Records fetched: {len(data)}")
print(f"Data saved to: {output_path}")

# COMMAND ----------

# ------------------- IMPORTS -------------------
from pyspark.sql.functions import col, explode_outer, coalesce, lit
from pyspark.sql.types import StructType, ArrayType, StringType

# ------------------- CONFIG -------------------
input_path = "dbfs:/tmp/poi_raw.json"

catalog = "new_mobilities_and_marketing"
schema = "ba_retaildatahub__a__bronze"
table_name = "point_of_interest"
table_name_full = f"{catalog}.{schema}.{table_name}"

# ------------------- LOAD RAW JSON -------------------
df = spark.read.json(input_path)
print(f"Loaded {df.count()} POI records")

if not df.head(1):
    raise ValueError("No data found. Stopping pipeline.")

# ------------------- FLATTEN FUNCTION -------------------
def flatten_df(df):
    """
    Recursively flatten StructType and ArrayType columns.
    """
    while True:
        complex_fields = [
            (field.name, field.dataType)
            for field in df.schema.fields
            if isinstance(field.dataType, (StructType, ArrayType))
        ]
        if not complex_fields:
            break

        for col_name, dtype in complex_fields:
            if isinstance(dtype, StructType):
                expanded = [
                    col(f"{col_name}.{f.name}").alias(f"{col_name}_{f.name}")
                    for f in dtype.fields
                ]
                df = df.select("*", *expanded).drop(col_name)

            elif isinstance(dtype, ArrayType):
                df = df.withColumn(col_name, explode_outer(col(col_name)))

    return df

df_flat = flatten_df(df)

# ------------------- SAFE COLUMN MERGE (FIX AMBIGUOUS ERROR) -------------------
# Handle duplicate semantic columns safely
if "business_location_id" in df_flat.columns:
    if "location_id" in df_flat.columns:
        df_flat = df_flat.withColumn(
            "location_id",
            coalesce(col("location_id"), col("business_location_id"))
        ).drop("business_location_id")
    else:
        df_flat = df_flat.withColumnRenamed("business_location_id", "location_id")

# ------------------- CAST ALL COLUMNS TO STRING -------------------
for c in df_flat.columns:
    df_flat = df_flat.withColumn(
        c,
        coalesce(col(c), lit(None)).cast(StringType())
    )

# ------------------- SCHEMA MERGE FUNCTION -------------------
def merge_schema_and_prepare(df, table_name):
    """
    Align DataFrame schema with Delta table schema
    (Handles ACL restriction - no auto merge allowed)
    """

    table_df = spark.table(table_name)

    table_cols = set(table_df.columns)
    df_cols = set(df.columns)

    # 1. Add new columns to table
    new_cols = df_cols - table_cols
    if new_cols:
        print(f"Adding new columns to table: {new_cols}")
        for c in new_cols:
            spark.sql(f"""
                ALTER TABLE {table_name}
                ADD COLUMNS ({c} STRING)
            """)

    # 2. Add missing columns to dataframe
    missing_cols = table_cols - df_cols
    if missing_cols:
        print(f"Adding missing columns to dataframe: {missing_cols}")
        for c in missing_cols:
            df = df.withColumn(c, lit(None).cast("string"))

    # 3. Reorder columns (IMPORTANT)
    df = df.select(*spark.table(table_name).columns)

    return df

# ------------------- WRITE TO DELTA -------------------
if spark.catalog.tableExists(table_name_full):

    df_flat = merge_schema_and_prepare(df_flat, table_name_full)

    df_flat.write.format("delta") \
        .mode("append") \
        .saveAsTable(table_name_full)

    print(f" DELTA TABLE APPENDED WITH SCHEMA MERGE: {table_name_full}")

else:

    df_flat.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(table_name_full)

    print(f" DELTA TABLE CREATED: {table_name_full}")

# COMMAND ----------

 spark.sql(f"DESCRIBE TABLE {table_name_full}")

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.point_of_interest