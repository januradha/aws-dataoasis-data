# Databricks notebook source
# DBTITLE 1,Install MSAL for SSO Authentication
# MAGIC %pip install requests -q

# COMMAND ----------

# DBTITLE 1,Configuration and Secret Retrieval
import importlib
import rdh_currency_config
importlib.reload(rdh_currency_config)
from rdh_currency_config import *

# COMMAND ----------

# DBTITLE 1,OAuth2 Token Acquisition
import requests
import time
import logging
from datetime import datetime

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("RDH_Currency_Bronze")

# =============================================================================
# Retrieve credentials from Databricks Secret Scope
# =============================================================================

API_KEY_CURRENCY = dbutils.secrets.get(scope=SECRET_SCOPE, key=SECRET_KEY_API_KEY)


# COMMAND ----------

# DBTITLE 1,Fetch Data from API with Retry Logic
# =============================================================================
# Data Fetch Function — Pagination + Exponential Backoff Retry
# =============================================================================

def fetch_api_data(
    api_url: str,
    api_key: str,
    max_retries: int = MAX_RETRIES,
    retry_delay: int = RETRY_DELAY_SECONDS,
    page_size: int = 100,
) -> list:
    """
    Fetch all records from the TotalEnergies dataportal API.

    Parameters
    ----------
    api_url : str
        Base URL of the API endpoint.
    api_key : str
        API key for authentication (passed as query parameter 'apikey').
    max_retries : int
        Number of retry attempts per page request.
    retry_delay : int
        Base delay in seconds between retries (multiplied by attempt number).
    page_size : int
        Number of records per page (API max: 100).

    Returns
    -------
    list[dict]
        All records fetched from the API.
    """
    headers = {
        "Content-Type": "application/json",
    }

    all_records = []
    offset = 0

    while True:
        params = {
            "apikey": api_key,
            "limit": page_size,
            "offset": offset,
        }

        for attempt in range(1, max_retries + 1):
            try:
                logger.info(f"Fetching records: offset={offset}, limit={page_size} (attempt {attempt}/{max_retries})")
                response = requests.get(api_url, headers=headers, params=params, timeout=60)
                response.raise_for_status()
                data = response.json()
                break  # Success
            except requests.exceptions.HTTPError as e:
                logger.error(f"HTTP {e.response.status_code} on attempt {attempt}: {e.response.text[:200]}")
                if attempt == max_retries:
                    raise RuntimeError(
                        f"API call failed after {max_retries} retries: "
                        f"{e.response.status_code} {e.response.reason} for url: {e.response.url}"
                    )
                time.sleep(retry_delay * attempt)
            except requests.exceptions.RequestException as e:
                logger.error(f"Request error on attempt {attempt}: {e}")
                if attempt == max_retries:
                    raise RuntimeError(f"API call failed after {max_retries} retries: {e}")
                time.sleep(retry_delay * attempt)

        records = data.get("results", [])
        if not records:
            break

        all_records.extend(records)
        offset += page_size

        # Stop when all records have been fetched
        total_count = data.get("total_count", 0)
        if offset >= total_count:
            break

    logger.info(f"Fetch complete: {len(all_records)} records retrieved (total_count={total_count}).")
    return all_records

print("✓ Data fetch function defined.")

# COMMAND ----------

# DBTITLE 1,Create Bronze Table (DDL)
# =============================================================================
# Create Bronze Delta Table (DDL) — Idempotent
# =============================================================================
# Only metadata columns are defined here; API-sourced columns are merged
# automatically on the first data load via overwriteSchema.
# =============================================================================

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {BRONZE_TABLE_FULL} (
        _ingestion_timestamp  TIMESTAMP  COMMENT 'UTC timestamp when the record was ingested',
        _source               STRING     COMMENT 'Source system identifier',
        _dataset              STRING     COMMENT 'Dataset name from the source API'
    )
    USING DELTA
    COMMENT 'Bronze layer – Raw currency exchange rates from TotalEnergies dataportal API (referentiel-taux-de-change). Schema evolves on first load.'
    TBLPROPERTIES (
        'delta.autoOptimize.optimizeWrite' = 'true',
        'delta.autoOptimize.autoCompact'   = 'true'
    )
""")

print(f"✓ Table ready: {BRONZE_TABLE_FULL}")
print("  API data columns will be merged on first load (overwriteSchema=true).")

# COMMAND ----------

# DBTITLE 1,Execute Pipeline - Fetch and Write to Bronze
from pyspark.sql.functions import lit, current_timestamp

# =============================================================================
# Execute Bronze Pipeline
# =============================================================================
# Flow: Fetch API → Create DataFrame → Overwrite Delta table → Export CSV
# The API returns ALL historical data, so full overwrite avoids duplicates.
# =============================================================================

try:
    # --- Step 1: Fetch all records via paginated API call ---
    logger.info("Step 1: Fetching currency exchange rate data from API...")
    raw_records = fetch_api_data(API_BASE_URL, API_KEY_CURRENCY)

    if not raw_records:
        logger.warning("No records returned from API. Exiting notebook.")
        dbutils.notebook.exit("NO_DATA")

    # --- Step 2: Convert to Spark DataFrame + add ingestion metadata ---
    logger.info(f"Step 2: Converting {len(raw_records)} records to DataFrame...")
    df_raw = spark.createDataFrame(raw_records)

    df_bronze = (
        df_raw
        .withColumn("_ingestion_timestamp", current_timestamp())
        .withColumn("_source", lit("dataportal.totalenergies.com"))
        .withColumn("_dataset", lit("referentiel-taux-de-change"))
    )

    # --- Step 3: Overwrite Bronze Delta table ---
    logger.info(f"Step 3: Writing to Bronze table (overwrite): {BRONZE_TABLE_FULL}")
    df_bronze.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(BRONZE_TABLE_FULL)

    record_count = spark.table(BRONZE_TABLE_FULL).count()
    logger.info(f"Delta write complete: {record_count} records in {BRONZE_TABLE_FULL}")

    # --- Step 4: Export single CSV to S3 ---
    csv_staging = CSV_TARGET.rsplit("/", 1)[0] + "/_staging/"

    logger.info(f"Step 4: Exporting CSV to {CSV_TARGET}")
    df_bronze.coalesce(1) \
        .write \
        .format("csv") \
        .mode("overwrite") \
        .option("header", "true") \
        .save(csv_staging)

    # Rename part file to the exact target path
    part_file = [f.path for f in dbutils.fs.ls(csv_staging) if f.name.startswith("part-")][0]
    dbutils.fs.cp(part_file, CSV_TARGET, recurse=False)
    dbutils.fs.rm(csv_staging, recurse=True)
    logger.info(f"CSV saved: {CSV_TARGET}")

    # --- Summary ---
    print(f"\n✓ Pipeline completed successfully!")
    print(f"  Records fetched : {len(raw_records)}")
    print(f"  Total in table  : {record_count}")
    print(f"  Delta table     : {BRONZE_TABLE_FULL}")
    print(f"  CSV export      : {CSV_TARGET}")

except Exception as e:
    logger.error(f"Pipeline FAILED: {e}")
    raise

# COMMAND ----------

# DBTITLE 1,Verify Bronze Table Output
# =============================================================================
# Verify Bronze Table Output
# =============================================================================

df_verify = spark.table(BRONZE_TABLE_FULL)

print(f"Table        : {BRONZE_TABLE_FULL}")
print(f"Record count : {df_verify.count():,}")
print(f"\nSchema:")
df_verify.printSchema()

display(df_verify.limit(10))