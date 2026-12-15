# Databricks notebook source
# DBTITLE 1,Configuration - Bronze and Silver Tables
import importlib
import rdh_currency_config
importlib.reload(rdh_currency_config)
from rdh_currency_config import *

# COMMAND ----------

# DBTITLE 1,Read Bronze Table
# Read raw data from Bronze
df_bronze = spark.table(BRONZE_TABLE_FULL)

# COMMAND ----------

# DBTITLE 1,Silver Transformations - Cleanse and Standardize
from pyspark.sql.functions import col, current_timestamp, lit, row_number
from pyspark.sql.window import Window

# Step 1: Rename French columns to English
column_mapping = {
    "annee"         : "year",
    "nom"           : "currency_name",
    "code"          : "currency_code",
    "type"          : "rate_type",
    "source"        : "source",
    "tri"           : "sort_key",
    "ytd"           : "ytd",
    "1er_trimestre" : "q1",
    "2eme_trimestre": "q2",
    "3eme_trimestre": "q3",
    "4eme_trimestre": "q4",
    "1er_semestre"  : "h1",
    "2eme_semestre" : "h2",
    "janvier"       : "january",
    "fevrier"       : "february",
    "mars"          : "march",
    "avril"         : "april",
    "mai"           : "may",
    "juin"          : "june",
    "juillet"       : "july",
    "aout"          : "august",
    "septembre"     : "september",
    "octobre"       : "october",
    "novembre"      : "november",
    "decembre"      : "december",
}

# Compute schema once before the loop to avoid repeated Analyze RPCs
bronze_columns = df_bronze.columns
df_renamed = df_bronze
for fr, en in column_mapping.items():
    if fr in bronze_columns:
        df_renamed = df_renamed.withColumnRenamed(fr, en)

# Step 2: Filter out rows missing key identifiers
df_filtered = df_renamed.filter(
    col("year").isNotNull() &
    col("currency_code").isNotNull() &
    col("rate_type").isNotNull()
)

# Step 3: Deduplicate — keep the latest ingestion per full merge key
# Key must match the MERGE condition exactly: year + currency_code + rate_type + source
window_spec = Window.partitionBy("year", "currency_code", "rate_type", "source") \
                    .orderBy(col("_ingestion_timestamp").desc())
df_deduped = (
    df_filtered
    .withColumn("_row_num", row_number().over(window_spec))
    .filter(col("_row_num") == 1)
    .drop("_row_num")
)

# Step 4: Add Silver metadata, drop Bronze-specific columns
df_silver = (
    df_deduped
    .drop("_ingestion_timestamp", "_source", "_dataset")
    .withColumn("_silver_timestamp", current_timestamp())
    .withColumn("_data_quality_status", lit("PASSED"))
)



# COMMAND ----------

# DBTITLE 1,Write to Silver Table
import logging
from delta.tables import DeltaTable

logger = logging.getLogger("RDH_Currency_Silver")

# Full unique key: year + currency_code + rate_type + source
# (e.g. AED/2015/Fin de mois/Euro and AED/2015/Fin de mois/USD are separate rows)
MERGE_CONDITION = """
    target.year          = source.year          AND
    target.currency_code = source.currency_code AND
    target.rate_type     = source.rate_type     AND
    target.source        = source.source
"""

try:
    if spark.catalog.tableExists(SILVER_TABLE_FULL):
        logger.info(f"Merging into Silver table: {SILVER_TABLE_FULL}")
        (
            DeltaTable.forName(spark, SILVER_TABLE_FULL)
            .alias("target")
            .merge(df_silver.alias("source"), MERGE_CONDITION)
            .whenMatchedUpdateAll()      # update row if ANY column value changed
            .whenNotMatchedInsertAll()   # insert brand-new rows
            .execute()                   # eager action — exceptions are caught here
        )
        operation = "Merged"
    else:
        logger.info(f"Creating Silver table: {SILVER_TABLE_FULL}")
        df_silver.write.format("delta").mode("overwrite") \
            .option("mergeSchema", "true").saveAsTable(SILVER_TABLE_FULL)
        operation = "Created"

    logger.info(f"Silver layer SUCCESS: {operation}")

except Exception as e:
    logger.error(f"Silver layer FAILED: {str(e)}")
    raise