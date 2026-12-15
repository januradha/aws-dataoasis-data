# Databricks notebook source
# MAGIC %run ./Appro_Widgets

# COMMAND ----------

from pyspark.sql import functions as F

# --- Configuration from Widgets ---
source_table = dbutils.widgets.get("source_table")
target_schema = dbutils.widgets.get("target_silver_schema")
target_table_with_sap = f"{target_schema}.{dbutils.widgets.get('target_table_with_sap')}"
target_table_without_sap = f"{target_schema}.{dbutils.widgets.get('target_table_without_sap')}"

print(f"Source Table              : {source_table}")
print(f"Target (SAP Not Null)     : {target_table_with_sap}")
print(f"Target (SAP Null)         : {target_table_without_sap}")

# --- Read Bronze Table ---
df_bronze = spark.table(source_table)
print(f"\nBronze total rows: {df_bronze.count()}")

# --- Deduplication: remove duplicates based on ALL columns EXCEPT date_comptable ---
# If rows are identical in every column except date_comptable, keep only one
dedup_cols = [c for c in df_bronze.columns if c != 'date_comptable']
df_deduped = df_bronze.dropDuplicates(dedup_cols)
print(f"After deduplication (excluding date_comptable): {df_deduped.count()}")

# --- Add date_inserted and date_modification (same timestamp on initial load) ---
df_deduped = df_deduped \
    .withColumn("date_inserted", F.current_timestamp()) \
    .withColumn("date_modification", F.current_timestamp())

# --- Split by sap_profit_center ---
df_with_sap = df_deduped.filter(F.col("sap_profit_center").isNotNull())
df_without_sap = df_deduped.filter(F.col("sap_profit_center").isNull())

print(f"\nRows with sap_profit_center    : {df_with_sap.count()}")
print(f"Rows without sap_profit_center : {df_without_sap.count()}")

# --- Preview ---
#print("\n=== Sample: With SAP ===")
#display(df_with_sap.limit(10))
#print("\n=== Sample: Without SAP ===")
#display(df_without_sap.limit(10))

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F

def merge_to_silver(df_source, target_table_name):
    """
    Merge source DataFrame into target silver table.
    - Match condition: ALL columns EXCEPT date_comptable and Date_inserted
    - If matched: update date_comptable and Date_inserted (latest values)
    - If not matched: insert the new row
    - Creates the table on first run if it doesn't exist
    """
    # Columns to use for match condition (exclude date_comptable, date_inserted, date_modification)
    match_cols = [c for c in df_source.columns if c not in ('date_comptable', 'date_inserted', 'date_modification')]
    
    # Check if target table exists
    table_exists = spark.catalog.tableExists(target_table_name)
    
    if not table_exists:
        # First run or schema reset: create the table
        df_source.write.format("delta").saveAsTable(target_table_name)
        print(f"Created: {target_table_name}")
    else:
        # Subsequent runs: MERGE
        delta_target = DeltaTable.forName(spark, target_table_name)
        
        # Build merge condition: match on all columns except date_comptable and date_inserted
        merge_condition = " AND ".join(
            [f"target.`{c}` <=> source.`{c}`" for c in match_cols]
        )
        
        delta_target.alias("target").merge(
            df_source.alias("source"),
            merge_condition
        ).whenMatchedUpdate(
            set={
                "date_comptable": "source.date_comptable",
                "date_modification": F.current_timestamp()
            }
        ).whenNotMatchedInsert(
            values={c: f"source.`{c}`" for c in df_source.columns}
        ).execute()
        
        print(f"Merged into: {target_table_name}")
    
    # Print stats
    row_count = spark.table(target_table_name).count()
    country_count = spark.table(target_table_name).select('country_code').distinct().count()
    # print(f"   Rows      : {row_count}")
    # print(f"   Countries : {country_count}")
    return row_count


# --- Merge Table 1: SAP_PROFIT_CENTER is NOT NULL ---
#print("=" * 60)
#print("SILVER TABLE 1: With SAP_PROFIT_CENTER")
#print("=" * 60)
merge_to_silver(df_with_sap, target_table_with_sap)

# --- Merge Table 2: SAP_PROFIT_CENTER is NULL ---
#print(f"\n{'=' * 60}")
#print("SILVER TABLE 2: Without SAP_PROFIT_CENTER")
#print("=" * 60)
merge_to_silver(df_without_sap, target_table_without_sap)