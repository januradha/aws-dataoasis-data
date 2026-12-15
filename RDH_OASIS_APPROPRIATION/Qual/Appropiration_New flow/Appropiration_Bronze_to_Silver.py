# Databricks notebook source
# DBTITLE 1,Bronze to Silver - Read, Deduplicate, Split by SAP_PROFIT_CENTER
# Load centralized widgets
%run ./Appropiration_Widgets

from pyspark.sql import functions as F

# --- Configuration from Widgets ---
source_table = dbutils.widgets.get("target_bronze_table")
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

# --- Split by SAP_PROFIT_CENTER ---
df_with_sap = df_deduped.filter(F.col("SAP_PROFIT_CENTER").isNotNull())
df_without_sap = df_deduped.filter(F.col("SAP_PROFIT_CENTER").isNull())

print(f"\nRows with SAP_PROFIT_CENTER    : {df_with_sap.count()}")
print(f"Rows without SAP_PROFIT_CENTER : {df_without_sap.count()}")

# --- Preview ---
#print("\n=== Sample: With SAP ===")
#display(df_with_sap.limit(10))
#print("\n=== Sample: Without SAP ===")
#display(df_without_sap.limit(10))

# COMMAND ----------

# DBTITLE 1,Write Silver tables - Drop and Recreate
from delta.tables import DeltaTable

def merge_to_silver(df_source, target_table_name):
    """
    Merge source DataFrame into target silver table.
    - Match condition: ALL columns EXCEPT date_comptable and Date_inserted
    - If matched: update date_comptable and Date_inserted (latest values)
    - If not matched: insert the new row
    - Creates the table on first run if it doesn't exist
    """
    # Columns to use for match condition (exclude date_comptable and Date_inserted)
    match_cols = [c for c in df_source.columns if c not in ('date_comptable', 'Date_inserted')]
    
    # Check if target table exists
    table_exists = spark.catalog.tableExists(target_table_name)
    
    if not table_exists:
        # First run: create the table
        df_source.write.format("delta").saveAsTable(target_table_name)
        print(f"Created (first run): {target_table_name}")
    else:
        # Subsequent runs: MERGE
        delta_target = DeltaTable.forName(spark, target_table_name)
        
        # Build merge condition: match on all columns except date_comptable and Date_inserted
        merge_condition = " AND ".join(
            [f"target.`{c}` <=> source.`{c}`" for c in match_cols]
        )
        
        delta_target.alias("target").merge(
            df_source.alias("source"),
            merge_condition
        ).whenMatchedUpdate(
            set={
                "date_comptable": "source.date_comptable",
                "Date_inserted": "source.Date_inserted"
            }
        ).whenNotMatchedInsertAll().execute()
        
        print(f"Merged into: {target_table_name}")
    
    # Print stats
    row_count = spark.table(target_table_name).count()
    country_count = spark.table(target_table_name).select('Country').distinct().count()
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