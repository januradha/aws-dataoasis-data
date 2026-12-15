# Databricks notebook source
# DBTITLE 1,Load Centralized Widgets
# MAGIC %run ./Appro_Widgets

# COMMAND ----------

# DBTITLE 1,Silver to Gold - Read Appropriation_Silver and load to Gold
from pyspark.sql import functions as F
from delta.tables import DeltaTable

# --- Configuration from Widgets ---
target_silver_schema = dbutils.widgets.get("target_silver_schema")
source_table_with_sap = f"{target_silver_schema}.{dbutils.widgets.get('target_table_with_sap')}"
source_table_null_sap = f"{target_silver_schema}.{dbutils.widgets.get('target_table_without_sap')}"
target_gold_table = dbutils.widgets.get("target_gold_table")
target_gold_table_null_sap = dbutils.widgets.get("target_gold_table_null_sap")

print(f"Source (SAP Not Null) : {source_table_with_sap}")
print(f"Source (SAP Null)     : {source_table_null_sap}")
print(f"Target Gold           : {target_gold_table}")
print(f"Target Gold (Null SAP): {target_gold_table_null_sap}")


def merge_to_gold(source_tbl, target_tbl):
    """
    Load Silver to Gold: Create once, Merge on subsequent runs.
    Deduplicates on all columns except date_comptable and Date_inserted.
    """
    print(f"\n{'=' * 60}")
    print(f"Processing: {source_tbl} \u2192 {target_tbl}")
    print(f"{'=' * 60}")

    # Read Silver
    df_silver = spark.table(source_tbl)
    print(f"  Silver rows: {df_silver.count()}")

    # Deduplication
    dedup_cols = [c for c in df_silver.columns if c not in ('date_comptable', 'Date_inserted')]
    df_gold = df_silver.dropDuplicates(dedup_cols)
    print(f"  After dedup: {df_gold.count()}")

    # Create or Merge
    table_exists = spark.catalog.tableExists(target_tbl)

    if not table_exists:
        df_gold.write.format("delta").saveAsTable(target_tbl)
        print(f"  \u2705 Created (first run): {target_tbl}")
    else:
        delta_target = DeltaTable.forName(spark, target_tbl)
        match_cols = [c for c in df_gold.columns if c not in ('date_comptable', 'Date_inserted')]
        merge_condition = " AND ".join(
            [f"target.`{c}` <=> source.`{c}`" for c in match_cols]
        )

        delta_target.alias("target").merge(
            df_gold.alias("source"),
            merge_condition
        ).whenMatchedUpdate(
            set={
                "date_comptable": "source.date_comptable",
                "Date_inserted": "source.Date_inserted"
            }
        ).whenNotMatchedInsertAll().execute()

        print(f"  \u2705 Merged into: {target_tbl}")

    # Stats
    print(f"  Rows      : {spark.table(target_tbl).count()}")
    print(f"  Countries : {spark.table(target_tbl).select('Country').distinct().count()}")


# --- Gold Table 1: SAP Not Null ---
merge_to_gold(source_table_with_sap, target_gold_table)

# --- Gold Table 2: SAP Null ---
merge_to_gold(source_table_null_sap, target_gold_table_null_sap)

print(f"\n\u2705 Both Gold tables loaded successfully")