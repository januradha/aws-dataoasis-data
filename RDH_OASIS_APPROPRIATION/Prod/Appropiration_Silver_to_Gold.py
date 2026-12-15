# Databricks notebook source
# MAGIC %run ./Appro_Widgets

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

# --- Configuration from Widgets ---
target_silver_schema = dbutils.widgets.get("target_silver_schema")
source_table_with_sap = f"{target_silver_schema}.{dbutils.widgets.get('target_table_with_sap')}"
source_table_null_sap = f"{target_silver_schema}.{dbutils.widgets.get('target_table_without_sap')}"
target_gold_table = dbutils.widgets.get("target_gold_table")

print(f"Source (SAP Not Null) : {source_table_with_sap}")
print(f"Source (SAP Null)     : {source_table_null_sap}")
print(f"Target Gold           : {target_gold_table}")

# --- Read both Silver tables and union (no dedup - already done at bronze to silver) ---
df_with_sap = spark.table(source_table_with_sap)
df_null_sap = spark.table(source_table_null_sap)
df_gold = df_with_sap.unionByName(df_null_sap, allowMissingColumns=True)
print(f"\nSilver rows (with SAP) : {df_with_sap.count()}")
print(f"Silver rows (null SAP) : {df_null_sap.count()}")
print(f"Total rows to load     : {df_gold.count()}")

# --- Create or Merge into Gold ---
table_exists = spark.catalog.tableExists(target_gold_table)

if not table_exists:
    df_gold.write.format("delta").saveAsTable(target_gold_table)
    print(f"\nCreated: {target_gold_table}")
else:
    delta_target = DeltaTable.forName(spark, target_gold_table)
    match_cols = [c for c in df_gold.columns if c not in ('date_comptable', 'date_inserted', 'date_modification')]
    merge_condition = " AND ".join(
        [f"target.`{c}` <=> source.`{c}`" for c in match_cols]
    )

    delta_target.alias("target").merge(
        df_gold.alias("source"),
        merge_condition
    ).whenMatchedUpdate(
        set={
            "date_comptable": "source.date_comptable",
            "date_modification": F.current_timestamp()
        }
    ).whenNotMatchedInsertAll().execute()

    print(f"\nMerged into: {target_gold_table}")

# --- Stats ---
print(f"\nGold table rows : {spark.table(target_gold_table).count()}")
print(f"Countries       : {spark.table(target_gold_table).select('country_code').distinct().count()}")
print(f"Categories      : {spark.table(target_gold_table).select('category').distinct().count()}")