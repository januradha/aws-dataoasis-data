# Databricks notebook source
# DBTITLE 1,Set widgets for parameters
dbutils.widgets.text("catalog","new_mobilities_and_marketing")
dbutils.widgets.text("silver_schema","ba_retaildatahub__d__silver")
dbutils.widgets.text("gold_schema","ba_retaildatahub__d__gold")
dbutils.widgets.text("source_table","oasis_inventorystock")
dbutils.widgets.text("target_table","fact_stock_inventory")

# COMMAND ----------

# DBTITLE 1,get parameter values from widgets
catalog = dbutils.widgets.get("catalog")
silver_schema = dbutils.widgets.get("silver_schema")
gold_schema = dbutils.widgets.get("gold_schema")
source_table = dbutils.widgets.get("source_table")
target_table = dbutils.widgets.get("target_table")


source_table = f"{catalog}.{silver_schema}.{source_table}"
target_table = f"{catalog}.{gold_schema}.{target_table}"

print("source_table:", source_table)
print("target_table:", target_table)

# COMMAND ----------

# DBTITLE 1,Read and prepare source data
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# Read source data
df_source = spark.table(source_table)

#source to target schema
df_transformed = (
    df_source
    .select(
        F.to_date(F.col("AccountingDate")).alias("accounting_date"),
        F.date_format(F.col("AccountingDate"), "HH:mm:ss").cast("string").alias("accounting_time"),
        F.col("AccountingDate").cast("timestamp").alias("accounting_datetime"),
        F.col("PoiCodeNTT").cast("string").alias("station_code_ntt"),
        F.col("PoiCodeSAP").cast("string").alias("station_code"),
        F.col("Subfamily").cast("string").alias("subfamily_code"),
        F.col("Reference").cast("string").alias("product_code"),
        F.col("InitialStock").cast("decimal(15,4)").alias("initial_stock_qty"),
        F.col("TheoreticalStock").cast("decimal(15,4)").alias("theoretical_stock_qty"),
        F.col("CountedStock").cast("decimal(15,4)").alias("counted_stock_qty"),
        F.col("FinalCountedStock").cast("decimal(15,4)").alias("final_counted_stock_qty"),
        F.col("CountSheetCompletion").cast("decimal(15,4)").alias("count_sheet_completion_pct"),
        F.col("Difference").cast("decimal(15,4)").alias("stock_difference_qty"),
        F.col("Cost").cast("decimal(20,4)").alias("unit_cost"),
        F.col("Cost_usd").cast("double").alias("unit_cost_usd"),
        F.col("Cost_eur").cast("double").alias("unit_cost_eur"),
        F.col("DifferenceStockValues").cast("decimal(20,4)").alias("stock_difference_value"),
        F.col("DifferenceStockValues_usd").cast("double").alias("stock_difference_value_usd"),
        F.col("DifferenceStockValues_eur").cast("double").alias("stock_difference_value_eur"),
        F.col("OutcomeAfterCount").cast("decimal(15,4)").alias("outcome_after_count_qty"),
        F.col("EntriesAfterCount").cast("decimal(15,4)").alias("entries_after_count_qty"),
        F.col("FinalTheoreticalStock").cast("decimal(15,4)").alias("final_theoretical_stock_qty"),
        F.col("Country_code").cast("string").alias("country_alpha_code"),
        F.lit("OASIS").cast("string").alias("data_source"),
        F.current_timestamp().alias("last_update_time"),
    )
)


# COMMAND ----------

# DBTITLE 1,get key for all records - new + existing

# Get current max key from target table (0 if empty)
max_key = spark.table(target_table).agg(F.max("stock_inventory_key")).collect()[0][0] or 0

#Left join with target to retrieve existing keys for matched rows
target_keys_df = spark.table(target_table).select(
    "station_code_ntt", "accounting_datetime", "product_code", "stock_inventory_key"
)

source_with_keys = df_transformed.join(
    target_keys_df,
    ["station_code_ntt", "accounting_datetime", "product_code"],
    "left"
)

#Assign keys to new rows starting from max_key + 1
new_rows = source_with_keys.filter(F.col("stock_inventory_key").isNull())
w_new = Window.orderBy("station_code_ntt", "accounting_datetime", "product_code")
new_rows = new_rows.withColumn(
    "stock_inventory_key",
    (F.row_number().over(w_new) + F.lit(max_key)).cast("bigint")
)

# Existing rows keep their original key
existing_rows = source_with_keys.filter(F.col("stock_inventory_key").isNotNull())


# COMMAND ----------

# DBTITLE 1,Merge to gold table

#MERGE into target table
prepared = existing_rows.unionByName(new_rows)

delta_tgt = DeltaTable.forName(spark, target_table)

delta_tgt.alias("tgt").merge(
    prepared.alias("src"),
    """
    tgt.station_code_ntt = src.station_code_ntt
    AND tgt.accounting_datetime  = src.accounting_datetime
    AND tgt.product_code     = src.product_code
    """
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

total = spark.table(target_table).count()
print(f"Merge complete. Target table now has {total} rows (previous max key: {max_key}).")