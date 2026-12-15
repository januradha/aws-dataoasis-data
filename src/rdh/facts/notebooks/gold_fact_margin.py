# Databricks notebook source
# DBTITLE 1,Set widgets for parameters
dbutils.widgets.text("catalog","new_mobilities_and_marketing")
dbutils.widgets.text("silver_schema","ba_retaildatahub__d__silver")
dbutils.widgets.text("gold_schema","ba_retaildatahub__d__gold")
dbutils.widgets.text("source_table","oasis_marginreport")
dbutils.widgets.text("target_table","fact_margin")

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

# Read source data (exclude stations whose PoiCodeSAP contains 'old')
df_source = spark.table(source_table).filter(~F.lower(F.col("PoiCodeSAP")).like("%old%"))

#source to target schema
df_transformed = (
    df_source
    .select(
        F.to_date(F.col("AccountingDate")).alias("accounting_date"),
        F.date_format(F.col("AccountingDate"), "HH:mm:ss").cast("string").alias("accounting_time"),
        F.col("AccountingDate").cast("timestamp").alias("accounting_datetime"),
        F.col("category").cast("string").alias("category"),
        F.col("family").cast("string").alias("family"),
        F.col("Subfamily").cast("string").alias("subfamily_code"),
        F.col("PrimaryAccountingLink").cast("string").alias("primary_accounting_link"),
        F.col("FinancialAccount").cast("string").alias("financial_account_code"),
        F.col("SecondaryAccountingLink").cast("string").alias("secondary_accounting_link"),
        F.col("PoiCodentt").cast("string").alias("station_code_ntt"),
        F.col("PoiCodeSAP").cast("string").alias("station_code"),
        F.col("Reference").cast("string").alias("product_code"),
        F.col("Units").cast("decimal(15,4)").alias("units_sold"),
        F.col("WAC").cast("decimal(20,4)").alias("weighted_average_cost"),
        F.lit(None).cast("double").alias("weighted_average_cost_usd"),
        F.lit(None).cast("double").alias("weighted_average_cost_eur"),
        F.col("Costs").cast("decimal(20,4)").alias("cost_amount"),
        F.col("Costs_usd").cast("double").alias("cost_amount_usd"),
        F.col("Costs_eur").cast("double").alias("cost_amount_eur"),
        F.col("Sales").cast("decimal(15,4)").alias("sales_amount"),
        F.col("Sales_usd").cast("double").alias("sales_amount_usd"),
        F.col("Sales_eur").cast("double").alias("sales_amount_eur"),
        F.col("Inventory").cast("decimal(15,4)").alias("inventory_amount"),
        F.lit(None).cast("double").alias("inventory_amount_usd"),
        F.lit(None).cast("double").alias("inventory_amount_eur"),
        F.col("Adjustment").cast("decimal(15,4)").alias("adjustment_amount"),
        F.lit(None).cast("double").alias("adjustment_amount_usd"),
        F.lit(None).cast("double").alias("adjustment_amount_eur"),
        F.col("Benefits").cast("decimal(20,4)").alias("benefits_amount"),
        F.lit(None).cast("double").alias("benefits_amount_usd"),
        F.lit(None).cast("double").alias("benefits_amount_eur"),
        F.col("BPurchases").cast("string").alias("purchases_amount"),
        F.lit(None).cast("double").alias("purchases_amount_usd"),
        F.lit(None).cast("double").alias("purchases_amount_eur"),
        F.col("GrossMargin").cast("string").alias("gross_margin_amount"),
        F.col("GrossMargin_usd").cast("double").alias("gross_margin_amount_usd"),
        F.col("GrossMargin_eur").cast("double").alias("gross_margin_amount_eur"),
        F.col("NetMargin").cast("decimal(20,4)").alias("net_margin_amount"),
        F.col("NetMargin_usd").cast("double").alias("net_margin_amount_usd"),
        F.col("NetMargin_eur").cast("double").alias("net_margin_amount_eur"),
        F.col("P_NetMargin").cast("string").alias("net_margin_pct"),
        F.to_date(F.col("Date_compatable"), "yyyyMMdd").alias("file_date"),
        F.col("Country_code").cast("string").alias("country_alpha_code"),
        F.lit("RDH").cast("string").alias("data_source"),
        F.current_timestamp().alias("last_update_time"),
    )
)

# COMMAND ----------

# DBTITLE 1,get key for all records - new + existing
# Get current max key from target table (0 if empty)
max_key = spark.table(target_table).agg(F.max("margin_key")).collect()[0][0] or 0

#Left join with target to retrieve existing keys for matched rows
target_keys_df = spark.table(target_table).select(
    "station_code_ntt", "accounting_date", "product_code", "margin_key"
)

source_with_keys = df_transformed.join(
    target_keys_df,
    ["station_code_ntt", "accounting_date", "product_code"],
    "left"
)

#Assign keys to new rows starting from max_key + 1
new_rows = source_with_keys.filter(F.col("margin_key").isNull())
w_new = Window.orderBy("station_code_ntt", "accounting_date", "product_code")
new_rows = new_rows.withColumn(
    "margin_key",
    (F.row_number().over(w_new) + F.lit(max_key)).cast("bigint")
)

# Existing rows keep their original key
existing_rows = source_with_keys.filter(F.col("margin_key").isNotNull())

# COMMAND ----------

# DBTITLE 1,Merge to gold table

#MERGE into target table
prepared = existing_rows.unionByName(new_rows)

delta_tgt = DeltaTable.forName(spark, target_table)

delta_tgt.alias("tgt").merge(
    prepared.alias("src"),
    """
    tgt.station_code_ntt = src.station_code_ntt
    AND tgt.accounting_date  = src.accounting_date
    AND tgt.product_code     = src.product_code
    """
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

total = spark.table(target_table).count()
print(f"Merge complete. Target table now has {total} rows (previous max key: {max_key}).")
