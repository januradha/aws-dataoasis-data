# Databricks notebook source
# DBTITLE 1,Set widgets for parameters
dbutils.widgets.text("catalog","new_mobilities_and_marketing")
dbutils.widgets.text("silver_schema","ba_retaildatahub__d__silver")
dbutils.widgets.text("gold_schema","ba_retaildatahub__d__gold")
dbutils.widgets.text("source_table","oasis_stockvaluation")
dbutils.widgets.text("target_table","fact_stock_valuation")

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
df_source = spark.table(source_table).filter(~F.lower(F.col("PoiCodeSAP")).like("%old%")).filter(F.col("AccountingDate") >= F.date_sub(F.current_date(), 60))

#source to target schema
df_transformed = (
    df_source
    .select(
        F.to_date(F.col("AccountingDate")).alias("accounting_date"),
        F.date_format(F.col("AccountingDate"), "HH:mm:ss").cast("string").alias("accounting_time"),
        F.col("AccountingDate").cast("timestamp").alias("accounting_datetime"),
        F.col("Category").cast("string").alias("category"),
        F.col("Family").cast("string").alias("family"),
        F.col("Subfamily").cast("string").alias("subfamily_code"),
        F.col("PoiCodentt").cast("string").alias("station_code_ntt"),
        F.col("PoiCodeSAP").cast("string").alias("station_code"),
        F.col("Reference").cast("string").alias("product_code"),
        F.col("WAC").cast("string").alias("weighted_average_cost"),
        F.lit(None).cast("double").alias("weighted_average_cost_usd"),
        F.lit(None).cast("double").alias("weighted_average_cost_eur"),
        F.col("InitialStock").cast("decimal(20,4)").alias("initial_stock_qty"),
        F.col("InitialStockValuation").cast("decimal(20,4)").alias("initial_stock_valuation"),
        F.col("InitialStockValuation_usd").cast("double").alias("initial_stock_valuation_usd"),
        F.col("InitialStockValuation_eur").cast("double").alias("initial_stock_valuation_eur"),
        F.col("PositiveInventories").cast("decimal(15,4)").alias("positive_inventory_qty"),
        F.col("NegativeInventories").cast("decimal(15,4)").alias("negative_inventory_qty"),
        F.col("Adjustment").cast("string").alias("adjustment_amount"),
        F.lit(None).cast("double").alias("adjustment_amount_usd"),
        F.lit(None).cast("double").alias("adjustment_amount_eur"),
        F.col("Receivings").cast("decimal(15,4)").alias("receivings_qty"),
        F.col("PurchaseInvoices").cast("decimal(15,4)").alias("purchase_invoices_amount"),
        F.col("PurchaseInvoices_usd").cast("double").alias("purchase_invoices_amount_usd"),
        F.col("PurchaseInvoices_eur").cast("double").alias("purchase_invoices_amount_eur"),
        F.col("Movbetweensitesentries").cast("decimal(15,4)").alias("inter_site_movement_entries_qty"),
        F.col("POSReturns").cast("decimal(15,4)").alias("pos_returns_qty"),
        F.col("DepositCollection").cast("decimal(15,4)").alias("deposit_collection_amount"),
        F.lit(None).cast("double").alias("deposit_collection_amount_usd"),
        F.lit(None).cast("double").alias("deposit_collection_amount_eur"),
        F.col("CustomerReceivings").cast("decimal(15,4)").alias("customer_receivings_qty"),
        F.col("CustomerInvoices").cast("decimal(15,4)").alias("customer_invoices_amount"),
        F.col("CustomerInvoices_usd").cast("double").alias("customer_invoices_amount_usd"),
        F.col("CustomerInvoices_eur").cast("double").alias("customer_invoices_amount_eur"),
        F.col("ReturnsToSupplier").cast("decimal(15,4)").alias("returns_to_supplier_qty"),
        F.col("MovBetweenSitesOutput").cast("decimal(15,4)").alias("inter_site_movement_output_qty"),
        F.col("POSSales").cast("decimal(15,4)").alias("pos_sales_qty"),
        F.col("FinalTheoricalStock").cast("decimal(15,4)").alias("final_theoretical_stock_qty"),
        F.col("FinalStockValuation").cast("decimal(20,4)").alias("final_stock_valuation"),
        F.col("FinalStockValuation_usd").cast("double").alias("final_stock_valuation_usd"),
        F.col("FinalStockValuation_eur").cast("double").alias("final_stock_valuation_eur"),
        F.col("Difference").cast("decimal(15,4)").alias("stock_difference_qty"),
        F.col("DifferenceValuation").cast("decimal(20,4)").alias("stock_difference_valuation"),
        F.col("DifferenceValuation_usd").cast("double").alias("stock_difference_valuation_usd"),
        F.col("DifferenceValuation_eur").cast("double").alias("stock_difference_valuation_eur"),
        F.to_date(F.col("Date_compatable"), "yyyyMMdd").alias("file_date"),
        F.col("Country_code").cast("string").alias("country_alpha_code"),
        F.lit("RDH").cast("string").alias("data_source"),
        F.current_timestamp().alias("last_update_time"),
    )
)

# COMMAND ----------

# DBTITLE 1,get key for all records - new + existing

# Get current max key from target table (0 if empty)
max_key = spark.table(target_table).agg(F.max("stock_valuation_key")).collect()[0][0] or 0

#Left join with target to retrieve existing keys for matched rows
target_keys_df = spark.table(target_table).select(
    "station_code_ntt", "accounting_date", "product_code", "stock_valuation_key"
)

source_with_keys = df_transformed.join(
    target_keys_df,
    ["station_code_ntt", "accounting_date", "product_code"],
    "left"
)

#Assign keys to new rows starting from max_key + 1
new_rows = source_with_keys.filter(F.col("stock_valuation_key").isNull())
w_new = Window.orderBy("station_code_ntt", "accounting_date", "product_code")
new_rows = new_rows.withColumn(
    "stock_valuation_key",
    (F.row_number().over(w_new) + F.lit(max_key)).cast("bigint")
)

# Existing rows keep their original key
existing_rows = source_with_keys.filter(F.col("stock_valuation_key").isNotNull())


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
