# Databricks notebook source
# DBTITLE 1,set widgets for parameters
dbutils.widgets.text("catalog","new_mobilities_and_marketing")
dbutils.widgets.text("silver_schema","ba_retaildatahub__d__silver")
dbutils.widgets.text("gold_schema","ba_retaildatahub__d__gold")
dbutils.widgets.text("source_table","oasis_salespromotion")
dbutils.widgets.text("target_table","fact_product_promotions")

# COMMAND ----------

# DBTITLE 1,get values from the widgets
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

# DBTITLE 1,read data from source and map to target
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# Read source data
df_source = spark.table(source_table)

#source to target schema
df_transformed = (
    df_source
    .select(
        
        F.col("promotionsaleid").cast("string").alias("promotion_sale_id"),
        F.col("transactionid").cast("string").alias("transaction_id"),
        F.col("transactionlinenumber").cast("integer").alias("transaction_line_number"),
        F.col("reference").cast("string").alias("product_code"),
        F.col("promotionname").cast("string").alias("promotion_name"),
        F.col("totaldiscountedamount").cast("decimal(15,4)").alias("total_discounted_amount"),
        F.col("totaldiscountedamount_usd").cast("decimal(15,4)").alias("total_discounted_amount_usd"),
        F.col("totaldiscountedamount_eur").cast("decimal(15,4)").alias("total_discounted_amount_eur"),
        F.col("unitarypricetax").cast("decimal(15,4)").alias("unit_price_incl_tax"),
        F.col("unitarypricetax_usd").cast("decimal(15,4)").alias("unit_price_incl_tax_usd"),
        F.col("unitarypricetax_eur").cast("decimal(15,4)").alias("unit_price_incl_tax_eur"),
        F.col("numberproductsimpactes").cast("decimal(15,4)").alias("products_impacted_qty"),
        F.col("Country_code").cast("string").alias("country_alpha_code"),
        F.lit("OASIS").cast("string").alias("data_source"),
        F.current_timestamp().alias("last_update_time")
    )
)


# COMMAND ----------

# DBTITLE 1,reject records with NULL key columns

reject_condition = (
    F.col("promotion_sale_id").isNull()
    | F.col("transaction_id").isNull()
    | F.col("transaction_line_number").isNull()
)

# Split into rejected and valid records
df_rejected = df_transformed.filter(reject_condition)
df_transformed = df_transformed.filter(~reject_condition)

# Add rejection metadata
df_rejected = (
    df_rejected
    .withColumn("rejected_at", F.current_timestamp())
)

# Write rejected records to reject table
reject_table = f"{catalog}.{gold_schema}.reject_{target_table.split('.')[-1]}"

df_rejected.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(reject_table)

print(f"Valid records: {df_transformed.count()}")
print(f"Rejected records written to {reject_table}: {df_rejected.count()}")

# COMMAND ----------

# DBTITLE 1,get key for all records - new + existing

# Get current max key from target table (0 if empty)
max_key = spark.table(target_table).agg(F.max("product_promotion_key")).collect()[0][0] or 0

#Left join with target to retrieve existing keys for matched rows
target_keys_df = spark.table(target_table).select(
    "promotion_sale_id", "transaction_id", "transaction_line_number", "product_promotion_key"
)

source_with_keys = df_transformed.join(
    target_keys_df,
    ["promotion_sale_id", "transaction_id", "transaction_line_number"],
    "left"
)

#Assign keys to new rows starting from max_key + 1
new_rows = source_with_keys.filter(F.col("product_promotion_key").isNull())
w_new = Window.orderBy("promotion_sale_id", "transaction_id", "transaction_line_number")
new_rows = new_rows.withColumn(
    "product_promotion_key",
    (F.row_number().over(w_new) + F.lit(max_key)).cast("bigint")
)

# Existing rows keep their original key
existing_rows = source_with_keys.filter(F.col("product_promotion_key").isNotNull())


# COMMAND ----------

# DBTITLE 1,Upsert to target table

#MERGE into target table
prepared = existing_rows.unionByName(new_rows)

delta_tgt = DeltaTable.forName(spark, target_table)

delta_tgt.alias("tgt").merge(
    prepared.alias("src"),
    """
    tgt.promotion_sale_id = src.promotion_sale_id
    AND tgt.transaction_id  = src.transaction_id
    AND tgt.transaction_line_number     = src.transaction_line_number
    """
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

total = spark.table(target_table).count()
print(f"Merge complete. Target table now has {total} rows (previous max key: {max_key}).")