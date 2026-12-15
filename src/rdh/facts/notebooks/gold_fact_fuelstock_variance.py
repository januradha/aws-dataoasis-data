# Databricks notebook source
# DBTITLE 1,IMPORT Statement
from delta.tables import DeltaTable
from datetime import date
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# DBTITLE 1,Create Widget Prameters
dbutils.widgets.text("catalog_name","new_mobilities_and_marketing")
dbutils.widgets.text("silver_schema_name","ba_retaildatahub__d__silver")
dbutils.widgets.text("gold_schema_name","ba_retaildatahub__d__gold")
dbutils.widgets.text("table_name","fact_fuelstock_variance")
dbutils.widgets.text("silver_table_name","oasis_fuelstockvariance")
current_date = date.today().isoformat()
dbutils.widgets.text("last_update_time", current_date)


# COMMAND ----------

# DBTITLE 1,Get Widget parameter
CATALOG = dbutils.widgets.get("catalog_name")
SILVER_SCHEMA = dbutils.widgets.get("silver_schema_name")
GOLD_SCHEMA = dbutils.widgets.get("gold_schema_name")
TABLE_NAME = dbutils.widgets.get("table_name")
SILVER_TABLE_NAME = dbutils.widgets.get("silver_table_name")
RUN_DATE_PARAM = dbutils.widgets.get("last_update_time").strip()

# ============================================================
# TABLE CONFIGURATION
# ============================================================

#Fully qualified name 
TABLE_NAME_FULL_SILVER = f"{CATALOG}.{SILVER_SCHEMA}.{SILVER_TABLE_NAME}"
TABLE_NAME_FULL_GOLD = f"{CATALOG}.{GOLD_SCHEMA}.{TABLE_NAME}"

try:
    parsed_date = date.fromisoformat(RUN_DATE_PARAM)
    print(parsed_date)
    print(parsed_date.isoformat() != RUN_DATE_PARAM)
    if parsed_date.isoformat() != RUN_DATE_PARAM:
        raise ValueError("Expected yyyy-MM-dd")
    LOAD_DATE_VALUE = F.lit(parsed_date).cast("date")
except ValueError:
    LOAD_DATE_VALUE = F.current_date()

print(f"Load date: {LOAD_DATE_VALUE}")

# COMMAND ----------

# DBTITLE 1,Merge Upset logic for source
# ============================================================
# BUSINESS KEY
# ============================================================

business_key = [
    "accounting_date",
    "accounting_time",
    "station_code_ntt",
    "station_code",
    "subfamily_code",
    "product_code",
    "tank_number",
    "initial_stock_qty",
    "theoretical_stock_qty",
    "country_alpha_code"
]

# ============================================================
# READ AND TRANSFORM SILVER SOURCE
# ============================================================

source_df = (
    spark.table(TABLE_NAME_FULL_SILVER)
    .select(
        # Derive date and time from AccountingDate timestamp
        F.to_date(F.col("AccountingDate")).alias("accounting_date"),
        F.date_format(
            F.col("AccountingDate"), "HH:mm:ss"
        ).alias("accounting_time"),
        F.col("AccountingDate").cast("timestamp").alias("accounting_datetime"),

        # Station and product details
        F.trim(F.col("PoiCodentt")).alias("station_code_ntt"),
        F.trim(F.col("PoiCodeSAP")).alias("station_code"),
        F.trim(F.col("Subfamily")).alias("subfamily_code"),
        F.trim(F.col("reference")).alias("product_code"),
        F.trim(F.col("Tank")).alias("tank_number"),

        # Stock quantities
        F.col("InitialStock").try_cast("decimal(15,4)").alias("initial_stock_qty"),
        F.col("DeliveryBeforeDipping").try_cast("decimal(15,4)").alias("delivery_before_dipping_qty"),
        F.col("SalesBeforeDipping").try_cast("decimal(15,4)").alias("sales_before_dipping_qty"),
        F.col("Theoreticalstock").try_cast("decimal(15,4)").alias("theoretical_stock_qty"),
        F.col("Dipping").try_cast("decimal(15,4)").alias("dipping_qty"),
        F.col("DippingTimestamp").cast("timestamp").alias("dipping_recorded_at"),
        F.col("Difference").try_cast("decimal(15,4)").alias("stock_difference_qty"),
        F.col("Difference_Sales").try_cast("decimal(15,4)").alias("sales_difference_qty"),
        F.col("AdjustStockWithDipping").try_cast("decimal(15,4)").alias("stock_adjusted_with_dipping_qty"),
        F.col("SalesAfterDipping").try_cast("decimal(15,4)").alias("sales_after_dipping_qty"),
        F.col("EntriesAfterDipping").try_cast("decimal(15,4)").alias("entries_after_dipping_qty"),
        F.col("TotalEntries").try_cast("decimal(15,4)").alias("total_entries_qty"),
        F.col("TotalOutputs").try_cast("decimal(15,4)").alias("total_outputs_qty"),
        F.col("TheoreticalFinalStock").try_cast("decimal(15,4)").alias("theoretical_final_stock_qty"),

        # Cost and stock values
        F.col("WAC").cast("string").alias("weighted_average_cost"),

        # No USD/EUR-specific source columns are present.
        # Populate these only if a valid conversion rule is available.
        F.lit(None).cast("decimal(15,4)").alias("weighted_average_cost_usd"),
        F.lit(None).cast("decimal(15,4)").alias("weighted_average_cost_eur"),

        F.col("TheoreticalFinalStockValue")
            .try_cast("decimal(15,4)")
            .alias("theoretical_final_stock_value"),

        F.lit(None).cast("decimal(15,4)")
            .alias("theoretical_final_stock_value_usd"),

        F.lit(None).cast("decimal(15,4)")
            .alias("theoretical_final_stock_value_eur"),

        # Country and audit details
        F.upper(F.trim(F.col("Country_code"))).alias("country_alpha_code"),
        F.lit("OASIS").alias("data_source"),
        F.current_timestamp().alias("last_update_time")
    )
    .filter(
        F.col("accounting_date").isNotNull()
        & F.col("accounting_time").isNotNull()
        & F.col("station_code").isNotNull()
        & (F.col("station_code") != "")
        & F.col("product_code").isNotNull()
        & (F.col("product_code") != "")
        & F.col("country_alpha_code").isNotNull()
        & (F.col("country_alpha_code") != "")
    )
)


# COMMAND ----------

# DBTITLE 1,Validate Duplicate

# ============================================================
# VALIDATE SOURCE BUSINESS KEYS
# ============================================================

# Reject duplicate source business keys instead of arbitrarily
# choosing one record when their measures may differ.
duplicate_source_keys = (
    source_df
    .groupBy(*business_key)
    .count()
    .filter(F.col("count") > 1)
)

display(duplicate_source_keys)


# COMMAND ----------

# Retrieve all columns for every duplicate record
duplicate_records = source_df.join(
    duplicate_source_keys,
    on=business_key,
    how="inner"
)

# Display all duplicate records
display(duplicate_records)

# COMMAND ----------


if duplicate_source_keys.limit(1).count() > 0:
    raise ValueError(
        "Duplicate business keys found in Silver oasis_fuelstockvariance. "
        "Resolve duplicates before running the SCD Type 1 merge."
    )

# COMMAND ----------

# DBTITLE 1,Merge Upset logic
# ============================================================
# READ GOLD TARGET
# ============================================================

target_df = spark.table(TABLE_NAME_FULL_GOLD)

# Validate target business-key uniqueness
duplicate_target_keys = (
    target_df
    .groupBy(*business_key)
    .count()
    .filter(F.col("count") > 1)
)

if duplicate_target_keys.limit(1).count() > 0:
    raise ValueError(
        "Duplicate business keys found in Gold fact_fuelstock_variance."
    )

# Get maximum existing surrogate key
max_key = (
    target_df
    .agg(
        F.coalesce(
            F.max("fuelstock_variance_key"),
            F.lit(0)
        ).alias("max_key")
    )
    .first()["max_key"]
)

# ============================================================
# IDENTIFY NEW RECORDS
# ============================================================

new_records_df = (
    source_df
    .join(
        target_df.select(*business_key),
        on=business_key,
        how="left_anti"
    )
    .withColumn(
        "fuelstock_variance_key",
        (
            F.row_number().over(
                Window.orderBy(*business_key)
            ) + F.lit(max_key)
        ).cast("int")
    )
)

# ============================================================
# PREPARE EXISTING RECORDS
# ============================================================

# Keep the existing surrogate key for matched business keys
existing_records_df = (
    source_df.alias("src")
    .join(
        target_df.select(
            *business_key,
            "fuelstock_variance_key"
        ).alias("tgt"),
        on=business_key,
        how="inner"
    )
    .select(
        F.col("tgt.fuelstock_variance_key"),
        *[
            F.col(f"src.{column}").alias(column)
            for column in source_df.columns
        ]
    )
)

# Combine existing and new source records
new_records_for_merge_df = new_records_df.select(
    "fuelstock_variance_key",
    *source_df.columns
)

upsert_source_df = existing_records_df.unionByName(
    new_records_for_merge_df
)

# ============================================================
# SCD TYPE 1 MERGE
# ============================================================

target_delta = DeltaTable.forName(
    spark,
    TABLE_NAME_FULL_GOLD
)

# Null-safe equality for business-key matching
merge_condition = " AND ".join(
    [f"tgt.{column} <=> src.{column}" for column in business_key]
)

# Update all non-business-key attributes
update_columns = [
    column
    for column in source_df.columns
    if column not in business_key
]

(
    target_delta.alias("tgt")
    .merge(
        upsert_source_df.alias("src"),
        merge_condition
    )
    .whenMatchedUpdate(
        set={
            **{
                column: f"src.{column}"
                for column in update_columns
            },
            "last_update_time": "src.last_update_time"
        }
    )
    .whenNotMatchedInsert(
        values={
            "fuelstock_variance_key": "src.fuelstock_variance_key",
            **{
                column: f"src.{column}"
                for column in source_df.columns
            }
        }
    )
    .execute()
)

print("SCD Type 1 load completed for fact_fuelstock_variance.")

# COMMAND ----------

count = spark.table(TABLE_NAME_FULL_SILVER).count()

print(f"Count: {count}")

# COMMAND ----------

count = spark.table(TABLE_NAME_FULL_GOLD).count()

print(f"Count: {count}")

# COMMAND ----------

df = spark.table(TABLE_NAME_FULL_SILVER)

df.show(truncate=False)

# COMMAND ----------

df = spark.table(TABLE_NAME_FULL_GOLD)

df.show(truncate=False)

