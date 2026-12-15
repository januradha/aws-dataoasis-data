# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,IMPORT Statement
from delta.tables import DeltaTable
from datetime import date
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# DBTITLE 1,Widget Parameter define
dbutils.widgets.text("catalog_name","new_mobilities_and_marketing")
dbutils.widgets.text("silver_schema_name","ba_retaildatahub__d__silver")
dbutils.widgets.text("gold_schema_name","ba_retaildatahub__d__gold")
dbutils.widgets.text("table_name","fact_appropriation")
dbutils.widgets.text("silver_table_name","oasis_appropriation")
current_date = date.today().isoformat()
dbutils.widgets.text("last_update_time", current_date)


# COMMAND ----------

# DBTITLE 1,Get widget parameter
CATALOG = dbutils.widgets.get("catalog_name")
SILVER_SCHEMA = dbutils.widgets.get("silver_schema_name")
GOLD_SCHEMA = dbutils.widgets.get("gold_schema_name")
TABLE_NAME = dbutils.widgets.get("table_name")
SILVER_TABLE_NAME = dbutils.widgets.get("silver_table_name")
RUN_DATE_PARAM = dbutils.widgets.get("last_update_time").strip()

#Fully qualified name 
TABLE_NAME_FULL_SILVER = f"{CATALOG}.{SILVER_SCHEMA}.{SILVER_TABLE_NAME}"
TABLE_NAME_FULL_GOLD = f"{CATALOG}.{GOLD_SCHEMA}.{TABLE_NAME}"

DIM_STATIONS = (
    "new_mobilities_and_marketing."
    "ba_retaildatahub__d__gold.dim_stations"
)

DIM_COUNTRY = (
    "new_mobilities_and_marketing."
    "ba_retaildatahub__d__gold.dim_country"
)

DIM_CALENDAR = (
    "new_mobilities_and_marketing."
    "ba_retaildatahub__d__gold.dim_calendar"
)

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

# DBTITLE 1,Source record for merge logic
# ============================================================
# BUSINESS KEY
# ============================================================

business_key = [
    "station_code",
    "site_name",
    "account_date",
    "category",
    "days_without_shift_closing_qty",
    "accounting_days_without_records_qty",
    "days_without_dipping_qty",
    "fuel_stock_differences"
]

# ============================================================
# READ SILVER SOURCE AND MAP COLUMNS
# ============================================================

source_df = (
    spark.table(TABLE_NAME_FULL_SILVER)
    .select(
        # Station information
        F.trim(F.col("sap_profit_center")).alias("station_code"),
        F.trim(F.col("site_name")).alias("site_name"),
        F.trim(F.col("fcc_solution_release")).alias("fcc_solution_release"),
        F.trim(F.col("target_pos_bos_solution")).alias("target_pos_bos_solution"),
        F.trim(F.col("pos_installation_date")).alias("pos_installation_date"),

        # Connectivity and site status
        F.trim(F.col("eft_connected")).alias("is_eft_connected_flag"),
        F.trim(F.col("atg_active")).alias("is_atg_active_flag"),
        F.trim(F.col("active_sites")).alias("is_active_site_flag"),

        # Shift closing metrics
        F.col("days_without_shift_closing_qty")
            .cast("decimal(15,4)")
            .alias("days_without_shift_closing_qty"),

        F.trim(F.col("days_without_closing_icon"))
            .alias("days_without_closing_icon_flag"),

        # Dipping metrics
        F.col("day_without_dipping_qty")
            .cast("decimal(15,4)")
            .alias("days_without_dipping_qty"),

        F.trim(F.col("day_without_dipping_icon"))
            .alias("days_without_dipping_icon_flag"),

        # Accounting metrics
        F.col("accounting_days_without_records_qty")
            .cast("decimal(15,4)")
            .alias("accounting_days_without_records_qty"),

        F.trim(F.col("accounting_days_without_records_icon"))
            .alias("accounting_days_without_records_icon_flag"),

        # Date fields
        F.to_date(F.col("date_comptable"), "yyyyMMdd").alias("account_date"),

        # Connectivity metrics
        F.col("number_of_days_with_connection")
            .cast("decimal(15,4)")
            .alias("days_with_connection_qty"),

        F.col("datatransfer_dayswithoutdata")
            .cast("decimal(15,4)")
            .alias("datatransfer_days_without_data_qty"),

        F.trim(F.col("datatransfer_status")).alias("datatransfer_status"),

        # Country
        F.upper(F.trim(F.col("country_code"))).alias("country_alpha_code"),

        # These columns do not exist in the supplied Silver schema.
        F.trim(F.col("accountable_date")).alias("accounting_date"),
        F.trim(F.col("category")).alias("category"),
        # Cast to decimal so '-2937.79' and '-2937.7900' are treated as the same value
        F.trim(F.col("fuel_stock_differences"))
            .cast("decimal(15,4)")
            .alias("fuel_stock_differences"),

        # Audit columns
        F.lit("OASIS").alias("data_source"),
        F.current_timestamp().alias("last_update_time")
    )
    .filter(
        F.col("station_code").isNotNull()
        & (F.col("station_code") != "")
        # & F.col("country_alpha_code").isNotNull()
        # & (F.col("country_alpha_code") != "")
        # & F.col("account_date").isNotNull()
    )
)

# ============================================================
# VALIDATE DIMENSION REFERENCES
# ============================================================

valid_stations_df = (
    spark.table(DIM_STATIONS)
    .select(F.trim(F.col("station_code")).alias("station_code"))
    .filter(F.col("station_code").isNotNull())
    .dropDuplicates()
)

valid_countries_df = (
    spark.table(DIM_COUNTRY)
    .select(
        F.upper(F.trim(F.col("country_alpha_code")))
        .alias("country_alpha_code")
    )
    .filter(F.col("country_alpha_code").isNotNull())
    .dropDuplicates()
)

valid_calendar_df = (
    spark.table(DIM_CALENDAR)
    .select(F.col("calendar_date").alias("account_date"))
    .dropDuplicates()
)

source_df = (
    source_df
    .join(valid_stations_df, on="station_code", how="inner")
    .join(valid_countries_df, on="country_alpha_code", how="inner")
    .join(valid_calendar_df, on="account_date", how="inner")
)

print("Silver table count:", source_df.count())


# COMMAND ----------

# DBTITLE 1,Source Record Display
display(source_df)

# COMMAND ----------

# DBTITLE 1,Duplicate record validation
# ============================================================
# VALIDATE SOURCE BUSINESS KEY UNIQUENESS
# ============================================================

duplicate_source_keys = (
    source_df
    .groupBy(*business_key)
    .count()
    .filter(F.col("count") > 1)
)

print(duplicate_source_keys)

# COMMAND ----------

# DBTITLE 1,Duplicate record validation

# Retrieve all columns for every duplicate record
duplicate_records = source_df.join(
    duplicate_source_keys,
    on=business_key,
    how="inner"
)

# Display all duplicate records
display(duplicate_records)

# COMMAND ----------

# DBTITLE 1,Duplicate record validation
display(duplicate_source_keys)

# COMMAND ----------

# DBTITLE 1,merge logic


if duplicate_source_keys.dropDuplicates(business_key).limit(1).count() > 0:
    raise ValueError(
        "Duplicate business keys found in oasis_appropriation_silver. "
        "Resolve duplicates before running the SCD Type 1 load."
    )

# ============================================================
# READ GOLD TARGET AND VALIDATE
# ============================================================

target_df = spark.table(TABLE_NAME_FULL_GOLD)

duplicate_target_keys = (
    target_df
    .groupBy(*business_key)
    .count()
    .filter(F.col("count") > 1)
)

if duplicate_target_keys.limit(1).count() > 0:
    raise ValueError(
        "Duplicate business keys found in Gold fact_appropriation."
    )

# Get the maximum existing surrogate key
max_key = (
    target_df
    .agg(
        F.coalesce(
            F.max("appropriation_key"),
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
        "appropriation_key",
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

existing_records_df = (
    source_df.alias("src")
    .join(
        target_df.select(
            *business_key,
            "appropriation_key"
        ).alias("tgt"),
        on=business_key,
        how="inner"
    )
    .select(
        F.col("tgt.appropriation_key"),
        *[
            F.col(f"src.{c}").alias(c)
            for c in source_df.columns
        ]
    )
)

new_records_for_merge_df = new_records_df.select(
    "appropriation_key",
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

merge_condition = " AND ".join(
    [f"tgt.{c} <=> src.{c}" for c in business_key]
)

update_columns = [
    c for c in source_df.columns
    if c not in business_key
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
                c: f"src.{c}"
                for c in update_columns
            },
            "last_update_time": "src.last_update_time"
        }
    )
    .whenNotMatchedInsert(
        values={
            "appropriation_key": "src.appropriation_key",
            **{
                c: f"src.{c}"
                for c in source_df.columns
            }
        }
    )
    .execute()
)

print("SCD Type 1 load completed for fact_appropriation.")

# COMMAND ----------

# DBTITLE 1,Validation
count = spark.table(TABLE_NAME_FULL_SILVER).count()

print(f"Count: {count}")

# COMMAND ----------

# DBTITLE 1,Validation
count = spark.table(TABLE_NAME_FULL_GOLD).count()

print(f"Count: {count}")

# COMMAND ----------

# DBTITLE 1,Validation
df = spark.table(TABLE_NAME_FULL_SILVER)

df.show(truncate=False)

# COMMAND ----------

# DBTITLE 1,Validation
df = spark.table(TABLE_NAME_FULL_GOLD)

df.show(truncate=False)

# COMMAND ----------

# DBTITLE 1,VALIDATION to find missing in Gold
from pyspark.sql import functions as F

silver_df = spark.table(TABLE_NAME_FULL_SILVER)
gold_df = spark.table(TABLE_NAME_FULL_GOLD)

# Convert Silver date_comptable to DATE format
silver_df = silver_df.withColumn(
    "account_date",
    F.to_date(F.col("date_comptable").cast("string"), "yyyyMMdd")
)

# Records present in Silver but missing in Gold
missing_in_gold_df = silver_df.join(
    gold_df,
    (
        (silver_df["sap_profit_center"] == gold_df["station_code"]) &
        (silver_df["site_name"] == gold_df["site_name"]) &
        (silver_df["account_date"] == gold_df["account_date"]) &
        (silver_df["category"] == gold_df["category"])
    ),
    how="left_anti"
)

display(missing_in_gold_df)

print("Records in Silver:", silver_df.count())
print("Records in Gold:", gold_df.count())
print("Records missing in Gold:", missing_in_gold_df.count())

