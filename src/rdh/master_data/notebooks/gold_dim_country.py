# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC
# MAGIC | Silver Source Column | Gold Target Column | Transformation / Logic |
# MAGIC |----------------------|--------------------|------------------------|
# MAGIC | `iso_alpha2` | `country_alpha_code` | `UPPER(TRIM())` |
# MAGIC | `country_name` | `country_name` | `TRIM()` |
# MAGIC | — | `country_key` | Sequential surrogate key (`INT`) |
# MAGIC | — | `last_update_time` | Current load date (`DATE`); use `LOAD_DATE_VALUE` |

# COMMAND ----------

# DBTITLE 1,Import Statements
from delta.tables import DeltaTable
from datetime import date
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# DBTITLE 1,Create widgets for parameters
dbutils.widgets.text("catalog_name","new_mobilities_and_marketing")
dbutils.widgets.text("silver_schema_name","ba_retaildatahub__d__silver")
dbutils.widgets.text("gold_schema_name","ba_retaildatahub__d__gold")
dbutils.widgets.text("table_name","dim_country")
dbutils.widgets.text("silver_table_name","ods_affiliates")
current_date = date.today().isoformat()
dbutils.widgets.text("last_update_time", current_date)


# COMMAND ----------

# DBTITLE 1,Get values from widgets
CATALOG = dbutils.widgets.get("catalog_name")
SILVER_SCHEMA = dbutils.widgets.get("silver_schema_name")
GOLD_SCHEMA = dbutils.widgets.get("gold_schema_name")
TABLE_NAME = dbutils.widgets.get("table_name")
SILVER_TABLE_NAME = dbutils.widgets.get("silver_table_name")
RUN_DATE_PARAM = dbutils.widgets.get("last_update_time").strip()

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

# DBTITLE 1,UPSERT LOGIC  - SCD Type 1

source_df = (
    spark.table(TABLE_NAME_FULL_SILVER)
    .select(
        F.trim(F.col("country_name")).alias("country_name"),
        F.upper(F.trim(F.col("iso_alpha2"))).alias("country_alpha_code")
    )
    .filter(
        F.col("country_alpha_code").isNotNull()
        & (F.col("country_alpha_code") != "")
    )
    .dropDuplicates(["country_alpha_code"])
)

target_df = spark.table(TABLE_NAME_FULL_GOLD)

max_key = (
    target_df.agg(F.coalesce(F.max("country_key"), F.lit(0)).alias("max_key"))
    .first()["max_key"]
)

# Identify only new country records
new_records_df = (
    source_df.join(
        target_df.select("country_alpha_code"),
        on="country_alpha_code",
        how="left_anti"
    )
    .withColumn(
        "country_key",
        (
            F.row_number().over(Window.orderBy("country_alpha_code"))
            + F.lit(max_key)
        ).cast("int")
    )
)

# Combine existing source records and new records.
# Existing keys are not needed in the source for matched updates.
upsert_source_df = (
    source_df.alias("src")
    .join(
        target_df.select("country_alpha_code"),
        on="country_alpha_code",
        how="inner"
    )
    .withColumn("country_key", F.lit(None).cast("int"))
    .select("country_key", "country_alpha_code", "country_name")
    .unionByName(
        new_records_df.select(
            "country_key", "country_alpha_code", "country_name"
        )
    )
)

target_delta = DeltaTable.forName(spark, TABLE_NAME_FULL_GOLD)

(
    target_delta.alias("tgt")
    .merge(
        upsert_source_df.alias("src"),
        "tgt.country_alpha_code = src.country_alpha_code"
    )
    .whenMatchedUpdate(set={
        "country_name": "src.country_name",
        "last_update_time": LOAD_DATE_VALUE
    })
    .whenNotMatchedInsert(values={
        "country_key": "src.country_key",
        "country_alpha_code": "src.country_alpha_code",
        "country_name": "src.country_name",
        "last_update_time": LOAD_DATE_VALUE
    })
    .execute()
)

# COMMAND ----------

# DBTITLE 1,COUNT VERIFICATION SILVER
count = spark.table(TABLE_NAME_FULL_SILVER).count()

print(f"Count: {count}")

# COMMAND ----------

# DBTITLE 1,COUNT VERIFICATION GOLD
count = spark.table(TABLE_NAME_FULL_GOLD).count()

print(f"Count: {count}")

# COMMAND ----------

# DBTITLE 1,DATA VALIDATION GOLD
df = spark.table(TABLE_NAME_FULL_GOLD)

df.show(truncate=False)

# COMMAND ----------

# DBTITLE 1,DATA VALIDATION SILVER
df = spark.table(TABLE_NAME_FULL_SILVER)

df.show(truncate=False)
