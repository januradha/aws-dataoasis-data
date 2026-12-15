# Databricks notebook source
# DBTITLE 1,Logic for columns
# MAGIC %md
# MAGIC | Target Column        | Data Type | Source                                                         |
# MAGIC |----------------------|-----------|---------------------------------------------------------------|
# MAGIC | `geo_key`            | `INT`     | Generated sequentially using `row_number()`                   |
# MAGIC | `zone`               | `STRING`  | `dim_stations.station_location_type` / `ods_affiliates.region` |
# MAGIC | `sub_zone`           | `STRING`  | `ods_affiliates.sub_region`                                    |
# MAGIC | `region_or_province` | `STRING`  | `ods_affiliates.french_short_name`                             |
# MAGIC | `city`               | `STRING`  | `dim_stations.street_address` / `ods_affiliates.nom_court_ne`  |
# MAGIC | `country_alpha_code` | `STRING`  | `ods_affiliates.iso_alpha2`                                    |
# MAGIC | `country`            | `STRING`  | `ods_affiliates.country_name`                                  |
# MAGIC | `last_update_time`   | `DATE`    | `LOAD_DATE_VALUE` for new records and changed existing records; preserve the existing value when no data changes |

# COMMAND ----------

# DBTITLE 1,Import Statements
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable
from datetime import date

# COMMAND ----------

# DBTITLE 1,Create widgets for parameters
dbutils.widgets.text("catalog_name","new_mobilities_and_marketing")
dbutils.widgets.text("silver_schema_name","ba_retaildatahub__d__silver")
dbutils.widgets.text("gold_schema_name","ba_retaildatahub__d__gold")
dbutils.widgets.text("table_name","dim_geography")
dbutils.widgets.text("silver_table_name","ods_affiliates")
dbutils.widgets.text("union_table_name","dim_stations")
current_date = date.today().isoformat()
dbutils.widgets.text("last_update_time", current_date)

# COMMAND ----------

# DBTITLE 1,Get values from widgets
CATALOG = dbutils.widgets.get("catalog_name")
SILVER_SCHEMA = dbutils.widgets.get("silver_schema_name")
GOLD_SCHEMA = dbutils.widgets.get("gold_schema_name")
TABLE_NAME = dbutils.widgets.get("table_name")
SILVER_TABLE_NAME = dbutils.widgets.get("silver_table_name")
UNION_TABLE_NAME = dbutils.widgets.get("union_table_name")
RUN_DATE_PARAM = dbutils.widgets.get("last_update_time").strip()

#Fully qualified name 
TABLE_NAME_FULL_SILVER = f"{CATALOG}.{SILVER_SCHEMA}.{SILVER_TABLE_NAME}"
TABLE_NAME_FULL_GOLD_FOR_UNION = f"{CATALOG}.{GOLD_SCHEMA}.{UNION_TABLE_NAME}"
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

# DBTITLE 1,ods_affiliates DESCRIBE
spark.table("new_mobilities_and_marketing.ba_retaildatahub__d__silver.ods_affiliates").columns

# COMMAND ----------

# DBTITLE 1,dim_stations DESCRIBE
spark.table("new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations").columns

# COMMAND ----------

# DBTITLE 1,UPSERT and UNION Logic - SCD Type 1

# ============================================================
# 1. Read dim_stations
# ============================================================

stations_df = (
    spark.table(TABLE_NAME_FULL_GOLD_FOR_UNION)
    .select(
        F.col("station_location_type").alias("zone"),
        F.lit(None).cast("string").alias("sub_zone"),
        F.lit(None).cast("string").alias("region_or_province"),
        F.col("street_address").alias("city"),
        F.upper(F.trim(F.col("country_alpha_code").cast("string")))
            .alias("country_alpha_code"),
        F.lit(None).cast("string").alias("country")
    )
)

# ============================================================
# 2. Read ods_affiliates
# ============================================================

affiliates_df = (
    spark.table(TABLE_NAME_FULL_SILVER)
    .select(
        F.trim(F.col("region")).alias("zone"),
        F.trim(F.col("sub_region")).alias("sub_zone"),
        F.trim(F.col("french_short_name")).alias("region_or_province"),
        F.trim(F.col("nom_court_ne")).alias("city"),
        F.upper(F.trim(F.col("iso_alpha2"))).alias("country_alpha_code"),
        F.trim(F.col("country_name")).alias("country")
    )
)

# ============================================================
# 3. UNION source records
# ============================================================

source_df = (
    stations_df
    .unionByName(affiliates_df)
    .filter(
        F.col("country_alpha_code").isNotNull()
        & (F.col("country_alpha_code") != "")
    )
    .dropDuplicates([
        "zone",
        "sub_zone",
        "region_or_province",
        "city",
        "country_alpha_code"
    ])
)

# ============================================================
# 4. Read existing target
# ============================================================

target_df = spark.table(TABLE_NAME_FULL_GOLD)

# ============================================================
# 5. Geography business key
# ============================================================

join_condition = (
    F.col("src.zone").eqNullSafe(F.col("tgt.zone"))
    & F.col("src.sub_zone").eqNullSafe(F.col("tgt.sub_zone"))
    & F.col("src.region_or_province").eqNullSafe(
        F.col("tgt.region_or_province")
    )
    & F.col("src.city").eqNullSafe(F.col("tgt.city"))
    & (
        F.col("src.country_alpha_code")
        == F.col("tgt.country_alpha_code")
    )
)

# ============================================================
# 6. Find maximum existing geo_key
# ============================================================

max_geo_key = (
    target_df
    .agg(F.coalesce(F.max("geo_key"), F.lit(0)).alias("max_key"))
    .first()["max_key"]
)

# ============================================================
# 7. Identify new geography records
# ============================================================

new_records_df = (
    source_df.alias("src")
    .join(
        target_df.alias("tgt"),
        join_condition,
        "left_anti"
    )
)

# ============================================================
# 8. Generate sequential geo_key for new records
# ============================================================

window_spec = Window.orderBy(
    "country_alpha_code",
    "zone",
    "sub_zone",
    "region_or_province",
    "city"
)

new_records_df = (
    new_records_df
    .withColumn(
        "geo_key",
        (
            F.row_number().over(window_spec) + F.lit(max_geo_key)
        ).cast("int")
    )
    .withColumn(
        "last_update_time",
        F.lit(LOAD_DATE_VALUE).cast("date")
    )
    .select(
        "geo_key",
        "zone",
        "sub_zone",
        "region_or_province",
        "city",
        "country_alpha_code",
        "country",
        "last_update_time"
    )
)

# ============================================================
# 9. Existing records
#    Preserve geo_key; last_update_time is updated only if
#    a geography attribute changes.
# ============================================================

existing_records_df = (
    source_df.alias("src")
    .join(
        target_df.alias("tgt"),
        join_condition,
        "inner"
    )
    .select(
        F.col("tgt.geo_key").alias("geo_key"),
        F.col("src.zone").alias("zone"),
        F.col("src.sub_zone").alias("sub_zone"),
        F.col("src.region_or_province").alias("region_or_province"),
        F.col("src.city").alias("city"),
        F.col("src.country_alpha_code").alias("country_alpha_code"),
        F.col("src.country").alias("country"),
        F.lit(None).cast("date").alias("last_update_time")
    )
)

# ============================================================
# 10. Build MERGE source
# ============================================================

merge_source_df = (
    existing_records_df
    .unionByName(new_records_df)
)

# ============================================================
# 11. Delta MERGE / SCD Type 1 UPSERT
# ============================================================

delta_target = DeltaTable.forName(
    spark,
    TABLE_NAME_FULL_GOLD
)

changed_condition = """
    NOT (
        tgt.zone <=> src.zone
        AND tgt.sub_zone <=> src.sub_zone
        AND tgt.region_or_province <=> src.region_or_province
        AND tgt.city <=> src.city
        AND tgt.country_alpha_code <=> src.country_alpha_code
        AND tgt.country <=> src.country
    )
"""

(
    delta_target.alias("tgt")
    .merge(
        merge_source_df.alias("src"),
        "tgt.geo_key = src.geo_key"
    )

    # Update existing records only when attributes change
    .whenMatchedUpdate(
        condition=changed_condition,
        set={
            "zone": "src.zone",
            "sub_zone": "src.sub_zone",
            "region_or_province": "src.region_or_province",
            "city": "src.city",
            "country_alpha_code": "src.country_alpha_code",
            "country": "src.country",
            "last_update_time": LOAD_DATE_VALUE
        }
    )

    # Insert new records
    .whenNotMatchedInsert(
        values={
            "geo_key": "src.geo_key",
            "zone": "src.zone",
            "sub_zone": "src.sub_zone",
            "region_or_province": "src.region_or_province",
            "city": "src.city",
            "country_alpha_code": "src.country_alpha_code",
            "country": "src.country",
            "last_update_time": "src.last_update_time"
        }
    )
    .execute()
)

print("dim_geography SCD Type 1 upsert completed.")

# COMMAND ----------

# DBTITLE 1,VALIDATION ADD VERIFICATION
count = spark.table(TABLE_NAME_FULL_GOLD).count()

print(f"Count: {count}")

# COMMAND ----------

# DBTITLE 1,VALIDATION ADD VERIFICATION
count = spark.table(TABLE_NAME_FULL_GOLD_FOR_UNION).count()

print(f"Count: {count}")

# COMMAND ----------

# DBTITLE 1,VALIDATION ADD VERIFICATION
count = spark.table(TABLE_NAME_FULL_SILVER).count()

print(f"Count: {count}")

# COMMAND ----------

# DBTITLE 1,DATA VALIDATION GOLD
df = spark.table(TABLE_NAME_FULL_GOLD)

df.show(truncate=False)

# COMMAND ----------

# DBTITLE 1,DATA VALIDATION DIM_STATION
df = spark.table(TABLE_NAME_FULL_GOLD_FOR_UNION)

df.show(truncate=False)

# COMMAND ----------

# DBTITLE 1,DATA VALIDATION SILVER
df = spark.table(TABLE_NAME_FULL_SILVER)

df.show(truncate=False)
