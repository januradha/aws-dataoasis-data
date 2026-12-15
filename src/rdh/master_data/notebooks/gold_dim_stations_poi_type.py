# Databricks notebook source
# DBTITLE 1,Widgets and configuration
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

dbutils.widgets.text("catalog_name", "new_mobilities_and_marketing", "Catalog")
dbutils.widgets.text("silver_schema_name", "ba_retaildatahub__d__silver", "Silver schema")
dbutils.widgets.text("gold_schema_name", "ba_retaildatahub__d__gold", "Gold schema")
dbutils.widgets.text("target_table_name", "dim_stations_poi_type", "Target table")
dbutils.widgets.text("dim_stations_table_name", "dim_stations", "Gold dim_stations table")
dbutils.widgets.text("poi_details_table_name", "poi_details", "POI Details table")
dbutils.widgets.text("load_date", "", "Load date YYYY-MM-DD (blank = current_date)")

CATALOG = dbutils.widgets.get("catalog_name").strip()
SILVER_SCHEMA = dbutils.widgets.get("silver_schema_name").strip()
GOLD_SCHEMA = dbutils.widgets.get("gold_schema_name").strip()
TARGET_TABLE = dbutils.widgets.get("target_table_name").strip()
DIM_STATIONS_TABLE = dbutils.widgets.get("dim_stations_table_name").strip()
POI_DETAILS_TABLE = dbutils.widgets.get("poi_details_table_name").strip()
LOAD_DATE_PARAM = dbutils.widgets.get("load_date").strip()

silver = f"{CATALOG}.{SILVER_SCHEMA}"
gold   = f"{CATALOG}.{GOLD_SCHEMA}"

stations_tbl = f"{gold}.{DIM_STATIONS_TABLE}"
poi_tbl      = f"{silver}.{POI_DETAILS_TABLE}"
target_tbl   = f"{gold}.{TARGET_TABLE}"

if LOAD_DATE_PARAM:
    LOAD_DATE_VALUE = spark.sql(
        f"SELECT to_date('{LOAD_DATE_PARAM}', 'yyyy-MM-dd') AS d"
    ).first()["d"]
    if LOAD_DATE_VALUE is None:
        raise ValueError(f"Invalid load_date: {LOAD_DATE_PARAM}. Expected YYYY-MM-DD.")
else:
    LOAD_DATE_VALUE = spark.sql("SELECT current_date() AS d").first()["d"]

print(f"Target: {target_tbl}")
print(f"Load date: {LOAD_DATE_VALUE}")

# COMMAND ----------

# Validate actual columns required by the approved mapping

required_poi_columns = {
    "location_id",
    "type",
    "current_business_opening_status_label"
}

poi_columns = set(spark.table(poi_tbl).columns)

missing = sorted(required_poi_columns - poi_columns)

if missing:
    raise ValueError(
        f"poi_details missing required columns: {missing}"
    )

# COMMAND ----------

# Stage source
# dim_stations is the parent station universe. POI Details only supplies POI attributes.
# Keep every active Gold station that has a valid POI type in poi_details.

stations = (
    spark.table(stations_tbl)
    .filter(F.col("is_active") == True)
    .select(
        F.trim(F.col("station_code")).alias("station_code"),
        F.upper(F.trim(F.col("station_code"))).alias("_station_code_norm")
    )
    .filter(F.col("station_code").isNotNull())
    .dropDuplicates(["_station_code_norm"])
)

poi_raw = spark.table(poi_tbl)

# A station can have repeated POI records. For the same station + POI type, retain the
# latest record so that different historical statuses do not create duplicate SCD input.
mod_col = next((c for c in ["Date_modification", "date_modification", "last_updated_date"] if c in poi_raw.columns), None)

poi_base = (
    poi_raw
    .select(
        F.trim(F.col("location_id")).alias("location_id"),
        F.upper(F.trim(F.col("location_id"))).alias("_location_id_norm"),
        F.when(F.trim(F.col("type").cast("string")) != "", F.trim(F.col("type").cast("string"))).alias("poi_type"),
        F.when(F.trim(F.col("current_business_opening_status_label").cast("string")) != "",
               F.trim(F.col("current_business_opening_status_label").cast("string"))).alias("poi_status"),
        *([F.col(mod_col).alias("_mod_ts")] if mod_col else [])
    )
    .filter(F.col("location_id").isNotNull())
)

if mod_col:
    w = Window.partitionBy("_location_id_norm", "poi_type").orderBy(F.col("_mod_ts").desc_nulls_last())
    poi = poi_base.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn", "_mod_ts")
else:
    # If no modification timestamp exists, fail when the same natural key has conflicting statuses.
    conflicts = (poi_base.groupBy("location_id", "poi_type").agg(F.countDistinct("poi_status").alias("status_count"))
                 .filter(F.col("status_count") > 1))
    if conflicts.limit(1).count() > 0:
        display(conflicts)
        raise ValueError("poi_details contains conflicting statuses for location_id + type and no supported modification timestamp.")
    poi = poi_base.dropDuplicates(["location_id", "poi_type", "poi_status"])

df_staged = (
    stations.alias("ss")
    .join(poi.alias("poi"), F.col("ss._station_code_norm") == F.col("poi._location_id_norm"), "inner")
    .select(
        F.col("ss.station_code"),
        F.col("poi.poi_type"),
        F.col("poi.poi_status"),
        F.lit("POI_FINDER").alias("data_source")
    )
    .filter(F.col("poi_type").isNotNull())
    .dropDuplicates(["station_code", "poi_type"])
)

# Diagnostics: these are active dim_stations rows present in POI but without a usable POI type.
# They cannot legitimately create a dim_stations_poi_type row until POI type is populated.
poi_without_type = (
    stations.alias("ss")
    .join(poi.alias("p"), F.col("ss._station_code_norm") == F.col("p._location_id_norm"), "inner")
    .filter(F.col("p.poi_type").isNull())
    .select(F.col("ss.station_code")).distinct()
)
if poi_without_type.limit(1).count() > 0:
    print("WARNING: Active dim_stations records exist in poi_details but have NULL/blank POI type:")
    display(poi_without_type)

# Referential validation: staged child rows must always exist in active dim_stations.
orphan_rows = df_staged.join(stations.select("station_code"), "station_code", "left_anti")
if orphan_rows.limit(1).count() > 0:
    display(orphan_rows)
    raise ValueError("dim_stations_poi_type staging contains station_code values not present in active dim_stations.")

display(df_staged)

# COMMAND ----------

# Current active target

target = DeltaTable.forName(spark, target_tbl)

active_target = (
    spark.table(target_tbl)
    .filter(F.col("is_active") == True)
)

# Validate existing target before SCD2 comparison.
existing_active_duplicates = (
    active_target
    .groupBy("station_code", "poi_type")
    .count()
    .filter(F.col("count") > 1)
)
if existing_active_duplicates.limit(1).count() > 0:
    display(existing_active_duplicates)
    raise ValueError(
        "dim_stations_poi_type already contains multiple active rows for station_code + poi_type."
    )

# Natural relationship:
# station_code + poi_type
#
# poi_status is the tracked SCD2 attribute.

comparison = (
    df_staged.alias("s")
    .join(
        active_target.alias("t"),
        (
            (F.col("s.station_code") ==
             F.col("t.station_code"))
            &
            F.col("s.poi_type").eqNullSafe(
                F.col("t.poi_type")
            )
        ),
        "left"
    )
    .select(
        F.col("s.*"),

        F.col("t.station_poi_key")
         .alias("_existing_key"),

        F.col("t.poi_status")
         .alias("_old_poi_status"),

        F.col("t.effective_from_date")
         .alias("_old_effective_from_date")
    )
)

# COMMAND ----------

# Identify changes

comparison = comparison.withColumn(
    "_changed",
    F.col("_existing_key").isNotNull()
    &
    ~F.col("poi_status").eqNullSafe(
        F.col("_old_poi_status")
    )
)

new_rows = comparison.filter(
    F.col("_existing_key").isNull()
)

same_day_changes = comparison.filter(
    F.col("_changed")
    &
    (
        F.col("_old_effective_from_date")
        == F.lit(LOAD_DATE_VALUE).cast("date")
    )
)

later_changes = comparison.filter(
    F.col("_changed")
    &
    (
        F.col("_old_effective_from_date")
        < F.lit(LOAD_DATE_VALUE).cast("date")
    )
)

# COMMAND ----------

# Same-day rerun:
# update existing version instead of creating another SCD version

same_day_updates = (
    same_day_changes
    .select(
        F.col("_existing_key")
         .alias("station_poi_key"),

        "poi_status",
        "data_source"
    )
)

if same_day_updates.limit(1).count() > 0:

    (
        target.alias("t")
        .merge(
            same_day_updates.alias("s"),
            "t.station_poi_key = s.station_poi_key"
        )
        .whenMatchedUpdate(
            set={
                "poi_status": F.col("s.poi_status"),
                "data_source": F.col("s.data_source")
            }
        )
        .execute()
    )

# COMMAND ----------

# Later-day changes:
# expire old active record

later_keys = (
    later_changes
    .select(
        F.col("_existing_key")
         .alias("station_poi_key")
    )
)

if later_keys.limit(1).count() > 0:

    (
        target.alias("t")
        .merge(
            later_keys.alias("s"),
            "t.station_poi_key = s.station_poi_key"
        )
        .whenMatchedUpdate(
            set={
                "effective_to_date":
                    F.date_sub(F.lit(LOAD_DATE_VALUE).cast("date"), 1),

                "is_active":
                    F.lit(False)
            }
        )
        .execute()
    )

# COMMAND ----------

# New rows + new SCD versions

to_insert = (
    new_rows.select(
        "station_code",
        "poi_type",
        "poi_status",
        "data_source"
    )
    .unionByName(
        later_changes.select(
            "station_code",
            "poi_type",
            "poi_status",
            "data_source"
        )
    )
    .dropDuplicates([
        "station_code",
        "poi_type"
    ])
)

# COMMAND ----------

# Generate controlled sequential surrogate keys

if to_insert.limit(1).count() > 0:

    max_key = (
        spark.table(target_tbl)
        .agg(
            F.coalesce(
                F.max("station_poi_key"),
                F.lit(0)
            ).alias("max_key")
        )
        .first()["max_key"]
    )

    key_window = Window.orderBy(
        "station_code",
        "poi_type"
    )

    inserts = (
        to_insert
        .withColumn(
            "station_poi_key",
            (
                F.row_number().over(key_window)
                + F.lit(max_key)
            ).cast("int")
        )
        .withColumn(
            "effective_from_date",
            F.lit(LOAD_DATE_VALUE).cast("date")
        )
        .withColumn(
            "effective_to_date",
            F.lit(None).cast("date")
        )
        .withColumn(
            "is_active",
            F.lit(True)
        )
        .select(
            "station_poi_key",
            "station_code",
            "poi_type",
            "poi_status",
            "data_source",
            "effective_from_date",
            "effective_to_date",
            "is_active"
        )
    )

    (
        inserts
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(target_tbl)
    )

# COMMAND ----------

# Validation

df_gold = spark.table(target_tbl)

duplicate_active = (
    df_gold
    .filter(F.col("is_active") == True)
    .groupBy(
        "station_code",
        "poi_type"
    )
    .count()
    .filter(F.col("count") > 1)
)

if duplicate_active.limit(1).count() > 0:
    display(duplicate_active)

    raise ValueError(
        "Multiple active records found for "
        "station_code + poi_type."
    )

print("dim_stations_poi_type completed successfully.")

display(
    df_gold
    .filter(F.col("is_active") == True)
    .orderBy(
        "station_code",
        "poi_type"
    )
)
