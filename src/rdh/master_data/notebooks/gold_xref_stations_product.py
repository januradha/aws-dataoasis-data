# Databricks notebook source
# MAGIC %md
# MAGIC # RDH Gold - xref_stations_product
# MAGIC
# MAGIC Creates the relationship between a station and the Global Level-5
# MAGIC product segments observed in transaction data.
# MAGIC
# MAGIC Sources:
# MAGIC - BBL transactions + article master + BBL segmentation
# MAGIC - OASIS transactions + article master + OASIS segmentation
# MAGIC
# MAGIC Business key:
# MAGIC - station_code
# MAGIC - product_level5_code
# MAGIC
# MAGIC Audit:
# MAGIC - last_update_date
# MAGIC
# MAGIC This table does NOT maintain SCD2 history.

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

# COMMAND ----------

# Widgets

dbutils.widgets.text(
    "SOURCE_CATALOG",
    "new_mobilities_and_marketing"
)

dbutils.widgets.text(
    "SOURCE_SCHEMA",
    "ba_retaildatahub__d__silver"
)

dbutils.widgets.text(
    "TARGET_CATALOG",
    "new_mobilities_and_marketing"
)

dbutils.widgets.text(
    "TARGET_SCHEMA",
    "ba_retaildatahub__d__gold"
)

# COMMAND ----------

SOURCE_CATALOG = dbutils.widgets.get("SOURCE_CATALOG")
SOURCE_SCHEMA = dbutils.widgets.get("SOURCE_SCHEMA")

TARGET_CATALOG = dbutils.widgets.get("TARGET_CATALOG")
TARGET_SCHEMA = dbutils.widgets.get("TARGET_SCHEMA")

TARGET_TABLE = "xref_stations_product"

SOURCE_FQN = f"`{SOURCE_CATALOG}`.`{SOURCE_SCHEMA}`"
TARGET_FQN = (
    f"`{TARGET_CATALOG}`."
    f"`{TARGET_SCHEMA}`."
    f"`{TARGET_TABLE}`"
)

print(f"Source schema : {SOURCE_FQN}")
print(f"Target table  : {TARGET_FQN}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Build BBL Station → Global Product Level 5 relationship

# COMMAND ----------

bbl_df = spark.sql(f"""
SELECT DISTINCT
    bl.CD_STATIONSAP AS station_code,
    gs.gn5 AS product_level5_code

FROM {SOURCE_FQN}.bbl_ligneticket bl

LEFT JOIN {SOURCE_FQN}.bbl_articles ba
    ON ba.CD_ARTICLEINT = bl.CD_ARTICLEINT

LEFT JOIN {SOURCE_FQN}.dim_product_bbl_segmentation bbl
    ON bbl.bn6 = ba.CD_SEGMENTPRD

LEFT JOIN {SOURCE_FQN}.dim_product_global_segmentation gs
    ON gs.gn5 = bbl.gn5

WHERE bl.CD_STATIONSAP IS NOT NULL
  AND gs.gn5 IS NOT NULL
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Build OASIS Station → Global Product Level 5 relationship

# COMMAND ----------

oasis_df = spark.sql(f"""
SELECT DISTINCT
    poi.poicodesap AS station_code,
    gs.gn5 AS product_level5_code

FROM {SOURCE_FQN}.transactions tr

INNER JOIN {SOURCE_FQN}.transactionheader tr_h
    ON tr_h.transactionid = tr.transactionid

LEFT JOIN {SOURCE_FQN}.poireferentiel poi
    ON tr_h.poicodentt = poi.poicodentt

LEFT JOIN {SOURCE_FQN}.article ba
    ON ba.reference = tr.reference

LEFT JOIN {SOURCE_FQN}.dim_product_oasis_segmentation oa
    ON oa.ON3 = ba.subfamilycode

LEFT JOIN {SOURCE_FQN}.dim_product_global_segmentation gs
    ON gs.gn5 = oa.gn5

WHERE poi.poicodesap IS NOT NULL
  AND gs.gn5 IS NOT NULL
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Combine BBL and OASIS
# MAGIC
# MAGIC The final DISTINCT is important because the same Station + GN5
# MAGIC relationship may potentially be observed from more than one source.

# COMMAND ----------

source_df = (
    bbl_df
    .unionByName(oasis_df)
    .select(
        F.trim(F.col("station_code")).alias("station_code"),
        F.trim(F.col("product_level5_code")).alias(
            "product_level5_code"
        )
    )
    .filter(
        F.col("station_code").isNotNull()
        & F.col("product_level5_code").isNotNull()
    )
    .dropDuplicates(
        ["station_code", "product_level5_code"]
    )
    .withColumn(
        "last_update_date",
        F.current_date()
    )
)

# COMMAND ----------

# 3A. Enforce dim_stations as the parent station universe.
# Transaction sources establish the Station -> Product L5 relationship, but only
# station codes represented by the active Gold station dimension are loaded.

DIM_STATIONS_FQN = f"`{TARGET_CATALOG}`.`{TARGET_SCHEMA}`.`dim_stations`"

# Keep the canonical station_code from dim_stations for Gold storage.
# Use a separate normalized key only for source-to-parent matching.
active_stations_df = (
    spark.table(DIM_STATIONS_FQN)
    .filter(F.col("is_active") == True)
    .select(
        F.col("station_code").alias("_canonical_station_code"),
        F.upper(F.trim(F.col("station_code"))).alias("_station_code_norm")
    )
    .filter(F.col("_station_code_norm").isNotNull())
    .dropDuplicates(["_station_code_norm"])
)

source_df = (
    source_df
    .withColumn(
        "_station_code_norm",
        F.upper(F.trim(F.col("station_code")))
    )
    .join(
        active_stations_df,
        "_station_code_norm",
        "inner"
    )
    .select(
        F.col("_canonical_station_code").alias("station_code"),
        F.col("product_level5_code"),
        F.col("last_update_date")
    )
    .dropDuplicates(["station_code", "product_level5_code"])
)

# Diagnostic only: relationships observed in transactions but rejected because the
# station does not exist in active dim_stations.
transaction_station_codes = (
    bbl_df.select(F.upper(F.trim(F.col("station_code"))).alias("_station_code_norm"))
    .unionByName(oasis_df.select(F.upper(F.trim(F.col("station_code"))).alias("_station_code_norm")))
    .filter(F.col("_station_code_norm").isNotNull()).distinct()
)
missing_parent_stations = (
    transaction_station_codes
    .join(active_stations_df.select("_station_code_norm"), "_station_code_norm", "left_anti")
    .withColumnRenamed("_station_code_norm", "station_code")
)
if missing_parent_stations.limit(1).count() > 0:
    print("WARNING: Transaction station codes excluded because they are not present in active dim_stations:")
    display(missing_parent_stations)

# COMMAND ----------

# Validate product Level-5 parent values against the Gold product segmentation dimension.
DIM_PRODUCT_SEG_FQN = f"`{TARGET_CATALOG}`.`{TARGET_SCHEMA}`.`dim_product_segmentation`"
valid_product_l5 = (
    spark.table(DIM_PRODUCT_SEG_FQN)
    .select(F.trim(F.col("product_level5_code")).alias("product_level5_code"))
    .filter(F.col("product_level5_code").isNotNull())
    .distinct()
)

invalid_product_l5 = (
    source_df.select("product_level5_code").distinct()
    .join(valid_product_l5, "product_level5_code", "left_anti")
)
if invalid_product_l5.limit(1).count() > 0:
    display(invalid_product_l5)
    raise ValueError(
        "Station-product source contains product_level5_code values not present in dim_product_segmentation."
    )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Source validation

# COMMAND ----------

duplicate_count = (
    source_df
    .groupBy(
        "station_code",
        "product_level5_code"
    )
    .count()
    .filter(F.col("count") > 1)
    .count()
)

if duplicate_count > 0:
    raise ValueError(
        f"Source contains {duplicate_count} duplicate "
        "Station + Product Level-5 relationships."
    )

null_key_count = (
    source_df
    .filter(
        F.col("station_code").isNull()
        | F.col("product_level5_code").isNull()
    )
    .count()
)

if null_key_count > 0:
    raise ValueError(
        f"Source contains {null_key_count} records "
        "with null business keys."
    )

source_count = source_df.count()

print(
    f"Validated {source_count} unique "
    "Station + Product Level-5 relationships."
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Identify new relationships
# MAGIC
# MAGIC Surrogate keys are generated only for relationships that do not
# MAGIC already exist in the Gold table.
# MAGIC
# MAGIC Existing relationships retain their station_product_key.

# COMMAND ----------

target_df = spark.table(TARGET_FQN)

existing_keys_df = (
    target_df
    .select(
        "station_product_key",
        "station_code",
        "product_level5_code"
    )
)

new_relationships_df = (
    source_df.alias("src")
    .join(
        existing_keys_df.alias("tgt"),
        (
            F.col("src.station_code")
            == F.col("tgt.station_code")
        )
        &
        (
            F.col("src.product_level5_code")
            == F.col("tgt.product_level5_code")
        ),
        "left_anti"
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Generate surrogate keys for new relationships

# COMMAND ----------

max_key = (
    target_df
    .agg(
        F.coalesce(
            F.max("station_product_key"),
            F.lit(0)
        ).alias("max_key")
    )
    .first()["max_key"]
)

# Deterministic ordering for surrogate key allocation
window_spec = (
    __import__("pyspark.sql.window", fromlist=["Window"])
    .Window
    .orderBy(
        "station_code",
        "product_level5_code"
    )
)

new_relationships_df = (
    new_relationships_df
    .withColumn(
        "station_product_key",
        (
            F.row_number().over(window_spec)
            + F.lit(max_key)
        ).cast("int")
    )
    .select(
        "station_product_key",
        "station_code",
        "product_level5_code",
        "last_update_date"
    )
)

# COMMAND ----------

new_count = new_relationships_df.count()

print(f"New relationships to insert: {new_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Prepare MERGE source
# MAGIC
# MAGIC Existing relationships:
# MAGIC - retain station_product_key
# MAGIC - update last_update_date
# MAGIC
# MAGIC New relationships:
# MAGIC - receive a new station_product_key
# MAGIC - are inserted

# COMMAND ----------

existing_relationships_df = (
    source_df.alias("src")
    .join(
        existing_keys_df.alias("tgt"),
        (
            F.col("src.station_code")
            == F.col("tgt.station_code")
        )
        &
        (
            F.col("src.product_level5_code")
            == F.col("tgt.product_level5_code")
        ),
        "inner"
    )
    .select(
        F.col("tgt.station_product_key")
            .alias("station_product_key"),
        F.col("src.station_code")
            .alias("station_code"),
        F.col("src.product_level5_code")
            .alias("product_level5_code"),
        F.col("src.last_update_date")
            .alias("last_update_date")
    )
)

merge_source_df = (
    existing_relationships_df
    .unionByName(new_relationships_df)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. MERGE into Gold

# COMMAND ----------

target_delta = DeltaTable.forName(
    spark,
    f"{TARGET_CATALOG}.{TARGET_SCHEMA}.{TARGET_TABLE}"
)

(
    target_delta.alias("tgt")
    .merge(
        merge_source_df.alias("src"),
        """
        tgt.station_code = src.station_code
        AND
        tgt.product_level5_code = src.product_level5_code
        """
    )
    .whenMatchedUpdate(
        set={
            "last_update_date":
                "src.last_update_date"
        }
    )
    .whenNotMatchedInsert(
        values={
            "station_product_key":
                "src.station_product_key",

            "station_code":
                "src.station_code",

            "product_level5_code":
                "src.product_level5_code",

            "last_update_date":
                "src.last_update_date"
        }
    )
    .execute()
)

# COMMAND ----------

print(
    f"""
xref_stations_product load completed successfully.

Source relationships : {source_count}
New relationships    : {new_count}
Target                : {TARGET_FQN}
"""
)
