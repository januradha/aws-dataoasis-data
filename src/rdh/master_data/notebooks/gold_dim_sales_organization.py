# Databricks notebook source
# DBTITLE 1,Create Widgets for parameters
dbutils.widgets.text("catalog_name","new_mobilities_and_marketing")
dbutils.widgets.text("silver_schema_name","ba_retaildatahub__d__silver")
dbutils.widgets.text("gold_schema_name","ba_retaildatahub__d__gold")
dbutils.widgets.text("sda_source_table","sda_stations")
dbutils.widgets.text("coco_source_table","coco_stations")
dbutils.widgets.text("codo_source_table","codo_stations")
dbutils.widgets.text("bbl_source_table","bbl_stations")
dbutils.widgets.text("poi_details_table","poi_finder_details")
dbutils.widgets.text("target_table","dim_sales_organization")

# COMMAND ----------

# DBTITLE 1,Retrieve values from widgets
CATALOG = dbutils.widgets.get("catalog_name")
SILVER_SCHEMA = dbutils.widgets.get("silver_schema_name")
GOLD_SCHEMA = dbutils.widgets.get("gold_schema_name")
SDA_SOURCE_TABLE = dbutils.widgets.get("sda_source_table")
COCO_SOURCE_TABLE = dbutils.widgets.get("coco_source_table")
CODO_SOURCE_TABLE = dbutils.widgets.get("codo_source_table")
BBL_SOURCE_TABLE = dbutils.widgets.get("bbl_source_table")
POI_TABLE = dbutils.widgets.get("poi_details_table")
TARGET_TABLE = dbutils.widgets.get("target_table")

#Fully qualified table names 
sda_silver_table = f"{CATALOG}.{SILVER_SCHEMA}.{SDA_SOURCE_TABLE}"
coco_silver_table = f"{CATALOG}.{SILVER_SCHEMA}.{COCO_SOURCE_TABLE}"
codo_silver_table = f"{CATALOG}.{SILVER_SCHEMA}.{CODO_SOURCE_TABLE}"
bbl_silver_table = f"{CATALOG}.{SILVER_SCHEMA}.{BBL_SOURCE_TABLE}"
POI_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.{POI_TABLE}"
gold_table = f"{CATALOG}.{GOLD_SCHEMA}.{TARGET_TABLE}"
print("sda_silver_table: ",sda_silver_table)
print("coco_silver_table: ",coco_silver_table)
print("codo_silver_table: ",codo_silver_table)
print("bbl_silver_table: ",bbl_silver_table)
print("POI_TABLE: ",POI_TABLE)
print("gold_table: ",gold_table)

# COMMAND ----------

# DBTITLE 1,Import statements
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# COMMAND ----------

# DBTITLE 1,Read POI Finder table for station status
#Read poi type table 
poi_df = spark.table(POI_TABLE)

# Define ordering for station status: prefer non-"Permanently Closed" rows, then break ties alphabetically
status_order = F.when(F.col("current_business_opening_status_code") == "PERMANENTLY_CLOSED", 1) \
    .otherwise(0)

# Deduplicate by station_code, keeping the row with highest priority station status
w = Window.partitionBy("location_id").orderBy(status_order, F.col("current_business_opening_status_code"))
poi_df = poi_df.withColumn("rn", F.row_number().over(w)) \
    .filter(F.col("rn") == 1) \
    .drop("rn")

# display(poi_df)


# COMMAND ----------

# DBTITLE 1,SDA data processing
# Read from silver table
sda_silver_df = spark.table(sda_silver_table)

#join sda and poi data for is_active station status
sda_silver_df = sda_silver_df.join(poi_df, F.upper(sda_silver_df.sapcode) == F.upper(poi_df.location_id), "left")

# Build dim_sales_organization as per mapping
sda_df = (
    sda_silver_df
    .select(
        F.col("sapcode").alias("station_code").cast("string"),
        F.col("territorymanager").alias("territory_manager_name").cast("string")
    )
)

# sales_org_key is assigned during the SCD2 merge (cell 10) as max_key + row_number
sda_df = sda_df \
    .withColumn("sales_org_key", F.lit(None).cast("int"))\
    .withColumn("data_source", F.lit("SDA").cast("string"))\
    .withColumn("station_chief", F.lit(None).cast("string"))\
    .withColumn("territory_manager_code", F.lit(None).cast("string"))\
    .withColumn("region_manager_code", F.lit(None).cast("string"))\
    .withColumn("region_manager_name", F.lit(None).cast("string"))\
    .withColumn("shop_development_manager", F.lit(None).cast("string"))\
    .withColumn("commercial_director", F.lit(None).cast("string"))\
    .withColumn("affiliate_manager", F.lit(None).cast("string"))\
    .withColumn("effective_from_date", F.current_date())\
    .withColumn("effective_to_date", F.lit(None).cast("date"))\
    .withColumn("is_active", F.lit(True).cast("boolean"))

# display(sda_df)


# COMMAND ----------

# DBTITLE 1,COCO data processing
# Read from silver table
coco_silver_df = spark.table(coco_silver_table)

#join coco and poi data for is_active station status
coco_silver_df = coco_silver_df.join(poi_df, F.upper(coco_silver_df.stationcode) == F.upper(poi_df.location_id), "left")

#drop duplicate station_code from bbl_stations if any based on date_modification
bbl_df = spark.table(bbl_silver_table)
w = Window.partitionBy("CD_STATIONSAP").orderBy(F.col("date_modification").desc())
bbl_df = bbl_df.withColumn("rn", F.row_number().over(w)).filter(F.col("rn") == 1)

#join coco and bbl table 
coco_df = coco_silver_df.join(bbl_df, F.upper(coco_silver_df.stationcode) == F.upper(bbl_df.CD_STATIONSAP), "left")

# Build dim_sales_organization as per mapping
coco_df = (
    coco_df
    .select(
        F.col("stationcode").alias("station_code").cast("string"),
        F.col("CD_DC").alias("territory_manager_code").cast("string"),
        F.col("NM_DC").alias("territory_manager_name").cast("string"),
        F.col("rCD_CVR").alias("region_manager_code").cast("string"),
        F.col("rNM_CVR").alias("region_manager_name").cast("string")
    )
)

# sales_org_key is assigned during the SCD2 merge (cell 10) as max_key + row_number
coco_df = coco_df \
    .withColumn("sales_org_key", F.lit(None).cast("int"))\
    .withColumn("data_source", F.lit("COCO").cast("string"))\
    .withColumn("station_chief", F.lit(None).cast("string"))\
    .withColumn("shop_development_manager", F.lit(None).cast("string"))\
    .withColumn("commercial_director", F.lit(None).cast("string"))\
    .withColumn("affiliate_manager", F.lit(None).cast("string"))\
    .withColumn("effective_from_date", F.current_date())\
    .withColumn("effective_to_date", F.lit(None).cast("date"))\
    .withColumn("is_active", F.lit(True).cast("boolean"))

# display(coco_df)


# COMMAND ----------

# DBTITLE 1,CODO data processing

from pyspark.sql.window import Window

# Read from silver table
codo_silver_df = spark.table(codo_silver_table)

#join codo and poi data for is_active station status
codo_silver_df = codo_silver_df.join(poi_df, F.upper(codo_silver_df.code_implant) == F.upper(poi_df.location_id), "left")


#join coco and bbl table 
codo_df = codo_silver_df.join(bbl_df, F.upper(codo_silver_df.code_implant) == F.upper(bbl_df.CD_STATIONSAP), "left")

# Build dim_sales_organization as per mapping
codo_df = (
    codo_df
    .select(
        F.col("code_implant").alias("station_code").cast("string"),
        F.col("CD_DC").alias("territory_manager_code").cast("string"),
        F.col("NM_DC").alias("territory_manager_name").cast("string"),
        F.col("rCD_CVR").alias("region_manager_code").cast("string"),
        F.col("rNM_CVR").alias("region_manager_name").cast("string"),
        F.col("shop_development_manager").alias("shop_development_manager").cast("string")
    )
)

# Generate surrogate key (sales_org_key) using monotonically_increasing_id
# add housekeeping fields
codo_df = codo_df \
    .withColumn("sales_org_key", (F.monotonically_increasing_id() + 1).cast("int"))\
    .withColumn("data_source", F.lit("CODO").cast("string"))\
    .withColumn("station_chief", F.lit(None).cast("string"))\
    .withColumn("commercial_director", F.lit(None).cast("string"))\
    .withColumn("affiliate_manager", F.lit(None).cast("string"))\
    .withColumn("effective_from_date", F.current_date())\
    .withColumn("effective_to_date", F.lit(None).cast("date"))\
    .withColumn("is_active", F.lit(True).cast("boolean"))

# display(codo_df)


# COMMAND ----------

# DBTITLE 1,Combine data from all input sources
final_df = sda_df.unionByName(codo_df)
final_df = final_df.unionByName(coco_df)

# display(final_df)


# COMMAND ----------

# DBTITLE 1,Merge into gold table
# ======================== SCD Type 2 Merge ========================
# Staged-updates pattern using a NULL merge_key to separate
# "expire old" operations from "insert new version" operations.
#
# How it works:
#   1. All source rows get merge_key = station_code → matched rows with
#      attribute changes trigger an UPDATE to expire the old record.
#   2. Source rows that changed also appear with merge_key = NULL → since
#      NULL never matches, MERGE inserts them as new current versions.
#   3. Brand-new station_codes appear only with merge_key = station_code
#      → they don't match any target row, so MERGE inserts them directly.
# ==================================================================

target_table = DeltaTable.forName(spark, gold_table)

# Business attributes tracked for change detection
tracked_cols = [
    "station_chief", "territory_manager_code", "territory_manager_name",
    "region_manager_code", "region_manager_name", "shop_development_manager",
    "commercial_director", "affiliate_manager", "data_source", "is_active"
]

# Null-safe change condition: fires when ANY tracked attribute differs
change_condition = " OR ".join([f"NOT (s.{c} <=> t.{c})" for c in tracked_cols])

# ---- Part 1: Changed records with NULL merge_key (will be INSERTED as new versions) ----
current_target = target_table.toDF().filter(F.col("is_active") == True).alias("t")

new_versions = (
    final_df.alias("s")
    .join(current_target, F.col("s.station_code") == F.col("t.station_code"))
    .where(change_condition)
    .selectExpr("NULL as merge_key", "s.*")
)

# ---- Part 2: All source records with station_code as merge_key ----
all_source = final_df.selectExpr("station_code as merge_key", "*")

# ---- Combine into staged updates ----
staged_updates = new_versions.unionByName(all_source)

# Generate sequential surrogate keys (starting after current max)
max_key = target_table.toDF().agg(F.max("sales_org_key")).collect()[0][0] or 0
w = Window.orderBy("station_code")
staged_updates = staged_updates.withColumn(
    "sales_org_key",
    (F.lit(max_key) + F.row_number().over(w)).cast("int")
)

# ---- Execute SCD Type 2 MERGE ----
(
    target_table.alias("t")
    .merge(
        staged_updates.alias("s"),
        "t.station_code = s.merge_key AND t.effective_to_date IS NULL"
    )
    .whenMatchedUpdate(
        condition=change_condition,
        set={
            "effective_to_date": F.date_sub(F.current_date().cast("date"), 1),
            "is_active": "false"
        }
    )
    .whenNotMatchedInsert(
        values={
            "sales_org_key": "s.sales_org_key",
            "station_code": "s.station_code",
            "station_chief": "s.station_chief",
            "territory_manager_code": "s.territory_manager_code",
            "territory_manager_name": "s.territory_manager_name",
            "region_manager_code": "s.region_manager_code",
            "region_manager_name": "s.region_manager_name",
            "shop_development_manager": "s.shop_development_manager",
            "commercial_director": "s.commercial_director",
            "affiliate_manager": "s.affiliate_manager",
            "data_source": "s.data_source",
            "effective_from_date": "current_date()",
            "effective_to_date": "NULL",
            "is_active": "COALESCE(s.is_active, true)"
        }
    )
    .execute()
)

# ---- Summary ----
total = target_table.toDF().count()
current = target_table.toDF().filter("effective_to_date IS NULL").count()
historical = total - current
print(f"SCD Type 2 merge completed on: {gold_table}")
print(f"Total records: {total}  |  Current: {current}  |  Historical: {historical}")
