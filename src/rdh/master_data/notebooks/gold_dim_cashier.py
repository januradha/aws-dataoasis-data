# Databricks notebook source
# DBTITLE 1,Create widgets for parameters
dbutils.widgets.text("catalog_name","new_mobilities_and_marketing")
dbutils.widgets.text("silver_schema_name","ba_retaildatahub__d__silver")
dbutils.widgets.text("gold_schema_name","ba_retaildatahub__d__gold")
dbutils.widgets.text("bbl_source_table","bbl_tickets")
dbutils.widgets.text("oasis_source_table","oasis_cashier")
dbutils.widgets.text("target_table","dim_cashier")

# COMMAND ----------

# DBTITLE 1,Get values from widgets
CATALOG = dbutils.widgets.get("catalog_name")
SILVER_SCHEMA = dbutils.widgets.get("silver_schema_name")
GOLD_SCHEMA = dbutils.widgets.get("gold_schema_name")
BBL_SOURCE_TABLE = dbutils.widgets.get("bbl_source_table")
OASIS_SOURCE_TABLE = dbutils.widgets.get("oasis_source_table")
TARGET_TABLE = dbutils.widgets.get("target_table")

#Fully qualified table names 
bbl_silver_table = f"{CATALOG}.{SILVER_SCHEMA}.{BBL_SOURCE_TABLE}"
oasis_silver_table = f"{CATALOG}.{SILVER_SCHEMA}.{OASIS_SOURCE_TABLE}"
gold_table = f"{CATALOG}.{GOLD_SCHEMA}.{TARGET_TABLE}"
print("bbl_silver_table: ",bbl_silver_table)
print("oasis_silver_table: ",oasis_silver_table)
print("gold_table: ",gold_table)



# COMMAND ----------

# DBTITLE 1,Import Statements
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# COMMAND ----------

# DBTITLE 1,Read from OASIS silver table and prepare gold data
# Read from silver table
oasis_silver_df = spark.table(oasis_silver_table)

# Build dim_cashier as per mapping
oasis_dim_cashier_df = (
    oasis_silver_df
    .select(
        F.col("cashierid").alias("cashier_id").cast("string"),
        F.col("cashiername").alias("cashier_name").cast("string"),
        #replace NULL station_code with "0000000000"
        F.when(F.col("poicodesap").isNull(), F.lit("0000000000")).otherwise(F.col("poicodesap")).alias("station_code").cast("string"),
        F.col("country_code").alias("country_alpha_code").cast("string")
    )
)

# cashier_key is assigned during the merge as max_key + row_number for new records
oasis_dim_cashier_df = oasis_dim_cashier_df \
    .withColumn("cashier_key", F.lit(None).cast("int"))\
    .withColumn("data_source", F.lit("OASIS"))\
    .withColumn("effective_from_date", F.current_date())\
    .withColumn("effective_to_date", F.lit(None).cast("date"))\
    .withColumn("is_active", F.lit('true').cast("boolean"))

#select columns
oasis_dim_cashier_df = (
    oasis_dim_cashier_df.select(
        "cashier_key",
        "cashier_id",
        "cashier_name",
        "station_code",
        "country_alpha_code",
        "data_source",
        "effective_from_date",
        "effective_to_date",
        "is_active"
    )
)





# COMMAND ----------

# DBTITLE 1,Read from BBL silver table and prepare gold data
# Read from silver table
bbl_silver_df = spark.table(bbl_silver_table).filter(F.col("CD_CAISSIER").isNotNull())

# Build dim_cashier as per mapping
bbl_dim_cashier_df = (
    bbl_silver_df
    .select(
        F.col("CD_CAISSIER").alias("cashier_id").cast("string"),
        F.lit(None).alias("cashier_name").cast("string"),
        #replace NULL station_code with "0000000000"
        F.when(F.col("CD_STATIONSAP").isNull(), F.lit("0000000000")).otherwise(F.col("CD_STATIONSAP")).alias("station_code").cast("string"),
        F.col("country_code").alias("country_alpha_code").cast("string")
    )
)

# cashier_key is assigned during the merge as max_key + row_number for new records
bbl_dim_cashier_df = bbl_dim_cashier_df \
    .withColumn("cashier_key", F.lit(None).cast("int"))\
    .withColumn("data_source", F.lit("BBL"))\
    .withColumn("effective_from_date", F.current_date())\
    .withColumn("effective_to_date", F.lit(None).cast("date"))\
    .withColumn("is_active", F.lit('true').cast("boolean"))

#select columns
bbl_dim_cashier_df = (
    bbl_dim_cashier_df.select(
        "cashier_key",
        "cashier_id",
        "cashier_name",
        "station_code",
        "country_alpha_code",
        "data_source",
        "effective_from_date",
        "effective_to_date",
        "is_active"
    ).distinct()
)





# COMMAND ----------

# DBTITLE 1,Union both bbl and oasis data
dim_cashier_df = oasis_dim_cashier_df.unionByName(bbl_dim_cashier_df)

# COMMAND ----------

# DBTITLE 1,Merge to gold table
target_table = DeltaTable.forName(spark, gold_table)

# ---- Assign sequential cashier_key only to records that will be INSERTED ----
max_key = target_table.toDF().agg(F.max("cashier_key")).collect()[0][0] or 0

existing_keys = (
    target_table.toDF()
    .select(
        F.col("cashier_id").alias("_existing_cashier_id"),
        F.col("station_code").alias("_existing_station_code")
    )
)

source_with_match = dim_cashier_df.join(
    existing_keys,
    (F.col("cashier_id") == F.col("_existing_cashier_id"))
    & (F.col("station_code") == F.col("_existing_station_code")),
    "left"
)

# New inserts: no match in target
will_insert = source_with_match.filter(F.col("_existing_cashier_id").isNull())
# Updates: matched rows — target keeps its existing cashier_key
will_update = source_with_match.filter(F.col("_existing_cashier_id").isNotNull())

w = Window.orderBy("cashier_id", "station_code")
will_insert = will_insert.withColumn(
    "cashier_key",
    (F.lit(max_key) + F.row_number().over(w)).cast("int")
)
will_update = will_update.withColumn("cashier_key", F.lit(0).cast("int"))

dim_cashier_df = (
    will_insert.drop("_existing_cashier_id", "_existing_station_code")
    .unionByName(
        will_update.drop("_existing_cashier_id", "_existing_station_code")
    )
)

# ---- Execute MERGE ----
merge_condition = "t.cashier_id = s.cashier_id AND t.station_code = s.station_code"

target_table.alias("t").merge(
    dim_cashier_df.alias("s"),
    merge_condition
).whenMatchedUpdate(
    set = {
        "cashier_id": "s.cashier_id",
        "cashier_name": "s.cashier_name",
        "station_code": "s.station_code",
        "country_alpha_code": "s.country_alpha_code",
        "data_source": "s.data_source",
        # "effective_from_date": "s.effective_from_date",
        "effective_to_date": "s.effective_to_date",
        "is_active": "s.is_active"
    }
).whenNotMatchedInsertAll(
).execute()

print("Table updated: ", gold_table)
print("Number of records: ", target_table.toDF().count())
