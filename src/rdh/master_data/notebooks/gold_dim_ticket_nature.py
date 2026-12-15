# Databricks notebook source
# MAGIC %md
# MAGIC | Column Name | Definition |
# MAGIC |---|---|
# MAGIC | `ticket_nature_code` | Unique business code identifying the ticket nature. |
# MAGIC | `ticket_nature_label` | Descriptive name or label of the ticket nature. |
# MAGIC | `source_ingested_at` | Timestamp indicating when the source record was ingested into the data platform. |

# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Create widgets for parameters
dbutils.widgets.text("catalog_name","new_mobilities_and_marketing")
dbutils.widgets.text("gold_schema_name","ba_retaildatahub__d__gold")
dbutils.widgets.text("table_name","dim_ticket_nature")

# COMMAND ----------

# DBTITLE 1,Get Widget Parameter Values
CATALOG = dbutils.widgets.get("catalog_name")
GOLD_SCHEMA = dbutils.widgets.get("gold_schema_name")
TABLE_NAME = dbutils.widgets.get("table_name")
TABLE_NAME = dbutils.widgets.get("table_name")

#Fully qualified name 
TABLE_NAME_FULL_GOLD = f"{CATALOG}.{GOLD_SCHEMA}.{TABLE_NAME}"
print("TABLE_NAME_FULL_GOLD : ",TABLE_NAME_FULL_GOLD)

# COMMAND ----------

# ============================================================
# Read CSV
# ============================================================

# File location and type
file_location = "/FileStore/tables/gold_dim_ticket_nature.csv"
file_type = "csv"

# CSV options
infer_schema = "true"
first_row_is_header = "true"
delimiter = ","

# The applied options are for CSV files. For other file types, these will be ignored.
df = spark.read.format(file_type) \
  .option("inferSchema", infer_schema) \
  .option("header", first_row_is_header) \
  .option("sep", delimiter) \
  .load(file_location)

display(df)

# Map source columns to target columns
target_df = df.select(
    F.col("CD_NATURETICKET").alias("ticket_nature_code"),
    F.col("LIB_NATURETICKET").alias("ticket_nature_label"),
    F.col("ingestion_ts").alias("source_ingested_at")
).withColumn(
    "data_source",
    F.lit("BBL")
)

target_df = target_df.withColumn(
    "source_ingested_at",
    F.to_timestamp("source_ingested_at")
)

display(target_df)

# COMMAND ----------

# DBTITLE 1,Create table

# Ensure ticket_nature_code is LONG
target_df = target_df.withColumn(
    "ticket_nature_code",
    F.col("ticket_nature_code").cast("long")
)

# Write to the Gold Delta table
# target_df.write \
#     .format("delta") \
#     .mode("overwrite") \
#     .option("overwriteSchema", "true") \
#     .saveAsTable(TABLE_NAME_FULL_GOLD)
# Overwrite data in the existing Gold Delta table
target_df.write \
    .mode("overwrite") \
    .insertInto(TABLE_NAME_FULL_GOLD)

# COMMAND ----------

# DBTITLE 1,show tBLWA
df = spark.table(TABLE_NAME_FULL_GOLD)

display(df)

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW CREATE TABLE
# MAGIC new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_ticket_nature;
