# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# RDH Gold - dim_time
# Static reference table - one-time load

from pyspark.sql import functions as F

# COMMAND ----------

# Widgets
dbutils.widgets.text(
    "TARGET_CATALOG",
    "new_mobilities_and_marketing"
)

dbutils.widgets.text(
    "TARGET_SCHEMA",
    "ba_retaildatahub__d__gold"
)

TARGET_CATALOG = dbutils.widgets.get("TARGET_CATALOG")
TARGET_SCHEMA = dbutils.widgets.get("TARGET_SCHEMA")

TARGET_FQN = f"`{TARGET_CATALOG}`.`{TARGET_SCHEMA}`.`dim_time`"

# COMMAND ----------

# Generate all minutes from 00:00 to 23:59

dim_time_df = (
    spark.range(1440)
    .select(
        F.col("id").cast("int").alias("time_key"),
        F.floor(F.col("id") / 60).cast("int").alias("hour"),
        (F.col("id") % 60).cast("int").alias("minute")
    )
    .withColumn(
        "time_value",
        F.format_string('%02d:%02d:00', F.col('hour'), F.col('minute'))
    )
    .select(
        "time_key",
        "time_value",
        "hour",
        "minute"
    )
)

# COMMAND ----------

# Validate before loading

assert dim_time_df.count() == 1440, \
    "Expected exactly 1440 time records"

assert dim_time_df.filter(
    F.col("time_value").isNull()
).count() == 0, "Invalid TIME values"

# COMMAND ----------

# DBTITLE 1,Write to target
# Load into existing Gold table

dim_time_df.write.mode("overwrite").option("mergeSchema", "true").saveAsTable(TARGET_FQN)

print("dim_time successfully loaded with 1440 records")
