# Databricks notebook source
# MAGIC %sql
# MAGIC truncate table new_mobilities_and_marketing.ba_retaildatahub__a__gold.calendar;

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, date_format, current_date
from datetime import date, timedelta

# Create a Spark session
spark = SparkSession.builder.appName("DateScript").getOrCreate()

# Specify start and end dates
start_date = date(2025, 1, 1)
end_date = date(2050, 12, 31)

# Generate a date range using Python
date_range = [start_date + timedelta(days=x) for x in range((end_date - start_date).days + 1)]

# Convert the list of dates to a DataFrame
date_range_df = spark.createDataFrame([(d,) for d in date_range], ["date"])

# Extract required columns
formatted_date_df = date_range_df.withColumn(
    "datecomptable", date_format(col("date"), "yyyyMMdd")
).withColumn(
    "datecomptable", col("datecomptable").cast("int")
).withColumn(
    "currentday", date_format(col("date"), "yyyy/MM/dd")
).withColumn(
    "currentmonth", date_format(col("date"), "yyyyMM")
)

formatted_date_df.show()
display(formatted_date_df)
# Save the DataFrame as a table
formatted_date_df.write.option("mergeSchema", "true").mode("overwrite").saveAsTable("new_mobilities_and_marketing.ba_retaildatahub__a__gold.calendar")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from gold.calendar order by date desc

