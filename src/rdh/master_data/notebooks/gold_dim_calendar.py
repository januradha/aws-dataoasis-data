# Databricks notebook source
dbutils.widgets.text("start_date", "2015-01-01", "Start Date")
dbutils.widgets.text("end_date", "2040-12-31", "End Date")

start_date = dbutils.widgets.get("start_date")
end_date = dbutils.widgets.get("end_date")

print(f"Loading calendar from {start_date} to {end_date}")

# COMMAND ----------

from pyspark.sql import functions as F

catalog = "new_mobilities_and_marketing"
schema = "ba_retaildatahub__d__gold"
table_name = f"{catalog}.{schema}.dim_calendar"

start_date = dbutils.widgets.get("start_date")
end_date = dbutils.widgets.get("end_date")

# Generate date range
df_calendar = (
    spark.sql(f"""
        SELECT explode(
            sequence(
                to_date('{start_date}'),
                to_date('{end_date}'),
                interval 1 day
            )
        ) AS calendar_date
    """)
)

# Build calendar dimension
df_calendar = (
    df_calendar
    .withColumn(
        "date_key",
        F.date_format("calendar_date", "yyyyMMdd").cast("int")
    )
    .withColumn("day_of_month", F.dayofmonth("calendar_date"))
    .withColumn("day_of_week", F.dayofweek("calendar_date"))
    .withColumn("day_name", F.date_format("calendar_date", "EEEE"))
    .withColumn("week_of_year", F.weekofyear("calendar_date"))
    .withColumn(
        "week_start_date",
        F.date_sub("calendar_date", F.dayofweek("calendar_date") - 2)
    )
    .withColumn(
        "week_end_date",
        F.date_add("calendar_date", 8 - F.dayofweek("calendar_date"))
    )
    .withColumn("month_number", F.month("calendar_date"))
    .withColumn("month_name", F.date_format("calendar_date", "MMMM"))
    .withColumn("quarter_number", F.quarter("calendar_date"))
    .withColumn(
        "quarter_name",
        F.concat(F.lit("Q"), F.quarter("calendar_date"))
    )
    .withColumn("year_number", F.year("calendar_date"))
    .withColumn(
        "is_weekend",
        F.when(
            F.dayofweek("calendar_date").isin(1, 7),
            F.lit(True)
        ).otherwise(F.lit(False))
    )
    .withColumn("is_holiday", F.lit(False))
    .withColumn("holiday_name", F.lit(None).cast("string"))
    .withColumn("fiscal_year", F.year("calendar_date"))
    .withColumn("fiscal_quarter", F.quarter("calendar_date"))
    .withColumn("fiscal_month", F.month("calendar_date"))
    .select(
        "date_key",
        "calendar_date",
        "day_of_month",
        "day_of_week",
        "day_name",
        "week_of_year",
        "week_start_date",
        "week_end_date",
        "month_number",
        "month_name",
        "quarter_number",
        "quarter_name",
        "year_number",
        "is_weekend",
        "is_holiday",
        "holiday_name",
        "fiscal_year",
        "fiscal_quarter",
        "fiscal_month"
    )
)

# Load into Gold table
df_calendar.write \
    .format("delta") \
    .mode("append") \
    .saveAsTable(table_name)

print(f"Loaded {df_calendar.count()} records into {table_name}")