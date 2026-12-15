# Databricks notebook source
# Target table parameters

dbutils.widgets.text(
    "catalog",
    "new_mobilities_and_marketing",
    "Catalog"
)

dbutils.widgets.text(
    "gold_schema",
    "ba_retaildatahub__a__gold",
    "Gold Schema"
)

dbutils.widgets.text(
    "target_table",
    "dim_currency",
    "Target Table"
)

catalog = dbutils.widgets.get("catalog")
gold_schema = dbutils.widgets.get("gold_schema")
target_table = dbutils.widgets.get("target_table")

gold_table = f"{catalog}.{gold_schema}.{target_table}"

print(f"Target table: {gold_table}")

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

silver_currency = (
    f"{catalog}.ba_retaildatahub__d__silver.rdh_currency_exchange_rates"
)

silver_country = (
    f"{catalog}.ba_retaildatahub__d__silver.country_currency"
)

gold_calendar = (
    f"{catalog}.{gold_schema}.dim_calendar"
)

df_currency = spark.table(silver_currency).select(
    "currency_code",
    "currency_name",
    "year",
    "rate_type",
    "ytd",
    "january",
    "february",
    "march",
    "april",
    "may",
    "june",
    "july",
    "august",
    "september",
    "october",
    "november",
    "december"
)

df_country = spark.table(silver_country).select(
    F.col("Currency_Code").alias("currency_code"),
    F.col("Country_Code").alias("country_alpha_code")
)

df_calendar = spark.table(gold_calendar).select(
    "calendar_date"
)

# COMMAND ----------

df_monthly = (
    df_currency
    .select(
        "currency_code",
        "currency_name",
        "year",
        "rate_type",
        "ytd",

        F.expr("""
            stack(
                12,
                1, january,
                2, february,
                3, march,
                4, april,
                5, may,
                6, june,
                7, july,
                8, august,
                9, september,
                10, october,
                11, november,
                12, december
            ) AS (month_number, exchange_rate)
        """)
    )
    .filter(F.col("exchange_rate").isNotNull())
    .withColumn(
        "calendar_date",
        F.last_day(
            F.to_date(
                F.concat(
                    F.col("year").cast("string"),
                    F.lit("-"),
                    F.lpad(
                        F.col("month_number").cast("string"),
                        2,
                        "0"
                    ),
                    F.lit("-01")
                )
            )
        )
    )
)

# COMMAND ----------

df_gold = (
    df_monthly.alias("c")
    .join(
        df_country.alias("cc"),
        F.col("c.currency_code") == F.col("cc.currency_code"),
        "left"
    )
    .join(
        df_calendar.alias("cal"),
        F.col("c.calendar_date") == F.col("cal.calendar_date"),
        "inner"
    )
    .select(
        F.col("c.currency_code").alias("currency_code"),

        F.col("c.currency_name").alias("currency_name"),

        F.col("c.calendar_date").alias("calendar_date"),

        F.col("cc.country_alpha_code").alias(
            "country_alpha_code"
        ),

        F.col("c.ytd")
        .cast("decimal(15,4)")
        .alias("ytd_exchange_rate"),

        F.col("c.rate_type").alias("rate_type"),

        F.col("c.calendar_date").alias(
            "effective_from_date"
        ),

        F.lit(None)
        .cast("date")
        .alias("effective_to_date"),

        F.lit(True).alias("is_active")
    )
    .filter(
        F.col("currency_code").isNotNull()
        & F.col("country_alpha_code").isNotNull()
    )
    .dropDuplicates(
        [
            "currency_code",
            "calendar_date",
            "rate_type"
        ]
    )
)

# COMMAND ----------

window_spec = Window.orderBy(
    "currency_code",
    "calendar_date",
    "rate_type"
)

df_gold = (
    df_gold
    .withColumn(
        "currency_key",
        F.row_number().over(window_spec)
    )
    .select(
        "currency_key",
        "currency_code",
        "currency_name",
        "calendar_date",
        "country_alpha_code",
        "ytd_exchange_rate",
        "rate_type",
        "effective_from_date",
        "effective_to_date",
        "is_active"
    )
)

df_gold.write \
    .format("delta") \
    .mode("append") \
    .saveAsTable(gold_table)

print(f"Loaded {df_gold.count()} records into {gold_table}")