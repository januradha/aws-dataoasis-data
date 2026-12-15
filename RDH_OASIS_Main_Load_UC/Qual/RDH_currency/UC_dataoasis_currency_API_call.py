# Databricks notebook source
import requests
import json
from pyspark.sql import SparkSession
from pyspark.sql import Row
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta
from pyspark.sql import DataFrame
from pyspark.sql.functions import col
# from pyspark.sql.functions import col
from pyspark.sql.utils import AnalysisException
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, FloatType, IntegerType, DoubleType


# COMMAND ----------

from datetime import datetime
from dateutil.relativedelta import relativedelta
from delta.tables import DeltaTable
from pyspark.sql import functions as F, Row
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType
import requests

# ---------- Config ----------
catalog = "new_mobilities_and_marketing"
schema = "ba_retaildatahub__a__silver"
table_name = "currency_table"
table_name_full = f"{catalog}.{schema}.{table_name}"

api_key = 'de0874a8c8c8640d2284537d4081508c083ff0634b238f4acdec9fba'
api_url = "https://dataportal.totalenergies.com/api/explore/v2.1/catalog/datasets/referentiel-finance-currencies/records"
type_of_price_repo = ['Rate_1EUR_MTH_AVG', 'Rate_1USD_MTH_AVG']
limit = 100


def month_str(year, month):
    return datetime(year, month, 1).strftime("%Y/%m/%d")

def deduplicate_source(df, keys, order_col=None):
    if order_col:
        w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc())
    else:
        w = Window.partitionBy(*keys).orderBy(F.lit(1))
    return df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_rn")

def fetch_data_for_month(month_date_str):
    all_records = []
    for type_repo in type_of_price_repo:
        offset = 0
        headers = {"Authorization": f"Apikey {api_key}", "Content-Type": "application/json"}

        # Get total count
        params = {"limit": 1, "offset": 0, "where": f"month=date'{month_date_str}'", "refine": f"type:{type_repo}"}
        r = requests.get(api_url, headers=headers, params=params, verify=False)
        r.raise_for_status()
        total_count = r.json()['total_count']
        print(f"total_count--->{total_count}--for-->{type_repo}")

        while offset < total_count:
            params = {"limit": limit, "offset": offset, "where": f"month=date'{month_date_str}'", "refine": f"type:{type_repo}"}
            resp = requests.get(api_url, headers=headers, params=params, verify=False)
            resp.raise_for_status()
            batch = resp.json().get("results", [])
            all_records.extend(batch)
            offset += limit
    return all_records

# ---------- Main ----------
if not spark.catalog.tableExists(table_name_full):
    # Bootstrap: from Jan of current year to last month
    print("Initial bootstrap load...")
    now = datetime.now()
    first_month = 1
    last_month = (now - relativedelta(months=1)).month

    all_data = []
    for m in range(first_month, last_month + 1):
        month_date = month_str(now.year, m)
        print(f"Fetching {month_date}...")
        all_data.extend(fetch_data_for_month(month_date))
else:
    # Incremental: last month only
    prev_month_date = (datetime.now().replace(day=1) - relativedelta(months=1)).strftime("%Y/%m/%d")
    print(f"Incremental load for {prev_month_date}...")
    all_data = fetch_data_for_month(prev_month_date)


if all_data:
    schema = StructType([
        StructField("code", StringType(), True),
        StructField("type", StringType(), True),
        StructField("name", StringType(), True),
        StructField("rate", DoubleType(), True),
        StructField("month", StringType(), True),
        StructField("year", IntegerType(), True),
        StructField("code_date_type", StringType(), True)
    ])
    
    df = spark.createDataFrame([Row(**rec) for rec in all_data], schema=schema)
    df = df.withColumn("year", F.col("month").substr(1, 4))
    df = df.withColumn("fetch_dt", F.current_date())
    df = deduplicate_source(df, ["year", "month", "type", "code_date_type"])
    
    # Merge or create
    if spark.catalog.tableExists(table_name_full):
        delta_table = DeltaTable.forName(spark, table_name_full)
        merge_condition = " AND ".join([f"t.{k} = s.{k}" for k in ["year", "month", "type", "code_date_type"]])
        delta_table.alias("t").merge(
            df.alias("s"),
            merge_condition
        ).whenMatchedUpdateAll(
        ).whenNotMatchedInsertAll(
        ).execute()
    else:
        df.write.format("delta").mode("overwrite").saveAsTable(table_name_full)


# COMMAND ----------

# spark.sql("""
# DROP TABLE IF EXISTS new_mobilities_and_marketing.ba_retaildatahub__a__silver.currency_table
# """)