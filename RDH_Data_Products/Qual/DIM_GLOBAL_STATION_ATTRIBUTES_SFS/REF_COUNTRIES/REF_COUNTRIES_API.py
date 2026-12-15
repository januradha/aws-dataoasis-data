# Databricks notebook source
# MAGIC %pip install requests -q

# COMMAND ----------

# DBTITLE 1,Configuration and Secret Retrieval
# MAGIC %run ./widgets_utils

# COMMAND ----------

# DBTITLE 1,OAuth2 Token Acquisition
import requests
import time
import logging
from datetime import datetime
from pyspark.sql import SparkSession, Row
from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType
)
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("RDH_Countries_API")

# =============================================================================
# Retrieve credentials from Databricks Secret Scope
# =============================================================================

API_KEY = dbutils.secrets.get(scope=SECRET_SCOPE, key=SECRET_KEY_API_KEY)

headers = {
    "Authorization": f"Apikey {API_KEY}",
    "Content-Type": "application/json"
}

# COMMAND ----------

def deduplicate_source(df, keys, order_col=None):
    if order_col:
        w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc())
    else:
        w = Window.partitionBy(*keys).orderBy(F.lit(1))
    return (
        df
        .withColumn("_rn", F.row_number().over(w))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

# COMMAND ----------

# DBTITLE 1,Fetch all countries
def fetch_all_countries():
    all_records = []
    offset = 0

    # Get total count
    params = {"limit": 1, "offset": 0}  # initial call for total_count
    r = requests.get(API_URL, headers=headers, params=params, verify=False)
    r.raise_for_status()
    total_count = r.json()["total_count"]

    print(f"Total records to fetch: {total_count}")

    while offset < total_count:
        params = {
            "limit": LIMIT,
            "offset": offset
        }
        resp = requests.get(API_URL, headers=headers, params=params, verify=False)
        resp.raise_for_status()
        batch = resp.json().get("results", [])
        all_records.extend(batch)
        offset += LIMIT

    return all_records

# COMMAND ----------

# DBTITLE 1,Fetch and transform data
all_data = fetch_all_countries()

if all_data:
    schema = StructType([
        StructField("country_name", StringType(), True),
        StructField("iso_alpha2", StringType(), True),
        StructField("iso_alpha3", StringType(), True),
        StructField("iso_numeric", StringType(), True),
        StructField("region", StringType(), True),
        StructField("sub_region", StringType(), True)
    ])

    df = spark.createDataFrame(
        [Row(
            country_name=rec.get("english_short_name"),
            iso_alpha2=rec.get("alpha_2_code"),
            iso_alpha3=rec.get("alpha_3_code"),
            iso_numeric=str(rec.get("numeric", "")),
            region=rec.get("continent"),
            sub_region=rec.get("belongs_to")
        ) for rec in all_data],
        schema=schema
    )

    df = (
        df
        .withColumn("fetch_dt", F.current_date())
    )

    # Deduplicate on ISO codes
    df = deduplicate_source(
        df,
        keys=["iso_alpha3"]
    )

# COMMAND ----------

# DBTITLE 1,Merge into delta table
if spark.catalog.tableExists(TABLE_NAME_FULL):
    delta_table = DeltaTable.forName(spark, TABLE_NAME_FULL)

    merge_condition = """
        t.iso_alpha3 = s.iso_alpha3
    """

    delta_table.alias("t").merge(
        df.alias("s"),
        merge_condition
    ).whenMatchedUpdateAll(
    ).whenNotMatchedInsertAll(
    ).execute()
else:
    df.write.format("delta").mode("overwrite").saveAsTable(TABLE_NAME_FULL)

# COMMAND ----------

df_check = spark.table(
    "new_mobilities_and_marketing.ba_retaildatahub__d__silver.rdh_iso_countries"
)

df_check.show(10, truncate=False)