# Databricks notebook source
# DBTITLE 1,Create Widgets for parameters
dbutils.widgets.text("catalog_name","new_mobilities_and_marketing")
dbutils.widgets.text("bronze_schema_name","ba_retaildatahub__d__bronze")
dbutils.widgets.text("table_name","ods_affiliates")
dbutils.widgets.text("SECRET_SCOPE","currency_api")
dbutils.widgets.text("SECRET_KEY_API_KEY","dataportal-api-key")
dbutils.widgets.text("API_URL","https://dataportal.totalenergies.com/api/explore/v2.1/catalog/datasets/ref_pays_iso-ne0/records")



# COMMAND ----------

# DBTITLE 1,Get values from widgets
CATALOG = dbutils.widgets.get("catalog_name")
BRONZE_SCHEMA = dbutils.widgets.get("bronze_schema_name")
TABLE_NAME = dbutils.widgets.get("table_name")
SECRET_SCOPE = dbutils.widgets.get("SECRET_SCOPE")
SECRET_KEY_API_KEY = dbutils.widgets.get("SECRET_KEY_API_KEY")
API_URL = dbutils.widgets.get("API_URL")
#Fully qualified name 
TABLE_NAME_FULL_BRONZE = f"{CATALOG}.{BRONZE_SCHEMA}.{TABLE_NAME}"
print(f"Table name: {TABLE_NAME_FULL_BRONZE}")

# COMMAND ----------

# DBTITLE 1,Token Acquisition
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
            "limit": 100,
            "offset": offset
        }
        resp = requests.get(API_URL, headers=headers, params=params, verify=False)
        resp.raise_for_status()
        batch = resp.json().get("results", [])
        all_records.extend(batch)
        offset += int(100)

    return all_records

# COMMAND ----------

# DBTITLE 1,Defining table schema and mappings
all_data = fetch_all_countries()

if all_data:
    schema = StructType([
        StructField("country_name", StringType(), True),
        StructField("iso_alpha2", StringType(), True),
        StructField("iso_alpha3", StringType(), True),
        StructField("iso_numeric", StringType(), True),
        StructField("region", StringType(), True),
        StructField("sub_region", StringType(), True),
        StructField("french_short_name", StringType(), True),
        StructField("nom_court_ne", StringType(), True),
        StructField("population", StringType(), True),
        StructField("type_ne", StringType(), True)
        
    ])

    df = spark.createDataFrame(
        [Row(
            country_name=rec.get("english_short_name"),
            iso_alpha2=rec.get("alpha_2_code"),
            iso_alpha3=rec.get("alpha_3_code"),
            iso_numeric=str(rec.get("numeric", "")),
            region=rec.get("continent"),
            sub_region=rec.get("belongs_to"),
            french_short_name=rec.get("french_short_name"),
            nom_court_ne=rec.get("nom_court_ne"),
            population=rec.get("population"),
            type_ne=rec.get("type_ne")

        ) for rec in all_data],
        schema=schema
    )



# COMMAND ----------

# DBTITLE 1,Write To Bronze Table
df.write.format("delta").mode("overwrite").saveAsTable(TABLE_NAME_FULL_BRONZE)
print(f"Table {TABLE_NAME_FULL_BRONZE} updated")