# Databricks notebook source
# MAGIC %sh
# MAGIC apt-get update
# MAGIC apt-get install -y ca-certificates

# COMMAND ----------

import requests
from datetime import datetime, timedelta

client_id = dbutils.secrets.get(scope="prod-poi-secrets", key="client_id")
client_secret = dbutils.secrets.get(scope="prod-poi-secrets", key="client_secret")
tenant_id = dbutils.secrets.get(scope="prod-poi-secrets", key="tenant_id")
app_id = dbutils.secrets.get(scope="prod-poi-secrets", key="app_id")

TOKEN_URL = f"https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
SCOPE = f"api://{app_id}/.default"

payload = {
    "grant_type": "client_credentials",
    "scope": SCOPE
}


response = requests.post(
    TOKEN_URL,
    auth=(client_id, client_secret),
    data=payload
)
response.raise_for_status()

access_token = response.json().get("access_token")
print(" Access token fetched successfully")


# COMMAND ----------

from pyspark.sql import DataFrame
from pyspark.sql.types import StructType, ArrayType
import pyspark.sql.functions as F

def flatten_df(df: DataFrame) -> DataFrame:
    """
    Recursively flattens all struct and array columns
    """
    complex_fields = True

    while complex_fields:
        complex_fields = False
        for field in df.schema.fields:
            field_name = field.name
            field_type = field.dataType

            # Handle STRUCT
            if isinstance(field_type, StructType):
                complex_fields = True
                expanded = [
                    F.col(f"{field_name}.{subfield.name}")
                     .alias(f"{field_name}_{subfield.name}")
                    for subfield in field_type.fields
                ]
                df = df.select("*", *expanded).drop(field_name)
                break

            # Handle ARRAY
            elif isinstance(field_type, ArrayType):
                complex_fields = True
                df = df.withColumn(field_name, F.explode_outer(field_name))
                break

    return df


# COMMAND ----------

# ------------------- IMPORTS -------------------
import requests
import pandas as pd
from pyspark.sql.types import ArrayType, StructType, StringType, NullType
from pyspark.sql.functions import col, coalesce, lit
import pyspark.sql.functions as F
from delta.tables import DeltaTable

# ------------------- CONFIG -------------------
catalog = "new_mobilities_and_marketing"
schema = "ba_retaildatahub__a__bronze"
table_name = "poi_products"
table_name_full = f"{catalog}.{schema}.{table_name}"

# ------------------- SECRETS -------------------
CLIENT_ID = dbutils.secrets.get(scope="poi-secrets", key="client_id")
CLIENT_SECRET = dbutils.secrets.get(scope="poi-secrets", key="client_secret")

TOKEN_URL = "https://login.microsoftonline.com/329e91b0-e21f-48fb-a071-456717ecc28e/oauth2/v2.0/token"
SCOPE = "api://1e1571f4-467d-415f-ab94-cdedb7a6bf83/.default"

# ------------------- GET OAUTH TOKEN -------------------
payload = {"grant_type": "client_credentials", "scope": SCOPE}
response = requests.post(TOKEN_URL, auth=(CLIENT_ID, CLIENT_SECRET), data=payload)
response.raise_for_status()
access_token = response.json()["access_token"]

HEADERS = {
    "Authorization": f"Bearer {access_token}",
    "Accept": "application/json",
    "Content-Type": "application/json"
}

# ------------------- FLATTEN FUNCTION -------------------
def flatten_df(df):
    """Flatten nested StructType/ArrayType columns in a Spark DataFrame."""
    complex_fields = True
    while complex_fields:
        complex_fields = False
        for field in df.schema.fields:
            fname = field.name
            ftype = field.dataType
            if isinstance(ftype, StructType):
                complex_fields = True
                expanded = [F.col(f"{fname}.{sf.name}").alias(f"{fname}_{sf.name}") for sf in ftype.fields]
                df = df.select("*", *expanded).drop(fname)
                break
            elif isinstance(ftype, ArrayType):
                complex_fields = True
                df = df.withColumn(fname, F.explode_outer(F.col(fname)))
                break
    return df

# ------------------- HELPER: ROBUST CAR_WASH CHECK -------------------
def is_car_wash_category(cat_code):
    if not cat_code:
        return False
    normalized = cat_code.replace(" ", "_").upper()
    return normalized == "CAR_WASH"

# ------------------- STEP 1: GET PRODUCT IDS FOR COUNTRY FR -------------------
df_poi = spark.read.table(f"{catalog}.{schema}.point_of_interest")

filtered_poi = (
    df_poi.filter(col("country") == "FR")
          .select("associated_products_product_id")
          .distinct()
)

product_ids = []
for row in filtered_poi.collect():
    val = row.associated_products_product_id
    if isinstance(val, list):
        product_ids.extend(val)
    elif val is not None:
        product_ids.append(val)

print(f"Total product_ids for FR: {len(product_ids)}")
print("Sample product_ids:", product_ids[:5])

# ------------------- STEP 2: CALL API AND FILTER CAR_WASH -------------------
all_records = []

for pid in product_ids:
    api_url = f"https://apis.poifinder.alzp.tgscloud.net/poi-finder/api/v1/products/{pid}"

    try:
        response = requests.get(api_url, headers=HEADERS, timeout=60)
        response.raise_for_status()
        json_data = response.json()
        records = [json_data] if isinstance(json_data, dict) else json_data

        for rec in records:
            cat_code = rec.get("category", {}).get("code")
            if is_car_wash_category(cat_code):
                rec_copy = rec.copy()
                rec_copy["associated_products_product_id"] = pid
                rec_copy["country"] = "FR"
                all_records.append(rec_copy)

    except requests.exceptions.RequestException as e:
        print(f"Request failed for product_id={pid}: {e}")

print(f"Total CAR_WASH records from API: {len(all_records)}")

# ------------------- STEP 3: UPSERT TO DELTA -------------------
if all_records:
    pdf = pd.json_normalize(all_records, sep="_")
    df_new = spark.createDataFrame(pdf)
    df_new_flat = flatten_df(df_new)

    for c in df_new_flat.columns:
        if isinstance(df_new_flat.schema[c].dataType, NullType):
            df_new_flat = df_new_flat.withColumn(c, coalesce(col(c), lit(None)).cast(StringType()))

    merge_key = "associated_products_product_id"

    # Check if table exists in catalog first
    if spark.catalog.tableExists(table_name_full):
        delta_table = DeltaTable.forName(spark, table_name_full)

        delta_table.alias("target").merge(
            df_new_flat.alias("source"),
            f"target.{merge_key} = source.{merge_key}"
        ).whenMatchedUpdateAll() \
         .whenNotMatchedInsertAll() \
         .execute()

        print(f"DELTA TABLE UPSERTED: {table_name_full}")
    else:
        df_new_flat.write.format("delta") \
            .mode("overwrite") \
            .option("mergeSchema", "true") \
            .saveAsTable(table_name_full)
        print(f"DELTA TABLE CREATED: {table_name_full}")

else:
    print("No CAR_WASH records found in API response.")

# COMMAND ----------

    spark.sql(f"SELECT COUNT(*) FROM {table_name_full}").show()
    spark.sql(f"DESCRIBE {table_name_full}").show(truncate=False)

# COMMAND ----------

# %sql
# drop table new_mobilities_and_marketing.ba_retaildatahub__a__bronze.poi_list

# COMMAND ----------

import socket
print(socket.gethostbyname('secretsmanager.eu-central-1.amazonaws.com'))

# COMMAND ----------

# # Set your credentials and URLs
# # CLIENT_ID = "53a57568-a274-4143-bb51-25a7aaa67c0f"
# # CLIENT_SECRET = "EWg8Q~vUTck4yo9SOgs2lPZ5JYKseQoUk11JIaYY"
# # Set your secret name and region
# secret_name = "POI_FINDER_API_PRE_PROD_RETAIL_DATA_HUB"
# region_name = "eu-central-1"

# # Create a Secrets Manager client using the instance profile
# session = boto3.session.Session()

# config = Config(connect_timeout=5, read_timeout=5)
# client = session.client(
#     service_name="secretsmanager",
#     region_name=region_name,
#     config=config
# )

# # Retrieve secret value
# print("About to fetch secret...")
# get_secret_value_response = client.get_secret_value(SecretId=secret_name)
# print(get_secret_value_response)
# secret = get_secret_value_response["SecretString"]
# print(secret)
# secret_dict = json.loads(secret)
# print(secret_dict)
# # CLIENT_ID = secret_dict["client_id"]
# # CLIENT_SECRET = secret_dict["client_secret"]