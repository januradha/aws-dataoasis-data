# Databricks notebook source
# DBTITLE 1,Widgets
# --------------- Widgets ---------------
dbutils.widgets.text("catalog_name", "new_mobilities_and_marketing", "Catalog Name")
dbutils.widgets.text("bronze_schema", "ba_retaildatahub__d__bronze", "Bronze Schema")
dbutils.widgets.text("scope_name", "prod-poi-secrets", "Secret Scope")
dbutils.widgets.text("base_api_url", "https://apis.poifinder.alzp.tgscloud.net/poi-finder/api/v1", "Base API URL")
dbutils.widgets.text("table_poi", "point_of_interest", "POI Table Name")
dbutils.widgets.text("table_products", "poi_products", "Products Table Name")

print("Widgets initialized")

# COMMAND ----------

# DBTITLE 1,Unpack Configuration Variables
# Secrets
SCOPE_NAME = dbutils.widgets.get("scope_name")
SECRET_KEY_CLIENT_ID = "client_id"
SECRET_KEY_CLIENT_SECRET = "client_secret"

# API Configuration (tenant_id and app_id from secrets)
TENANT_ID = dbutils.secrets.get(scope=SCOPE_NAME, key="tenant_id")
APP_ID = dbutils.secrets.get(scope=SCOPE_NAME, key="app_id")
TOKEN_URL = f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/v2.0/token"
API_SCOPE = f"api://{APP_ID}/.default"
BASE_API_URL = dbutils.widgets.get("base_api_url")
POI_FULL_ENDPOINT = f"{BASE_API_URL}/point-of-interest-full"
PRODUCTS_ENDPOINT = f"{BASE_API_URL}/products"
API_PAGE_SIZE = 11000
API_PAGE = 0
API_TIMEOUT = 60

# Catalog & Schema
CATALOG = dbutils.widgets.get("catalog_name")
SCHEMA_BRONZE = dbutils.widgets.get("bronze_schema")

# Table Names
TABLE_POINT_OF_INTEREST = dbutils.widgets.get("table_poi")
TABLE_POI_PRODUCTS = dbutils.widgets.get("table_products")

# Fully qualified
FQ_POINT_OF_INTEREST = f"{CATALOG}.{SCHEMA_BRONZE}.{TABLE_POINT_OF_INTEREST}"
FQ_POI_PRODUCTS = f"{CATALOG}.{SCHEMA_BRONZE}.{TABLE_POI_PRODUCTS}"

print(f"  Catalog       : {CATALOG}")
print(f"  Bronze schema : {SCHEMA_BRONZE}")

# COMMAND ----------

# DBTITLE 1,Authenticate, Fetch POI Data and Write to Bronze
import requests
import json
import time
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# --------------- http session with retry ---------------
session = requests.Session()
retry_strategy = Retry(
    total=3,
    backoff_factor=2,
    status_forcelist=[500, 502, 503, 504],
)
session.mount("https://", HTTPAdapter(max_retries=retry_strategy))

# --------------- authenticate ---------------
client_id = dbutils.secrets.get(scope=SCOPE_NAME, key=SECRET_KEY_CLIENT_ID)
client_secret = dbutils.secrets.get(scope=SCOPE_NAME, key=SECRET_KEY_CLIENT_SECRET)

payload = {"grant_type": "client_credentials", "scope": API_SCOPE}

token_resp = session.post(
    TOKEN_URL,
    auth=(client_id, client_secret),
    data=payload,
    timeout=API_TIMEOUT,
)
token_resp.raise_for_status()

access_token = token_resp.json().get("access_token")
assert access_token, "Failed to retrieve access token"
print("Access token retrieved successfully")

# --------------- call poi api ---------------
headers = {
    "Authorization": f"Bearer {access_token}",
    "Content-Type": "application/x-www-form-urlencoded",
}

url = f"{POI_FULL_ENDPOINT}?page={API_PAGE}&size={API_PAGE_SIZE}"
print(f"Calling API: page={API_PAGE}, size={API_PAGE_SIZE}")

try:
    resp = session.get(url, headers=headers, timeout=API_TIMEOUT)
    resp.raise_for_status()
    data = resp.json().get("data", [])
    print(f"Records fetched: {len(data)}")
except Exception as e:
    print(f"WARNING: API call failed — {e}")
    data = []

# --------------- write directly to bronze ---------------
if data:
    import pandas as pd

    pdf = pd.DataFrame(data)
    # Store complex nested fields (dicts/lists) as JSON strings
    for c in pdf.columns:
        if pdf[c].apply(type).isin([dict, list]).any():
            pdf[c] = pdf[c].apply(lambda x: json.dumps(x) if x is not None else None)

    df_raw = spark.createDataFrame(pdf)

    df_raw.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(FQ_POINT_OF_INTEREST)

    print(f"delta table written (overwrite): {FQ_POINT_OF_INTEREST} — {len(data)} records")
else:
    print("No data fetched — skipping write")
    dbutils.notebook.exit("no_data")

# COMMAND ----------

# DBTITLE 1,Products — Utility Functions
from pyspark.sql.functions import col, explode_outer

def is_car_wash_category(cat_code):
    """Check if a category code represents CAR_WASH."""
    if not cat_code:
        return False
    return cat_code.replace(" ", "_").upper() == "CAR_WASH"

# COMMAND ----------

# DBTITLE 1,Fetch Products and Write to Bronze
# --------------- update headers for products api ---------------
headers = {
    "Authorization": f"Bearer {access_token}",
    "Accept": "application/json",
    "Content-Type": "application/json",
}

# --------------- step 1: get product ids for country fr ---------------
from pyspark.sql.functions import from_json

df_poi = spark.table(FQ_POINT_OF_INTEREST)

# associated_products is a JSON string — parse it, then explode
filtered_poi = (
    df_poi.filter(col("country") == "FR")
    .select(explode_outer(from_json(col("associated_products"), "ARRAY<STRUCT<product_id: STRING>>")).alias("ap"))
    .select(col("ap.product_id").alias("product_id"))
    .distinct()
)

product_ids = [row.product_id for row in filtered_poi.collect() if row.product_id is not None]

print(f"total product_ids for FR: {len(product_ids)}")
print(f"sample product_ids: {product_ids[:5]}")

# --------------- step 2: call api and filter car_wash ---------------
all_records = []

for pid in product_ids:
    api_url = f"{PRODUCTS_ENDPOINT}/{pid}"
    try:
        resp = requests.get(api_url, headers=headers, timeout=API_TIMEOUT)
        resp.raise_for_status()
        json_data = resp.json()
        records = [json_data] if isinstance(json_data, dict) else json_data

        for rec in records:
            cat_code = rec.get("category", {}).get("code")
            if is_car_wash_category(cat_code):
                rec["associated_products_product_id"] = pid
                rec["country"] = "FR"
                all_records.append(rec)

    except requests.exceptions.RequestException as e:
        print(f"request failed for product_id={pid}: {e}")

print(f"total car_wash records from api: {len(all_records)}")

# --------------- step 3: write directly to bronze ---------------
if all_records:
    import pandas as pd

    pdf = pd.DataFrame(all_records)
    for c in pdf.columns:
        if pdf[c].apply(type).isin([dict, list]).any():
            pdf[c] = pdf[c].apply(lambda x: json.dumps(x) if x is not None else None)

    df_products = spark.createDataFrame(pdf)

    df_products.write.format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", "true") \
        .saveAsTable(FQ_POI_PRODUCTS)

    print(f"delta table written (overwrite): {FQ_POI_PRODUCTS} — {len(all_records)} records")
else:
    print("no car_wash records found in api response")