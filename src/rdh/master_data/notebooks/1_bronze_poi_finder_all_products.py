# Databricks notebook source
# --------------- Widgets ---------------
dbutils.widgets.text("catalog_name", "new_mobilities_and_marketing", "Catalog Name")
dbutils.widgets.text("bronze_schema", "ba_retaildatahub__a__bronze", "Bronze Schema")
dbutils.widgets.text("scope_name", "prod-poi-secrets", "Secret Scope")
dbutils.widgets.text("base_api_url", "https://apis.poifinder.alzp.tgscloud.net/poi-finder/api/v1", "Base API URL")
dbutils.widgets.text("table_poi", "point_of_interest_new", "POI Table Name")
dbutils.widgets.text("table_products", "poi_products_new", "Products Table Name")

print("Widgets initialized")


# COMMAND ----------

# --------------- Configuration & Secrets ---------------
import json
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

SCOPE_NAME = dbutils.widgets.get("scope_name")
CATALOG = dbutils.widgets.get("catalog_name")
SCHEMA_BRONZE = dbutils.widgets.get("bronze_schema")
BASE_API_URL = dbutils.widgets.get("base_api_url")

TABLE_POINT_OF_INTEREST = dbutils.widgets.get("table_poi")
TABLE_POI_PRODUCTS = dbutils.widgets.get("table_products")

FQ_POINT_OF_INTEREST = f"{CATALOG}.{SCHEMA_BRONZE}.{TABLE_POINT_OF_INTEREST}"
FQ_POI_PRODUCTS = f"{CATALOG}.{SCHEMA_BRONZE}.{TABLE_POI_PRODUCTS}"

TENANT_ID = dbutils.secrets.get(scope=SCOPE_NAME, key="tenant_id")
APP_ID = dbutils.secrets.get(scope=SCOPE_NAME, key="app_id")
CLIENT_ID = dbutils.secrets.get(scope=SCOPE_NAME, key="client_id")
CLIENT_SECRET = dbutils.secrets.get(scope=SCOPE_NAME, key="client_secret")

TOKEN_URL = f"https://login.microsoftonline.com/{TENANT_ID}/oauth2/v2.0/token"
API_SCOPE = f"api://{APP_ID}/.default"
POI_FULL_ENDPOINT = f"{BASE_API_URL}/point-of-interest-full"
PRODUCTS_ENDPOINT = f"{BASE_API_URL}/products"

API_PAGE_SIZE = 11000
API_PAGE = 0
API_TIMEOUT = 60

session = requests.Session()
retry_strategy = Retry(
    total=3,
    backoff_factor=2,
    backoff_jitter=1,
    status_forcelist=[429, 500, 502, 503, 504],
    allowed_methods=["GET", "POST"],
)
session.mount("https://", HTTPAdapter(max_retries=retry_strategy))

print(f"Catalog       : {CATALOG}")
print(f"Bronze schema : {SCHEMA_BRONZE}")
print(f"POI table     : {FQ_POINT_OF_INTEREST}")
print(f"Products table: {FQ_POI_PRODUCTS}")


# COMMAND ----------

# --------------- Authenticate & Extract POI Full API ---------------
token_response = session.post(
    TOKEN_URL,
    auth=(CLIENT_ID, CLIENT_SECRET),
    data={"grant_type": "client_credentials", "scope": API_SCOPE},
    timeout=API_TIMEOUT,
)
token_response.raise_for_status()
access_token = token_response.json().get("access_token")
assert access_token, "Access token was not returned"

poi_headers = {
    "Authorization": f"Bearer {access_token}",
    "Accept": "application/json",
}

poi_url = f"{POI_FULL_ENDPOINT}?page={API_PAGE}&size={API_PAGE_SIZE}"
poi_response = session.get(poi_url, headers=poi_headers, timeout=API_TIMEOUT)
poi_response.raise_for_status()

poi_payload = poi_response.json()
poi_data = poi_payload.get("data", []) if isinstance(poi_payload, dict) else poi_payload
if not isinstance(poi_data, list):
    raise ValueError("POI Full API response data is not a list")

print(f"POI records fetched: {len(poi_data)}")
if not poi_data:
    dbutils.notebook.exit("no_poi_data")


# COMMAND ----------

# --------------- Write POI Bronze ---------------
import pandas as pd

poi_pdf = pd.DataFrame(poi_data)

# Keep every API record. Nested arrays/objects are retained as JSON strings.
for column_name in poi_pdf.columns:
    if poi_pdf[column_name].apply(lambda value: isinstance(value, (dict, list))).any():
        poi_pdf[column_name] = poi_pdf[column_name].apply(
            lambda value: json.dumps(value, ensure_ascii=False) if value is not None else None
        )

poi_df = spark.createDataFrame(poi_pdf)

(
    poi_df.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(FQ_POINT_OF_INTEREST)
)

print(f"Written POI Bronze table: {FQ_POINT_OF_INTEREST}")
print(f"Rows written: {poi_df.count()}")
print("No location-level deduplication is performed in Bronze.")


# COMMAND ----------

# --------------- Extract Every Referenced Product ID ---------------
from pyspark.sql import functions as F

df_poi = spark.table(FQ_POINT_OF_INTEREST)

product_reference_schema = "ARRAY<STRUCT<product_id: STRING>>"

product_pairs_df = (
    df_poi
    .select(
        F.col("country"),
        F.explode_outer(
            F.from_json(F.col("associated_products"), product_reference_schema)
        ).alias("associated_product")
    )
    .select(
        F.col("country"),
        F.col("associated_product.product_id").alias("product_id")
    )
    .filter(F.col("product_id").isNotNull())
    .dropDuplicates(["country", "product_id"])
)

product_pairs = [
    (row["country"], row["product_id"])
    for row in product_pairs_df.collect()
]

product_ids = sorted({product_id for _, product_id in product_pairs if product_id})
print(f"Unique product IDs referenced by POI: {len(product_ids)}")


# COMMAND ----------

# --------------- Extract Products API Without Dropping Failed References ---------------
products_headers = {
    "Authorization": f"Bearer {access_token}",
    "Accept": "application/json",
    "Content-Type": "application/json",
}

all_product_records = []
failed_product_records = []

countries_by_product = {}
for country, product_id in product_pairs:
    countries_by_product.setdefault(product_id, set()).add(country)

for product_id in product_ids:
    product_url = f"{PRODUCTS_ENDPOINT}/{product_id}"

    try:
        response = session.get(
            product_url,
            headers=products_headers,
            timeout=API_TIMEOUT,
        )

        if response.ok:
            response_json = response.json()
            records = [response_json] if isinstance(response_json, dict) else response_json

            if not isinstance(records, list):
                records = []

            for record in records:
                if not isinstance(record, dict):
                    continue

                for country in sorted(countries_by_product.get(product_id, {None})):
                    product_record = dict(record)
                    product_record["associated_products_product_id"] = product_id
                    product_record["country"] = country
                    all_product_records.append(product_record)
        else:
            failed_product_records.append({
                "product_id": product_id,
                "http_status": response.status_code,
                "response_body": response.text[:4000],
            })

    except requests.RequestException as exc:
        failed_product_records.append({
            "product_id": product_id,
            "http_status": None,
            "response_body": str(exc)[:4000],
        })

print(f"Successful product records: {len(all_product_records)}")
print(f"Failed product IDs: {len(failed_product_records)}")


# COMMAND ----------

# --------------- Write Products Bronze ---------------
if all_product_records:
    products_pdf = pd.DataFrame(all_product_records)

    for column_name in products_pdf.columns:
        if products_pdf[column_name].apply(lambda value: isinstance(value, (dict, list))).any():
            products_pdf[column_name] = products_pdf[column_name].apply(
                lambda value: json.dumps(value, ensure_ascii=False) if value is not None else None
            )

    products_df = spark.createDataFrame(products_pdf)

    (
        products_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(FQ_POI_PRODUCTS)
    )

    print(f"Written Products Bronze table: {FQ_POI_PRODUCTS}")
    print(f"Rows written: {products_df.count()}")
else:
    print("No successful Products API records were returned.")
    print("Products Bronze table was not overwritten.")


# COMMAND ----------

# --------------- Failed Product Reference Audit ---------------
if failed_product_records:
    failed_products_df = spark.createDataFrame(failed_product_records)
    display(failed_products_df.orderBy("product_id"))
else:
    print("No failed product references.")


# COMMAND ----------

# DBTITLE 1,Bronze Completeness Validation
# --------------- Validate Bronze Completeness ---------------
from pyspark.sql import functions as F

df_poi = spark.table(FQ_POINT_OF_INTEREST)
df_products = spark.table(FQ_POI_PRODUCTS)

# 1. All product_ids referenced in POI associated_products
all_poi_pids = (
    df_poi
    .select(
        F.col("location_id"), F.col("type"),
        F.explode_outer(
            F.from_json(F.col("associated_products"), "ARRAY<STRUCT<product_id: STRING>>")
        ).alias("ap")
    )
    .select("location_id", "type", F.col("ap.product_id").alias("product_id"))
    .filter(F.col("product_id").isNotNull())
)

total_refs = all_poi_pids.count()
unique_pids = all_poi_pids.select("product_id").distinct().count()
unique_locs = all_poi_pids.select("location_id").distinct().count()

# 2. Product_ids in bronze products table
bronze_pids = df_products.select(F.col("associated_products_product_id").alias("product_id")).distinct()
bronze_count = bronze_pids.count()

# 3. Failed product_ids (from Cell 6 audit)
failed_pids_set = {r["product_id"] for r in failed_product_records} if failed_product_records else set()

# 4. Orphaned: in POI but NOT in bronze AND NOT in failed audit
missing = (
    all_poi_pids.select("product_id").distinct()
    .join(bronze_pids, "product_id", "left_anti")
    .filter(~F.col("product_id").isin(list(failed_pids_set)))
)

# 5. Products per POI type breakdown
type_breakdown = (
    all_poi_pids
    .groupBy("type")
    .agg(
        F.count("*").alias("total_product_refs"),
        F.countDistinct("product_id").alias("unique_products"),
        F.countDistinct("location_id").alias("unique_locations"),
    )
    .orderBy("type")
)

print("=" * 60)
print("BRONZE COMPLETENESS VALIDATION")
print("=" * 60)
print(f"\nPOI Bronze table: {FQ_POINT_OF_INTEREST}")
print(f"  Total POI rows:                    {df_poi.count():,}")
print(f"  Distinct location_ids:             {df_poi.select('location_id').distinct().count():,}")
print(f"  Total product references:          {total_refs:,}")
print(f"  Unique product_ids referenced:     {unique_pids}")
print(f"\nProducts Bronze table: {FQ_POI_PRODUCTS}")
print(f"  Total product rows:                {df_products.count():,}")
print(f"  Unique product_ids in bronze:      {bronze_count}")
print(f"\nFailed Product API calls (HTTP 400): {len(failed_pids_set)}")
print(f"Unaccounted product_ids:             {missing.count()}")

if missing.count() > 0:
    print("\n ALERT: Some product_ids are neither in bronze nor in the failed audit!")
    display(missing)
else:
    print("\n ALL product_ids are accounted for (in bronze + failed audit = total referenced).")

print(f"\n--- Product references by POI type ---")
display(type_breakdown)

# COMMAND ----------

# MAGIC %md
# MAGIC # POI Finder Bronze Design Notes\n\n- The POI Bronze table stores every record returned by the POI Full API.\n- No deduplication by `location_id`, `type`, or any other location-level key is performed.\n- `associated_products` is retained as a JSON string so all product references remain available for Silver processing.\n- Products Bronze stores successful Products API responses and preserves the source product reference in `associated_products_product_id`.\n- Failed Products API calls are displayed as an audit output and are not fabricated as product master records.\n