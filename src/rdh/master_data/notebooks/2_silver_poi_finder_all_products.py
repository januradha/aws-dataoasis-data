# Databricks notebook source
# DBTITLE 1,Widgets
# --------------- Widgets ---------------
dbutils.widgets.text("catalog_name", "new_mobilities_and_marketing", "Catalog Name")
dbutils.widgets.text("bronze_schema", "ba_retaildatahub__a__bronze", "Bronze Schema")
dbutils.widgets.text("silver_schema", "ba_retaildatahub__a__silver", "Silver Schema")
dbutils.widgets.text("table_poi", "poi_finder_details", "POI Bronze Table Name")
dbutils.widgets.text("table_products", "poi_finder_products", "Products Bronze Table Name")
dbutils.widgets.text("table_poi_details", "poi_finder_details", "Silver POI Details Table")
dbutils.widgets.text("table_poi_products", "poi_finder_products", "Silver POI Products Table")

print("Widgets initialized")

# COMMAND ----------

# DBTITLE 1,Configuration
# --------------- Configuration ---------------
from pyspark.sql import functions as F

CATALOG = dbutils.widgets.get("catalog_name")
SCHEMA_BRONZE = dbutils.widgets.get("bronze_schema")
SCHEMA_SILVER = dbutils.widgets.get("silver_schema")

# Bronze sources
FQ_POINT_OF_INTEREST = f"{CATALOG}.{SCHEMA_BRONZE}.{dbutils.widgets.get('table_poi')}"
FQ_POI_PRODUCTS = f"{CATALOG}.{SCHEMA_BRONZE}.{dbutils.widgets.get('table_products')}"

# Silver targets (two tables)
FQ_POI_DETAILS = f"{CATALOG}.{SCHEMA_SILVER}.{dbutils.widgets.get('table_poi_details')}"
FQ_POI_PRODUCTS_ASSOC = f"{CATALOG}.{SCHEMA_SILVER}.{dbutils.widgets.get('table_poi_products')}"

print(f"Bronze POI           : {FQ_POINT_OF_INTEREST}")
print(f"Bronze Products      : {FQ_POI_PRODUCTS}")
print(f"Silver POI Details   : {FQ_POI_DETAILS}")
print(f"Silver POI Products  : {FQ_POI_PRODUCTS_ASSOC}")


# COMMAND ----------

# DBTITLE 1,Silver Table 1 — POI Details (location_id, type)
# --------------- Silver Table 1: POI Details ---------------
# Grain: one row per (location_id, type)
# Contains station attributes only — no product columns, no explode.
df_poi_raw = spark.table(FQ_POINT_OF_INTEREST)

# Select POI attribute columns, drop the nested associated_products JSON
df_poi_details = (
    df_poi_raw
    .drop("associated_products")
    .withColumn("Date_modification", F.current_timestamp())
)

print(f"POI Details rows (location_id, type grain): {df_poi_details.count()}")
print(f"Distinct location_ids: {df_poi_details.select('location_id').distinct().count()}")


# COMMAND ----------

# DBTITLE 1,Silver Table 2 — POI Products Association (location_id, type, product_id)
# --------------- Silver Table 2: POI Products Association ---------------
# Grain: one row per (location_id, type, product_id)
# Explode associated_products to get every product reference per POI,
# including commercial_start_date and commercial_end_date from the POI API.
# Then LEFT JOIN to bronze products for master data (category, code, etc.).

product_ref_schema = "ARRAY<STRUCT<product_id: STRING, commercial_start_date: STRING, commercial_end_date: STRING>>"

df_products_bronze = spark.table(FQ_POI_PRODUCTS)

# Explode: one row per (location_id, type, product reference)
df_exploded = (
    df_poi_raw
    .select(
        F.col("location_id"),
        F.col("type"),
        F.col("country"),
        F.explode_outer(
            F.from_json(F.col("associated_products"), product_ref_schema)
        ).alias("ap")
    )
    .select(
        "location_id", "type", "country",
        F.col("ap.product_id").alias("product_id"),
        F.col("ap.commercial_start_date").alias("commercial_start_date"),
        F.col("ap.commercial_end_date").alias("commercial_end_date"),
    )
)

# LEFT JOIN to bronze products for master data
product_cols = set(f.name for f in df_products_bronze.schema.fields)

def pick_col(alias, candidates):
    for c in candidates:
        if c in product_cols:
            return F.col(f"{alias}.`{c}`")
    return F.lit(None)

df_poi_products = (
    df_exploded.alias("e")
    .join(
        df_products_bronze.alias("p"),
        F.col("e.product_id") == F.col("p.associated_products_product_id"),
        "left",
    )
    .select(
        F.col("e.location_id"),
        F.col("e.type"),
        F.col("e.country"),
        F.col("e.product_id"),
        F.col("e.commercial_start_date"),
        F.col("e.commercial_end_date"),
        pick_col("p", ["id", "product_id"]).alias("product_master_id"),
        pick_col("p", ["code", "product_code"]).alias("product_code"),
        pick_col("p", ["category_code", "category"]).alias("product_category_code"),
        pick_col("p", ["sub_category_code", "sub_category"]).alias("product_sub_category_code"),
        pick_col("p", ["category_label", "category_name"]).alias("product_category_label"),
        pick_col("p", ["sub_category_label", "sub_category_name"]).alias("product_sub_category_label"),
    )
    .withColumn("product_match_status",
        F.when(F.col("product_id").isNull(), F.lit("NO_PRODUCT_REFERENCE"))
         .when(F.col("product_master_id").isNull(), F.lit("UNMATCHED_PRODUCT"))
         .otherwise(F.lit("MATCHED_PRODUCT"))
    )
    .withColumn("Date_modification", F.current_timestamp())
)

print(f"POI Products Association rows: {df_poi_products.count()}")


# COMMAND ----------

# DBTITLE 1,Write Both Silver Tables
# --------------- Write Both Silver Tables ---------------

# Table 1: POI Details — station attributes at (location_id, type) grain
df_poi_details.write.format("delta").mode("overwrite").option("overwriteSchema", "false").saveAsTable(FQ_POI_DETAILS)
print(f"Written: {FQ_POI_DETAILS} — {df_poi_details.count():,} rows")

# Table 2: POI Products — product associations at (location_id, type, product_id) grain
df_poi_products.write.format("delta").mode("overwrite").option("overwriteSchema", "false").saveAsTable(FQ_POI_PRODUCTS_ASSOC)
print(f"Written: {FQ_POI_PRODUCTS_ASSOC} — {df_poi_products.count():,} rows")


# COMMAND ----------

# DBTITLE 1,Validation — Counts, Grain Check, Join Integrity
# --------------- Validation ---------------
df_det = spark.table(FQ_POI_DETAILS)
df_prod = spark.table(FQ_POI_PRODUCTS_ASSOC)

# 1. Grain check — poi_details must be unique on (location_id, type)
detail_dupes = (
    df_det.groupBy("location_id", "type").count()
    .filter(F.col("count") > 1).count()
)

# 2. Referential integrity — every product row should join back to a details row
orphan_products = (
    df_prod.alias("p")
    .join(df_det.alias("d"),
          (F.col("p.location_id") == F.col("d.location_id")) &
          (F.col("p.type") == F.col("d.type")),
          "left_anti")
    .count()
)

print("=" * 60)
print("SILVER VALIDATION")
print("=" * 60)
print(f"\npoi_details  : {df_det.count():,} rows  |  Distinct locations: {df_det.select('location_id').distinct().count():,}")
print(f"poi_products : {df_prod.count():,} rows  |  Distinct products: {df_prod.select('product_id').distinct().count()}")
print(f"\nGrain check (location_id, type) duplicates in poi_details: {detail_dupes}")
print(f"Orphan product rows (no matching poi_details):            {orphan_products}")

if detail_dupes == 0 and orphan_products == 0:
    print("\n\u2705 Both tables pass validation.")
else:
    if detail_dupes > 0:
        print(f"\n\u26a0\ufe0f  poi_details has {detail_dupes} duplicate (location_id, type) pairs!")
    if orphan_products > 0:
        print(f"\n\u26a0\ufe0f  {orphan_products} product rows have no matching poi_details row!")

print("\n--- Product match status ---")
display(df_prod.groupBy("product_match_status").count().orderBy("product_match_status"))

print("--- POI type breakdown (poi_details) ---")
display(df_det.groupBy("type").count().orderBy("type"))

print("--- POI type breakdown (poi_products) ---")
display(
    df_prod.groupBy("type")
    .agg(
        F.count("*").alias("rows"),
        F.countDistinct("location_id").alias("locations"),
        F.countDistinct("product_id").alias("products"),
    )
    .orderBy("type")
)


# COMMAND ----------

# DBTITLE 1,Sample — NF007083 Join Verification
# --------------- Sample: NF007083 Join Verification ---------------
# Verify the two-table design works for the site we investigated earlier.
print("=== NF007083 in poi_details (station attributes) ===")
display(
    df_det.filter("location_id = 'NF007083'")
    .select("location_id", "type", "contractual_name", "brand_name", "city", "country")
)

print("\n=== NF007083 in poi_products (all associated products) ===")
display(
    df_prod.filter("location_id = 'NF007083'")
    .select("location_id", "type", "product_id", "product_code",
            "product_category_code", "product_sub_category_code",
            "commercial_start_date", "commercial_end_date",
            "product_match_status")
    .orderBy("type", "product_code")
)
