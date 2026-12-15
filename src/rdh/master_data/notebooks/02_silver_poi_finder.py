# Databricks notebook source
# DBTITLE 1,Widgets
# --------------- Widgets ---------------
dbutils.widgets.text("catalog_name", "new_mobilities_and_marketing", "Catalog Name")
dbutils.widgets.text("bronze_schema", "ba_retaildatahub__d__bronze", "Bronze Schema")
dbutils.widgets.text("silver_schema", "ba_retaildatahub__d__silver", "Silver Schema")
dbutils.widgets.text("table_poi", "point_of_interest", "POI Table Name")
dbutils.widgets.text("table_products", "poi_products", "Products Table Name")
dbutils.widgets.text("table_silver", "poi_finder", "Silver Table Name")

# Catalog & Schema
CATALOG = dbutils.widgets.get("catalog_name")
SCHEMA_BRONZE = dbutils.widgets.get("bronze_schema")
SCHEMA_SILVER = dbutils.widgets.get("silver_schema")

# Fully qualified
FQ_POINT_OF_INTEREST = f"{CATALOG}.{SCHEMA_BRONZE}.{dbutils.widgets.get('table_poi')}"
FQ_POI_PRODUCTS = f"{CATALOG}.{SCHEMA_BRONZE}.{dbutils.widgets.get('table_products')}"
FQ_POI_FINDER_SILVER = f"{CATALOG}.{SCHEMA_SILVER}.{dbutils.widgets.get('table_silver')}"

print(f"  Catalog       : {CATALOG}")
print(f"  Bronze schema : {SCHEMA_BRONZE}")
print(f"  Silver schema : {SCHEMA_SILVER}")

# COMMAND ----------

# DBTITLE 1,Parse, Flatten and Normalize Bronze Data
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, ArrayType, StringType


def parse_json_columns(df):
    """Parse JSON string columns back to nested Spark types using schema_of_json."""
    for field in df.schema.fields:
        if field.dataType == StringType():
            sample = df.filter(
                F.col(field.name).rlike(r"^\s*[\{\[]")
            ).select(field.name).limit(1).first()
            if sample and sample[0]:
                try:
                    schema_str = spark.range(1).select(
                        F.schema_of_json(F.lit(sample[0]))
                    ).first()[0]
                    df = df.withColumn(
                        field.name, F.from_json(F.col(field.name), schema_str)
                    )
                except Exception:
                    pass  # Leave as string if schema inference fails
    return df


def flatten_df(df):
    """Recursively flatten all nested struct and array columns."""
    while True:
        fields = df.schema.fields
        complex_fields = [
            (f.name, f.dataType) for f in fields
            if isinstance(f.dataType, (StructType, ArrayType))
        ]
        if not complex_fields:
            break
        for field_name, dtype in complex_fields:
            if isinstance(dtype, StructType):
                expanded = [
                    F.col(f"{field_name}.{sf.name}").alias(f"{field_name}_{sf.name}")
                    for sf in dtype.fields
                ]
                df = df.select("*", *expanded).drop(field_name)
            elif isinstance(dtype, ArrayType):
                df = df.withColumn(field_name, F.explode_outer(F.col(field_name)))
    return df


def normalize_columns(df):
    """Lowercase all column names and cast every column to string."""
    df = df.withColumnsRenamed({c: c.lower() for c in df.columns})
    df = df.withColumns(
        {c: F.coalesce(F.col(c), F.lit(None)).cast("string") for c in df.columns}
    )
    return df


# --------------- Read and transform bronze POI ---------------
df_poi_raw = spark.table(FQ_POINT_OF_INTEREST)
df_poi = normalize_columns(flatten_df(parse_json_columns(df_poi_raw)))

# Handle duplicate location columns
if "business_location_id" in df_poi.columns:
    if "location_id" in df_poi.columns:
        df_poi = df_poi.withColumn(
            "location_id",
            F.coalesce(F.col("location_id"), F.col("business_location_id")),
        ).drop("business_location_id")
    else:
        df_poi = df_poi.withColumnRenamed("business_location_id", "location_id")

print(f"POI processed: {df_poi.count()} rows, {len(df_poi.columns)} columns")

# --------------- Read and transform bronze Products ---------------
df_products_raw = spark.table(FQ_POI_PRODUCTS)
df_products = normalize_columns(flatten_df(parse_json_columns(df_products_raw)))
print(f"Products processed: {df_products.count()} rows, {len(df_products.columns)} columns")

# COMMAND ----------

# DBTITLE 1,Merge Bronze to Silver
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# --------------- Join & transform (using parsed/flattened DataFrames from previous cell) ---------------
df_joined = df_poi.alias("f").join(
    df_products.alias("p"),
    F.col("f.associated_products_product_id") == F.col("p.id"),
    "left",
)

df_transformed = df_joined.select(
    F.col("f.id"),
    F.when(
        F.col("f.country").isNull() | (F.col("f.country") == F.lit("")),
        F.substring(F.col("f.location_id"), 1, 2),
    ).otherwise(F.col("f.country")).alias("country"),
    F.col("f.region"),
    F.col("f.location_id"),
    F.col("f.contractual_name").alias("Point_of_sales_name"),
    F.col("f.current_business_opening_status_code").alias("SS_Status_Code"),
    F.col("f.business_model_name").alias("business_model"),
    F.col("f.brand_name"),
    F.col("f.city"),
    F.col("f.zip_code"),
    F.col("f.street_address"),
    F.col("f.latitude"),
    F.col("f.longitude"),
    F.col("f.mobile"),
    F.col("f.mail"),
    F.col("p.category_code").alias("product_category_code"),
    F.col("p.sub_category_code").alias("product_sub_category_code"),
    F.col("p.category_label").alias("product_category_label"),
    F.col("p.sub_category_label").alias("product_sub_category_label"),
    F.col("f.type").alias("POI_Type"),
    F.col("f.business_opening_hours_periods_contractual"),
    F.col("f.business_opening_hours_periods_from"),
    F.col("f.business_opening_hours_periods_full_automate"),
    F.col("f.business_opening_hours_periods_id"),
    F.col("f.business_opening_hours_periods_main"),
    F.col("f.business_opening_hours_periods_name"),
    F.col("f.business_opening_hours_periods_to"),
    F.col("f.business_opening_hours_periods_opening_hours_closed"),
    F.col("f.business_opening_hours_periods_opening_hours_day_of_week"),
    F.col("f.business_opening_hours_periods_opening_hours_slots_closes_at"),
    F.col("f.business_opening_hours_periods_opening_hours_slots_number"),
    F.col("f.business_opening_hours_periods_opening_hours_slots_opens_at"),
    F.col("f.last_updated_date"),
)

# --------------- Deduplicate: keep latest per (location_id, POI_Type) ---------------
dedup_window = Window.partitionBy("location_id", "POI_Type").orderBy(
    F.col("last_updated_date").cast("timestamp").desc()
)

df_source = (
    df_transformed
    .withColumn("rn", F.row_number().over(dedup_window))
    .filter(F.col("rn") == 1)
    .drop("rn", "last_updated_date")
)

# --------------- Delta MERGE into silver ---------------
target_table = DeltaTable.forName(spark, FQ_POI_FINDER_SILVER)

merge_condition = (
    (F.col("target.location_id") == F.col("source.location_id"))
    & (F.col("target.POI_Type") == F.col("source.POI_Type"))
)

# Columns to set on MATCHED update (all except merge keys)
update_cols = [c for c in df_source.columns if c not in ("location_id", "POI_Type")]
update_set = {c: F.col(f"source.{c}") for c in update_cols}
update_set["Date_modification"] = F.current_timestamp()

# Columns to set on NOT MATCHED insert
insert_values = {c: F.col(f"source.{c}") for c in df_source.columns}
insert_values["Date_creation"] = F.current_timestamp()
insert_values["Date_modification"] = F.current_timestamp()

(
    target_table.alias("target")
    .merge(df_source.alias("source"), merge_condition)
    .whenMatchedUpdate(set=update_set)
    .whenNotMatchedInsert(values=insert_values)
    .execute()
)

print(f"Merge completed into {FQ_POI_FINDER_SILVER}")