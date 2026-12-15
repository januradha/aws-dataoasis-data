# Databricks notebook source
# DBTITLE 1,Imports
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# DBTITLE 1,WIDGETS
dbutils.widgets.text(
    "catalog_name",
    "new_mobilities_and_marketing",
    "Catalog"
)

dbutils.widgets.text(
    "silver_schema_name",
    "ba_retaildatahub__d__silver",
    "Silver Schema"
)

dbutils.widgets.text(
    "gold_schema_name",
    "ba_retaildatahub__d__gold",
    "Gold Schema"
)

dbutils.widgets.text(
    "source_table_name",
    "gb_product_segmentation",
    "Source Table"
)

dbutils.widgets.text(
    "target_table_name",
    "dim_product_segmentation",
    "Target Table"
)


# ============================================================
# TABLE PATHS
# ============================================================

catalog_name = dbutils.widgets.get("catalog_name")
silver_schema_name = dbutils.widgets.get("silver_schema_name")
gold_schema_name = dbutils.widgets.get("gold_schema_name")
source_table_name = dbutils.widgets.get("source_table_name")
target_table_name = dbutils.widgets.get("target_table_name")

source_table = (
    f"{catalog_name}.{silver_schema_name}.{source_table_name}"
)

target_table = (
    f"{catalog_name}.{gold_schema_name}.{target_table_name}"
)


# COMMAND ----------

# DBTITLE 1,Source Mapping
# ============================================================
# READ AND MAP SILVER SOURCE TO GOLD
# ============================================================

source_df = (
    spark.table(source_table)
    .select(
        F.col("GN5").alias("product_level5_code"),
        F.col("Niveau_5_-_FR").alias("product_level5_fr"),
        F.col("Level_5_-_EN").alias("product_level5_en"),

        F.col("GN4").alias("product_level4_code"),
        F.col("Niveau_4_-_FR").alias("product_level4_fr"),
        F.col("Level_4_-_EN").alias("product_level4_en"),

        F.col("GN3").alias("product_level3_code"),
        F.col("Niveau_3_-_FR").alias("product_level3_fr"),
        F.col("Level_3_-_EN").alias("product_level3_en"),

        F.col("GN2").alias("product_level2_code"),
        F.col("Niveau_2_-_FR").alias("product_level2_fr"),
        F.col("Level_2_-_EN").alias("product_level2_en"),

        F.col("GN1").alias("product_level1_code"),
        F.col("Niveau_1_-_FR").alias("product_level1_fr"),
        F.col("Leve_1_-_EN").alias("product_level1_en"),

        F.lit("NULL").alias("data_source")
    )
)


# COMMAND ----------

# DBTITLE 1,Surrogate Key Generation
# ============================================================
# READ EXISTING GOLD KEYS
# ============================================================

target_keys_df = (
    spark.table(target_table)
    .select(
        "product_segmentation_key",
        "product_level5_code"
    )
)

max_key = (
    spark.table(target_table)
    .agg(
        F.coalesce(
            F.max("product_segmentation_key"),
            F.lit(0)
        ).alias("max_key")
    )
    .first()["max_key"]
)


# ============================================================
# EXISTING RECORDS
# ============================================================

existing_df = (
    source_df
    .join(
        target_keys_df,
        on="product_level5_code",
        how="inner"
    )
)


# ============================================================
# NEW RECORDS
# ============================================================

new_df = (
    source_df
    .join(
        target_keys_df,
        on="product_level5_code",
        how="left_anti"
    )
)

# ============================================================
# GENERATE SURROGATE KEYS ONLY FOR NEW RECORDS
# ============================================================

new_df = (
    new_df
    .withColumn(
        "product_segmentation_key",
        (
            F.lit(max_key)
            + F.row_number().over(
                Window.orderBy("product_level5_code")
            )
        ).cast("int")
    )
)


# COMMAND ----------

# DBTITLE 1,Upsert
# ============================================================
# PREPARE MERGE SOURCE
# ============================================================

merge_source_df = (
    existing_df
    .unionByName(new_df)
    .filter(F.col("product_level5_code").isNotNull())
    .dropDuplicates(["product_level5_code"])
)

merge_source_df.createOrReplaceTempView(
    "dim_product_segmentation_merge_source"
)


# ============================================================
# UPSERT INTO GOLD
# ============================================================

spark.sql(f"""
MERGE INTO {target_table} AS target

USING dim_product_segmentation_merge_source AS source

ON target.product_level5_code = source.product_level5_code

WHEN MATCHED THEN UPDATE SET

    target.product_level5_fr = source.product_level5_fr,
    target.product_level5_en = source.product_level5_en,

    target.product_level4_code = source.product_level4_code,
    target.product_level4_fr = source.product_level4_fr,
    target.product_level4_en = source.product_level4_en,

    target.product_level3_code = source.product_level3_code,
    target.product_level3_fr = source.product_level3_fr,
    target.product_level3_en = source.product_level3_en,

    target.product_level2_code = source.product_level2_code,
    target.product_level2_fr = source.product_level2_fr,
    target.product_level2_en = source.product_level2_en,

    target.product_level1_code = source.product_level1_code,
    target.product_level1_fr = source.product_level1_fr,
    target.product_level1_en = source.product_level1_en,

    target.data_source = source.data_source,
    target.effective_to_date = NULL,
    target.is_active = TRUE

WHEN NOT MATCHED THEN INSERT (

    product_segmentation_key,

    product_level5_code,
    product_level5_fr,
    product_level5_en,

    product_level4_code,
    product_level4_fr,
    product_level4_en,

    product_level3_code,
    product_level3_fr,
    product_level3_en,

    product_level2_code,
    product_level2_fr,
    product_level2_en,

    product_level1_code,
    product_level1_fr,
    product_level1_en,

    data_source,
    effective_from_date,
    effective_to_date,
    is_active

)

VALUES (

    source.product_segmentation_key,

    source.product_level5_code,
    source.product_level5_fr,
    source.product_level5_en,

    source.product_level4_code,
    source.product_level4_fr,
    source.product_level4_en,

    source.product_level3_code,
    source.product_level3_fr,
    source.product_level3_en,

    source.product_level2_code,
    source.product_level2_fr,
    source.product_level2_en,

    source.product_level1_code,
    source.product_level1_fr,
    source.product_level1_en,

    source.data_source,
    CURRENT_DATE(),
    NULL,
    TRUE
)
""")


# COMMAND ----------

# DBTITLE 1,Validation
# ============================================================
# VALIDATION
# ============================================================

final_df = spark.table(target_table)

print("==============================================")
print("DIM_PRODUCT_SEGMENTATION UPSERT COMPLETED")
print("==============================================")
print(f"Source records : {source_df.count()}")
print(f"Existing       : {existing_df.count()}")
print(f"New            : {new_df.count()}")
print(f"Gold records   : {final_df.count()}")
print("==============================================")
