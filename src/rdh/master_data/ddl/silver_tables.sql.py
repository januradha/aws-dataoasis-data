# Databricks notebook source
# DBTITLE 1,gb_product_segmentation
# ============================================================
# CREATE SILVER PRODUCT SEGMENTATION TABLE
# ============================================================

TABLE_NAME_FULL_SILVER = (
    "new_mobilities_and_marketing."
    "ba_retaildatahub__d__silver."
    "gb_product_segmentation"
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_SILVER}
    (
        GN1 STRING NOT NULL,
        `Niveau_1_-_FR` STRING,
        `Leve_1_-_EN` STRING,
        GN2 STRING NOT NULL,
        `Niveau_2_-_FR` STRING,
        `Level_2_-_EN` STRING,
        GN3 STRING NOT NULL,
        `Niveau_3_-_FR` STRING,
        `Level_3_-_EN` STRING,
        GN4 STRING NOT NULL,
        `Niveau_4_-_FR` STRING,
        `Level_4_-_EN` STRING,
        GN5 STRING NOT NULL,
        `Niveau_5_-_FR` STRING,
        `Level_5_-_EN` STRING
    )
    USING DELTA
""")

print("Silver table created or already exists:", TABLE_NAME_FULL_SILVER)

# COMMAND ----------

# DBTITLE 1,gb_product_link
# ============================================================
# CREATE SILVER PRODUCT LINK TABLE
# ============================================================

TABLE_NAME_FULL_SILVER = (
    "new_mobilities_and_marketing."
    "ba_retaildatahub__d__silver."
    "gb_product_link"
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_SILVER}
    (
        GN5 STRING NOT NULL,
        `Niveau_5_-_FR` STRING,
        `Level_5_-_EN` STRING,
        ON3 STRING NOT NULL,
        `O_Niveau_3_-_FR` STRING,
        `O_Level_3_-_EN` STRING,
        BN6 STRING NOT NULL,
        `B_Niveau_6` STRING
    )
    USING DELTA
""")

print("Silver table created or already exists:", TABLE_NAME_FULL_SILVER)
