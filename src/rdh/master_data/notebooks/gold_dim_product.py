# Databricks notebook source
# ============================================================
# WIDGETS
# ============================================================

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
    "oasis_table_name",
    "article",
    "OASIS Table"
)

dbutils.widgets.text(
    "bbl_table_name",
    "bbl_articles",
    "BBL Table"
)

dbutils.widgets.text(
    "target_table_name",
    "dim_product",
    "Target Table"
)


# ============================================================
# GET WIDGET VALUES
# ============================================================

catalog_name = dbutils.widgets.get("catalog_name")
silver_schema_name = dbutils.widgets.get("silver_schema_name")
gold_schema_name = dbutils.widgets.get("gold_schema_name")

oasis_table_name = dbutils.widgets.get("oasis_table_name")
bbl_table_name = dbutils.widgets.get("bbl_table_name")
target_table_name = dbutils.widgets.get("target_table_name")


# ============================================================
# FULL TABLE NAMES
# ============================================================

oasis_table = f"{catalog_name}.{silver_schema_name}.{oasis_table_name}"
bbl_table = f"{catalog_name}.{silver_schema_name}.{bbl_table_name}"
target_table = f"{catalog_name}.{gold_schema_name}.{target_table_name}"

print(f"OASIS  : {oasis_table}")
print(f"BBL    : {bbl_table}")
print(f"TARGET : {target_table}")

# COMMAND ----------

# DBTITLE 1,Imports
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# DBTITLE 1,Read and normalize oasis and bbl
oasis_df = (
    spark.table(oasis_table)
    .select(
        F.col("reference").alias("product_code"),
        F.col("barcode").alias("barcode"),
        F.col("articlelabel").alias("product_label"),
        F.col("country_code").alias("country_code"),

        F.lit(None).cast("string").alias("family_code"),
        F.lit(None).cast("string").alias("segment_code"),

        F.lit(None).cast("boolean").alias("is_premium_price_flag"),
        F.lit(None).cast("boolean").alias("is_national_brand_flag"),
        F.lit(None).cast("boolean").alias("is_distributor_brand_flag"),
        F.lit(None).cast("string").alias("vat_rate_code"),

        # OASIS dates are Silver audit columns
        F.lit(None).cast("timestamp").alias("product_created_at"),

        F.lit(None).cast("string").alias("creating_application_code"),
        F.lit(None).cast("boolean").alias("is_generic_product_flag"),
        F.lit(None).cast("boolean").alias("is_transfer_pricing_flag"),
        F.lit(None).cast("string").alias("euro_data_type_code"),
        F.lit(None).cast("string").alias("mnemonic_label"),
        F.lit(None).cast("double").alias("conversion_factor"),
        F.lit(None).cast("boolean").alias("is_price_indexed_flag"),
        F.lit(None).cast("double").alias("last_unit_price_incl_tax"),
        F.lit(None).cast("timestamp").alias("last_sale_date"),
        F.lit(None).cast("string").alias("industrial_label"),
        F.lit(None).cast("string").alias("capacity_description"),

        F.lit(None).cast("timestamp").alias("product_modified_at"),

        F.lit(None).cast("string").alias("geo_zone_1_code"),
        F.lit(None).cast("string").alias("geo_zone_2_code"),
        F.lit(None).cast("string").alias("geo_zone_3_code"),
        F.lit(None).cast("string").alias("family_group_code"),
        F.lit(None).cast("string").alias("modifying_application_code"),
        F.lit(None).cast("string").alias("eso_item_id"),
        F.lit(None).cast("string").alias("geo_zone_4_code"),
        F.lit(None).cast("string").alias("geo_zone_5_code"),
        F.lit(None).cast("string").alias("product_status_code"),
        F.lit(None).cast("timestamp").alias("status_updated_at"),
        F.lit(None).cast("string").alias("capacity_unit"),
        F.lit(None).cast("string").alias("core_module_code"),
        F.lit(None).cast("boolean").alias("is_essential_flag"),
        F.lit(None).cast("boolean").alias("is_innovation_flag"),
        F.lit(None).cast("boolean").alias("is_collection_plan_flag"),
        F.lit(None).cast("double").alias("retail_price_incl_tax"),
        F.lit(None).cast("string").alias("collection_plan_year"),
        F.lit(None).cast("boolean").alias("is_technical_flag"),
        F.lit(None).cast("timestamp").alias("daily_export_at"),
        F.lit(None).cast("timestamp").alias("focus_export_at"),
        F.lit(None).cast("string").alias("geo_zone_6_code"),
        F.lit(None).cast("string").alias("geo_zone_7_code"),
        F.lit(None).cast("string").alias("geo_zone_8_code"),

        F.col("subfamilycode").alias("subfamily_code"),
        F.col("subfamily").alias("subfamily_label"),

        F.col("consignment").alias("is_consignment_flag"),
        F.col("poicodesap").alias("station_code_sap"),
        F.col("islocal").alias("is_local_flag"),

        F.lit("OASIS").alias("data_source")
    )
)


# ============================================================
# 4. BBL -> GOLD MAPPING
# ============================================================

bbl_df = (
    spark.table(bbl_table)
    .select(
        F.col("CD_ARTICLEINT").alias("product_code"),
        F.col("CD_GENCODEPRD").alias("barcode"),
        F.col("LIB_ARTICLEPRD").alias("product_label"),
        F.col("COUNTRY_CODE").alias("country_code"),

        F.col("CD_FAMILLEELF").alias("family_code"),
        F.col("CD_SEGMENTPRD").alias("segment_code"),

        # BBL indicators are Y/N
        F.when(
            F.upper(F.trim(F.col("IND_PREMPRIXPRD"))) == "Y", True
        ).when(
            F.upper(F.trim(F.col("IND_PREMPRIXPRD"))) == "N", False
        ).otherwise(None).alias("is_premium_price_flag"),

        F.when(
            F.upper(F.trim(F.col("IND_MARQNATIOPRD"))) == "Y", True
        ).when(
            F.upper(F.trim(F.col("IND_MARQNATIOPRD"))) == "N", False
        ).otherwise(None).alias("is_national_brand_flag"),

        F.when(
            F.upper(F.trim(F.col("IND_MARQDISTRPRD"))) == "Y", True
        ).when(
            F.upper(F.trim(F.col("IND_MARQDISTRPRD"))) == "N", False
        ).otherwise(None).alias("is_distributor_brand_flag"),

        F.col("CD_TAUXTVA").alias("vat_rate_code"),

        F.col("DT_CREATION").alias("product_created_at"),
        F.col("CD_APPLICREAT").alias("creating_application_code"),

        F.when(
            F.upper(F.trim(F.col("IND_ARTGENERIQUE"))) == "Y", True
        ).when(
            F.upper(F.trim(F.col("IND_ARTGENERIQUE"))) == "N", False
        ).otherwise(None).alias("is_generic_product_flag"),

        F.when(
            F.upper(F.trim(F.col("IND_TRANSFERTART"))) == "Y", True
        ).when(
            F.upper(F.trim(F.col("IND_TRANSFERTART"))) == "N", False
        ).otherwise(None).alias("is_transfer_pricing_flag"),

        F.col("CD_TYPEEURODATA").alias("euro_data_type_code"),
        F.col("LIB_MNEMONIQUE").alias("mnemonic_label"),
        F.col("MT_FACTEURCONV").alias("conversion_factor"),

        F.when(
            F.upper(F.trim(F.col("IND_INDICEPRIX"))) == "Y", True
        ).when(
            F.upper(F.trim(F.col("IND_INDICEPRIX"))) == "N", False
        ).otherwise(None).alias("is_price_indexed_flag"),

        F.col("MT_DERNIERPU_TTC").alias("last_unit_price_incl_tax"),
        F.col("DT_DERNIERVENTE").alias("last_sale_date"),
        F.col("LIB_INDUSTRIEL").alias("industrial_label"),
        F.col("LIB_CONTENANCE").alias("capacity_description"),

        F.col("DT_MODIF").alias("product_modified_at"),

        F.col("CD_ZONE1").alias("geo_zone_1_code"),
        F.col("CD_ZONE2").alias("geo_zone_2_code"),
        F.col("CD_ZONE3").alias("geo_zone_3_code"),
        F.col("CD_FAMILLEGR").alias("family_group_code"),
        F.col("CD_APPLIMODIF").alias("modifying_application_code"),
        F.col("CD_ITEMIDESO").alias("eso_item_id"),
        F.col("CD_ZONE4").alias("geo_zone_4_code"),
        F.col("CD_ZONE5").alias("geo_zone_5_code"),
        F.col("CD_STATUT").alias("product_status_code"),
        F.col("DT_STATUT").alias("status_updated_at"),
        F.col("LIB_CONTENANCE_UNITE").alias("capacity_unit"),
        F.col("CD_SOCLE_MODULE").alias("core_module_code"),

        F.when(
            F.upper(F.trim(F.col("IND_ESSENTIEL"))) == "Y", True
        ).when(
            F.upper(F.trim(F.col("IND_ESSENTIEL"))) == "N", False
        ).otherwise(None).alias("is_essential_flag"),

        F.when(
            F.upper(F.trim(F.col("IND_INNOVATION"))) == "Y", True
        ).when(
            F.upper(F.trim(F.col("IND_INNOVATION"))) == "N", False
        ).otherwise(None).alias("is_innovation_flag"),

        F.when(
            F.upper(F.trim(F.col("IND_PLAN_COLLECTION"))) == "Y", True
        ).when(
            F.upper(F.trim(F.col("IND_PLAN_COLLECTION"))) == "N", False
        ).otherwise(None).alias("is_collection_plan_flag"),

        F.col("MT_PVC_TTC").alias("retail_price_incl_tax"),
        F.col("DT_AAAA_PLAN_COLLECTION").alias("collection_plan_year"),

        F.when(
            F.upper(F.trim(F.col("IND_TECHNIQUE"))) == "Y", True
        ).when(
            F.upper(F.trim(F.col("IND_TECHNIQUE"))) == "N", False
        ).otherwise(None).alias("is_technical_flag"),

        F.col("DT_EXPORT_FLUX_QUOTIDIEN").alias("daily_export_at"),
        F.col("DT_EXPORT_FLUX_FOCUS").alias("focus_export_at"),

        F.col("CD_ZONE6").alias("geo_zone_6_code"),
        F.col("CD_ZONE7").alias("geo_zone_7_code"),
        F.col("CD_ZONE8").alias("geo_zone_8_code"),

        F.lit(None).cast("string").alias("subfamily_code"),
        F.lit(None).cast("string").alias("subfamily_label"),
        F.lit(None).cast("boolean").alias("is_consignment_flag"),
        F.lit(None).cast("string").alias("station_code_sap"),
        F.lit(None).cast("boolean").alias("is_local_flag"),

        F.lit("BBL").alias("data_source")
    )
)

# ============================================================
# COMBINE OASIS + BBL
# ============================================================

source_df = oasis_df.unionByName(bbl_df)


# COMMAND ----------

# DBTITLE 1,business key validation
# ============================================================
# SOURCE BUSINESS-KEY VALIDATION
# ============================================================

duplicate_product_code_df = (
    source_df
    .groupBy("product_code")
    .count()
    .filter(F.col("count") > 1)
)

duplicate_count = duplicate_product_code_df.count()

if duplicate_count > 0:
    raise ValueError(
        f"Source validation failed: {duplicate_count} "
        f"duplicate product_code values found after combining "
        f"OASIS and BBL. Gold deduplication is not performed."
    )



# COMMAND ----------

# DBTITLE 1,Surrogate key generation
# ============================================================
# READ EXISTING GOLD KEYS
# ============================================================

target_keys_df = (
    spark.table(target_table)
    .select(
        "product_key",
        "product_code"
    )
)

max_product_key = (
    spark.table(target_table)
    .agg(
        F.coalesce(
            F.max("product_key"),
            F.lit(0)
        ).alias("max_product_key")
    )
    .first()["max_product_key"]
)


# ============================================================
# EXISTING PRODUCTS
# ============================================================

existing_df = (
    source_df
    .join(
        target_keys_df,
        on="product_code",
        how="inner"
    )
)


# ============================================================
# NEW PRODUCTS
# ============================================================

new_df = (
    source_df
    .join(
        target_keys_df,
        on="product_code",
        how="left_anti"
    )
)


# ============================================================
# GENERATE SURROGATE KEYS ONLY FOR NEW PRODUCTS
# ============================================================

new_df = (
    new_df
    .withColumn(
        "product_key",
        (
            F.lit(max_product_key)
            + F.row_number().over(
                Window.orderBy("product_code")
            )
        ).cast("int")
    )
)



# COMMAND ----------

# DBTITLE 1,upsert
# ============================================================
# PREPARE MERGE SOURCE
# ============================================================

merge_source_df = (
    existing_df
    .unionByName(new_df)
)

merge_source_df.createOrReplaceTempView(
    "dim_product_merge_source"
)


# ============================================================
# UPSERT + DEACTIVATION
# ============================================================

spark.sql(f"""
MERGE INTO {target_table} AS target

USING dim_product_merge_source AS source

ON target.product_code = source.product_code


WHEN MATCHED THEN UPDATE SET

    target.barcode = source.barcode,
    target.product_label = source.product_label,
    target.country_code = source.country_code,

    target.family_code = source.family_code,
    target.segment_code = source.segment_code,

    target.is_premium_price_flag = source.is_premium_price_flag,
    target.is_national_brand_flag = source.is_national_brand_flag,
    target.is_distributor_brand_flag = source.is_distributor_brand_flag,

    target.vat_rate_code = source.vat_rate_code,
    target.product_created_at = source.product_created_at,
    target.creating_application_code = source.creating_application_code,

    target.is_generic_product_flag = source.is_generic_product_flag,
    target.is_transfer_pricing_flag = source.is_transfer_pricing_flag,
    target.euro_data_type_code = source.euro_data_type_code,
    target.mnemonic_label = source.mnemonic_label,
    target.conversion_factor = source.conversion_factor,
    target.is_price_indexed_flag = source.is_price_indexed_flag,

    target.last_unit_price_incl_tax = source.last_unit_price_incl_tax,
    target.last_sale_date = source.last_sale_date,
    target.industrial_label = source.industrial_label,
    target.capacity_description = source.capacity_description,
    target.product_modified_at = source.product_modified_at,

    target.geo_zone_1_code = source.geo_zone_1_code,
    target.geo_zone_2_code = source.geo_zone_2_code,
    target.geo_zone_3_code = source.geo_zone_3_code,
    target.family_group_code = source.family_group_code,
    target.modifying_application_code = source.modifying_application_code,
    target.eso_item_id = source.eso_item_id,
    target.geo_zone_4_code = source.geo_zone_4_code,
    target.geo_zone_5_code = source.geo_zone_5_code,
    target.product_status_code = source.product_status_code,
    target.status_updated_at = source.status_updated_at,
    target.capacity_unit = source.capacity_unit,
    target.core_module_code = source.core_module_code,

    target.is_essential_flag = source.is_essential_flag,
    target.is_innovation_flag = source.is_innovation_flag,
    target.is_collection_plan_flag = source.is_collection_plan_flag,
    target.retail_price_incl_tax = source.retail_price_incl_tax,
    target.collection_plan_year = source.collection_plan_year,
    target.is_technical_flag = source.is_technical_flag,

    target.daily_export_at = source.daily_export_at,
    target.focus_export_at = source.focus_export_at,

    target.geo_zone_6_code = source.geo_zone_6_code,
    target.geo_zone_7_code = source.geo_zone_7_code,
    target.geo_zone_8_code = source.geo_zone_8_code,

    target.subfamily_code = source.subfamily_code,
    target.subfamily_label = source.subfamily_label,
    target.is_consignment_flag = source.is_consignment_flag,
    target.station_code_sap = source.station_code_sap,
    target.is_local_flag = source.is_local_flag,

    target.data_source = source.data_source,

    target.effective_to_date = NULL,
    target.is_active = TRUE


WHEN NOT MATCHED THEN INSERT (

    product_key,
    product_code,
    barcode,
    product_label,
    country_code,

    family_code,
    segment_code,

    is_premium_price_flag,
    is_national_brand_flag,
    is_distributor_brand_flag,
    vat_rate_code,

    product_created_at,
    creating_application_code,
    is_generic_product_flag,
    is_transfer_pricing_flag,
    euro_data_type_code,
    mnemonic_label,
    conversion_factor,
    is_price_indexed_flag,
    last_unit_price_incl_tax,
    last_sale_date,
    industrial_label,
    capacity_description,
    product_modified_at,

    geo_zone_1_code,
    geo_zone_2_code,
    geo_zone_3_code,
    family_group_code,
    modifying_application_code,
    eso_item_id,
    geo_zone_4_code,
    geo_zone_5_code,

    product_status_code,
    status_updated_at,
    capacity_unit,
    core_module_code,

    is_essential_flag,
    is_innovation_flag,
    is_collection_plan_flag,
    retail_price_incl_tax,
    collection_plan_year,
    is_technical_flag,

    daily_export_at,
    focus_export_at,

    geo_zone_6_code,
    geo_zone_7_code,
    geo_zone_8_code,

    subfamily_code,
    subfamily_label,
    is_consignment_flag,
    station_code_sap,
    is_local_flag,

    data_source,
    effective_from_date,
    effective_to_date,
    is_active
)

VALUES (

    source.product_key,
    source.product_code,
    source.barcode,
    source.product_label,
    source.country_code,

    source.family_code,
    source.segment_code,

    source.is_premium_price_flag,
    source.is_national_brand_flag,
    source.is_distributor_brand_flag,
    source.vat_rate_code,

    source.product_created_at,
    source.creating_application_code,
    source.is_generic_product_flag,
    source.is_transfer_pricing_flag,
    source.euro_data_type_code,
    source.mnemonic_label,
    source.conversion_factor,
    source.is_price_indexed_flag,
    source.last_unit_price_incl_tax,
    source.last_sale_date,
    source.industrial_label,
    source.capacity_description,
    source.product_modified_at,

    source.geo_zone_1_code,
    source.geo_zone_2_code,
    source.geo_zone_3_code,
    source.family_group_code,
    source.modifying_application_code,
    source.eso_item_id,
    source.geo_zone_4_code,
    source.geo_zone_5_code,

    source.product_status_code,
    source.status_updated_at,
    source.capacity_unit,
    source.core_module_code,

    source.is_essential_flag,
    source.is_innovation_flag,
    source.is_collection_plan_flag,
    source.retail_price_incl_tax,
    source.collection_plan_year,
    source.is_technical_flag,

    source.daily_export_at,
    source.focus_export_at,

    source.geo_zone_6_code,
    source.geo_zone_7_code,
    source.geo_zone_8_code,

    source.subfamily_code,
    source.subfamily_label,
    source.is_consignment_flag,
    source.station_code_sap,
    source.is_local_flag,

    source.data_source,
    CURRENT_DATE(),
    NULL,
    TRUE
)


WHEN NOT MATCHED BY SOURCE
    AND target.is_active = TRUE

THEN UPDATE SET

    target.effective_to_date = DATE_SUB(CURRENT_DATE(), 1),
    target.is_active = FALSE
""")



# COMMAND ----------

# DBTITLE 1,Validation
# ============================================================
# 13. VALIDATION
# ============================================================

final_df = spark.table(target_table)

active_count = (
    final_df
    .filter(F.col("is_active") == True)
    .count()
)

inactive_count = (
    final_df
    .filter(F.col("is_active") == False)
    .count()
)

duplicate_gold_count = (
    final_df
    .groupBy("product_code")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

null_product_code_count = (
    final_df
    .filter(F.col("product_code").isNull())
    .count()
)

print("================================================")
print("DIM_PRODUCT UPSERT COMPLETED")
print("================================================")
print(f"Source records          : {source_df.count()}")
print(f"Existing source records: {existing_df.count()}")
print(f"New source records     : {new_df.count()}")
print(f"Gold total records     : {final_df.count()}")
print(f"Active records         : {active_count}")
print(f"Inactive records       : {inactive_count}")
print(f"Duplicate product_code : {duplicate_gold_count}")
print(f"NULL product_code      : {null_product_code_count}")
print("================================================")