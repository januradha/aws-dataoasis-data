# Databricks notebook source
# DBTITLE 1,Imports and widgets
from pyspark.sql import functions as F
from pyspark.sql.window import Window

dbutils.widgets.text(
    "catalog_name",
    "new_mobilities_and_marketing",
    "Catalog"
)

dbutils.widgets.text(
    "gold_schema_name",
    "ba_retaildatahub__d__gold",
    "Gold Schema"
)

dbutils.widgets.text(
    "product_table_name",
    "dim_product",
    "Product Table"
)

dbutils.widgets.text(
    "segmentation_table_name",
    "dim_product_segmentation",
    "Segmentation Table"
)

dbutils.widgets.text(
    "target_table_name",
    "xref_segment_to_product",
    "Target Table"
)

dbutils.widgets.text(
    "data_product_gold_schema_name",
    "ba_retaildatahub__d__silver",
    "Data Product Gold Schema"
)

# gb_product_link replaces dim_product_bbl_segmentation + dim_product_oasis_segmentation
# (silver combination of gb_bbl_product_link and gb_oasis_product_link)
dbutils.widgets.text(
    "product_link",
    "gb_product_link",
    "Product Link"
)


# ============================================================
# PARAMETERS
# ============================================================

catalog_name = dbutils.widgets.get("catalog_name")
gold_schema_name = dbutils.widgets.get("gold_schema_name")
dp_gold_schema_name = dbutils.widgets.get("data_product_gold_schema_name")

product_table_name = dbutils.widgets.get("product_table_name")
segmentation_table_name = dbutils.widgets.get("segmentation_table_name")
product_link_name = dbutils.widgets.get("product_link")
target_table_name = dbutils.widgets.get("target_table_name")

product_table = (
    f"`{catalog_name}`.`{gold_schema_name}`.`{product_table_name}`"
)

segmentation_table = (
    f"`{catalog_name}`.`{gold_schema_name}`.`{segmentation_table_name}`"
)

product_link_table = (
    f"`{catalog_name}`.`{dp_gold_schema_name}`.`{product_link_name}`"
)

target_table = (
    f"`{catalog_name}`.`{gold_schema_name}`.`{target_table_name}`"
)




# COMMAND ----------

# DBTITLE 1,Read tables and build xref source
# ============================================================
# READ SOURCE TABLES
# ============================================================

product_df = spark.table(product_table)
segmentation_df = spark.table(segmentation_table)
product_link_df = spark.table(product_link_table)

# BBL lookup: BN6 -> GN5 (only rows carrying a BBL code)
bbl_link_df = (
    product_link_df
    .filter(F.col("BN6").isNotNull() & (F.trim(F.col("BN6")) != ""))
    .select("BN6", "GN5")
    .distinct()
)

# OASIS lookup: ON3 -> GN5 (only rows carrying an OASIS code)
oasis_link_df = (
    product_link_df
    .filter(F.col("ON3").isNotNull() & (F.trim(F.col("ON3")) != ""))
    .select("ON3", "GN5")
    .distinct()
)

print(f"Product link rows : {product_link_df.count()}")
print(f"  BBL  (BN6->GN5) : {bbl_link_df.count()}")
print(f"  OASIS(ON3->GN5) : {oasis_link_df.count()}")

total_products = product_df.count()
print(f"Total products in dim_product: {total_products}")

# ============================================================
# RESOLVE GLOBAL LEVEL-5 VIA BBL PATH (LEFT JOIN)
# dim_product.segment_code -> gb_product_link.BN6 -> gb_product_link.GN5
# ============================================================

bbl_joined_df = (
    product_df.alias("p")
    .join(
        bbl_link_df.alias("bl"),
        F.col("p.segment_code") == F.col("bl.BN6"),
        "left",
    )
    .select(
        F.col("p.product_code"),
        F.col("p.segment_code"),
        F.upper(F.trim(F.col("bl.GN5"))).alias("resolved_gn5"),
        F.lit("BBL").alias("match_path"),
    )
    .filter(F.col("segment_code").isNotNull() & (F.col("segment_code") != ""))
)

bbl_total = bbl_joined_df.count()
bbl_matched = bbl_joined_df.filter(F.col("resolved_gn5").isNotNull() & (F.col("resolved_gn5") != "")).count()
bbl_unmatched = bbl_total - bbl_matched
print(f"\nBBL path: {bbl_total} products with segment_code")
print(f"  Matched BBL link  : {bbl_matched}")
print(f"  Unmatched (no BN6): {bbl_unmatched}")

bbl_matches_df = (
    bbl_joined_df
    .filter(F.col("resolved_gn5").isNotNull() & (F.col("resolved_gn5") != ""))
    .select("product_code", "resolved_gn5", "match_path")
    .distinct()
)

# ============================================================
# RESOLVE GLOBAL LEVEL-5 VIA OASIS PATH (LEFT JOIN)
# dim_product.subfamily_code -> gb_product_link.ON3 -> gb_product_link.GN5
# ============================================================

oasis_joined_df = (
    product_df.alias("p")
    .join(
        oasis_link_df.alias("ol"),
        F.col("p.subfamily_code") == F.col("ol.ON3"),
        "left",
    )
    .select(
        F.col("p.product_code"),
        F.col("p.subfamily_code"),
        F.upper(F.trim(F.col("ol.GN5"))).alias("resolved_gn5"),
        F.lit("OASIS").alias("match_path"),
    )
    .filter(F.col("subfamily_code").isNotNull() & (F.col("subfamily_code") != ""))
)

oasis_total = oasis_joined_df.count()
oasis_matched = oasis_joined_df.filter(F.col("resolved_gn5").isNotNull() & (F.col("resolved_gn5") != "")).count()
oasis_unmatched = oasis_total - oasis_matched
print(f"\nOASIS path: {oasis_total} products with subfamily_code")
print(f"  Matched OASIS link: {oasis_matched}")
print(f"  Unmatched (no ON3): {oasis_unmatched}")

oasis_matches_df = (
    oasis_joined_df
    .filter(F.col("resolved_gn5").isNotNull() & (F.col("resolved_gn5") != ""))
    .select("product_code", "resolved_gn5", "match_path")
    .distinct()
)

# ============================================================
# UNION BOTH PATHS & VALIDATE AGAINST GLOBAL SEGMENTATION
# (LEFT JOIN to see orphan GN5 codes)
# ============================================================

all_matches_df = bbl_matches_df.unionByName(oasis_matches_df)

validation_df = (
    all_matches_df.alias("m")
    .join(
        segmentation_df.alias("s"),
        F.col("m.resolved_gn5")
        == F.upper(F.trim(F.col("s.product_level5_code"))),
        "left",
    )
)

orphan_gn5_count = validation_df.filter(F.col("s.product_level5_code").isNull()).count()
print(f"\nGN5 validation against dim_product_segmentation:")
print(f"  Orphan GN5 (not in segmentation): {orphan_gn5_count} product rows dropped")

# Keep only rows where GN5 validated successfully
validated_df = (
    validation_df
    .filter(F.col("s.product_level5_code").isNotNull())
    .select(
        F.col("s.product_level5_code"),
        F.col("m.product_code"),
        F.col("m.match_path"),
    )
)

# ============================================================
# DEDUPLICATE EXACT PAIRS: (product_level5_code, product_code)
# DDL PK is segment_item_key (surrogate) - a product MAY map
# to multiple level-5 segments (many-to-many by design).
# Only remove true duplicates where both paths yield the same pair.
# ============================================================

dedup_window = Window.partitionBy(
    "product_level5_code", "product_code"
).orderBy(
    F.when(F.col("match_path") == "BBL", 1).otherwise(2),
)

xref_source_df = (
    validated_df
    .withColumn("_rn", F.row_number().over(dedup_window))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    .select(
        "product_level5_code",
        "product_code",
        F.col("match_path").alias("data_source"),
        F.current_timestamp().alias("last_updated_to"),
    )
)

# ============================================================
# VALIDATION
# ============================================================

# Each (product_level5_code, product_code) pair must be unique
duplicate_relationship_df = (
    xref_source_df
    .groupBy("product_level5_code", "product_code")
    .count()
    .filter(F.col("count") > 1)
)

duplicate_relationship_count = duplicate_relationship_df.count()

if duplicate_relationship_count > 0:
    display(duplicate_relationship_df.limit(20))
    raise ValueError(
        f"XREF validation failed: "
        f"{duplicate_relationship_count} duplicate (level5, product) pairs found."
    )

# Diagnostic: products mapping to multiple segments (valid per DDL)
multi_segment_df = (
    xref_source_df
    .groupBy("product_code")
    .count()
    .filter(F.col("count") > 1)
)

total_rows = xref_source_df.count()
multi_count = multi_segment_df.count()

print(f"\n{'='*60}")
print(f"XREF SOURCE SUMMARY")
print(f"{'='*60}")
print(f"Total products in dim_product  : {total_products}")
print(f"XREF source rows resolved      : {total_rows}")
print(f"Products with multiple segments : {multi_count} (many-to-many, valid per DDL)")
print(f"Products NOT in XREF           : {total_products - (total_rows - multi_count)}")



# COMMAND ----------

# DBTITLE 1,Surrogate key assignment
# ============================================================
# EXISTING TARGET
# ============================================================

target_exists = spark.catalog.tableExists(target_table)

if not target_exists:

    max_segment_item_key = 0

    source_ready_df = (
        xref_source_df
        .withColumn(
            "segment_item_key",
            F.row_number().over(
                Window.orderBy(
                    "product_level5_code",
                    "product_code"
                )
            ).cast("int")
        )
        .select(
            "segment_item_key",
            "product_level5_code",
            "product_code",
            "data_source",
            "last_updated_to"
        )
    )

else:

    target_df = spark.table(target_table)

    max_segment_item_key = (
        target_df
        .agg(
            F.coalesce(
                F.max("segment_item_key"),
                F.lit(0)
            ).alias("max_key")
        )
        .collect()[0]["max_key"]
    )

    existing_relationships_df = (
        xref_source_df.alias("src")
        .join(
            target_df.select(
                "segment_item_key",
                "product_level5_code",
                "product_code"
            ).alias("tgt"),
            [
                F.col("src.product_level5_code")
                == F.col("tgt.product_level5_code"),

                F.col("src.product_code")
                == F.col("tgt.product_code")
            ],
            "inner"
        )
        .select(
            F.col("tgt.segment_item_key"),
            F.col("src.product_level5_code"),
            F.col("src.product_code"),
            F.col("src.data_source"),
            F.col("src.last_updated_to")
        )
    )

    new_relationships_df = (
        xref_source_df.alias("src")
        .join(
            target_df.select(
                "product_level5_code",
                "product_code"
            ).alias("tgt"),
            [
                F.col("src.product_level5_code")
                == F.col("tgt.product_level5_code"),

                F.col("src.product_code")
                == F.col("tgt.product_code")
            ],
            "left_anti"
        )
        .withColumn(
            "segment_item_key",
            (
                F.lit(max_segment_item_key)
                + F.row_number().over(
                    Window.orderBy(
                        "product_level5_code",
                        "product_code"
                    )
                )
            ).cast("int")
        )
        .select(
            "segment_item_key",
            "product_level5_code",
            "product_code",
            "data_source",
            "last_updated_to"
        )
    )

    source_ready_df = existing_relationships_df.unionByName(
        new_relationships_df
    )

print(f"Target exists       : {target_exists}")
if target_exists:
    print(f"Max existing key    : {max_segment_item_key}")
print(f"Source-ready rows   : {source_ready_df.count()}")

# COMMAND ----------

# DBTITLE 1,upsert
source_ready_df.createOrReplaceTempView("xref_source")

merge_result = spark.sql(f"""
MERGE INTO {target_table} AS target
USING xref_source AS source
ON  target.product_level5_code = source.product_level5_code
AND target.product_code        = source.product_code

WHEN MATCHED THEN UPDATE SET
    target.segment_item_key = source.segment_item_key,
    target.last_updated_to  = source.last_updated_to

WHEN NOT MATCHED THEN INSERT (
    segment_item_key,
    product_level5_code,
    product_code,
    last_updated_to
)
VALUES (
    source.segment_item_key,
    source.product_level5_code,
    source.product_code,
    source.last_updated_to
)
""")

display(merge_result)

# COMMAND ----------

# DBTITLE 1,Validation
final_count = spark.table(target_table).count()

print(f"XREF build completed successfully.")
print(f"Target table : {target_table}")
print(f"Total rows   : {final_count}")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__d__gold.xref_segment_to_product

# COMMAND ----------

# DBTITLE 1,old segmentation views vs gb_product_link
# MAGIC %sql
# MAGIC -- Coverage comparison: old BBL/OASIS segmentation views vs new gb_product_link
# MAGIC WITH bbl_old AS (
# MAGIC   SELECT DISTINCT BN6
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.dim_product_bbl_segmentation
# MAGIC   WHERE nullif(trim(BN6), '') IS NOT NULL
# MAGIC ),
# MAGIC oasis_old AS (
# MAGIC   SELECT DISTINCT ON3
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.dim_product_oasis_segmentation
# MAGIC   WHERE nullif(trim(ON3), '') IS NOT NULL
# MAGIC ),
# MAGIC link_bn6 AS (
# MAGIC   SELECT DISTINCT BN6
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.gb_product_link
# MAGIC   WHERE nullif(trim(BN6), '') IS NOT NULL
# MAGIC ),
# MAGIC link_on3 AS (
# MAGIC   SELECT DISTINCT ON3
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.gb_product_link
# MAGIC   WHERE nullif(trim(ON3), '') IS NOT NULL
# MAGIC ),
# MAGIC p AS (
# MAGIC   SELECT product_code, segment_code, subfamily_code
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product
# MAGIC )
# MAGIC SELECT 'BBL' AS path,
# MAGIC   (SELECT count(*) FROM bbl_old)                                     AS old_distinct_codes,
# MAGIC   (SELECT count(*) FROM link_bn6)                                    AS link_distinct_codes,
# MAGIC   (SELECT count(*) FROM bbl_old LEFT ANTI JOIN link_bn6 USING (BN6)) AS codes_missing_in_link,
# MAGIC   (SELECT count(*) FROM p WHERE segment_code IN (SELECT BN6 FROM bbl_old))  AS products_matched_old,
# MAGIC   (SELECT count(*) FROM p WHERE segment_code IN (SELECT BN6 FROM link_bn6)) AS products_matched_link
# MAGIC UNION ALL
# MAGIC SELECT 'OASIS',
# MAGIC   (SELECT count(*) FROM oasis_old),
# MAGIC   (SELECT count(*) FROM link_on3),
# MAGIC   (SELECT count(*) FROM oasis_old LEFT ANTI JOIN link_on3 USING (ON3)),
# MAGIC   (SELECT count(*) FROM p WHERE subfamily_code IN (SELECT ON3 FROM oasis_old)),
# MAGIC   (SELECT count(*) FROM p WHERE subfamily_code IN (SELECT ON3 FROM link_on3))

# COMMAND ----------

# DBTITLE 1,Missing BN6/ON3 codes and impacted products
# MAGIC %sql
# MAGIC -- Codes present in old BBL/OASIS views but missing in gb_product_link, with impacted dim_product rows
# MAGIC WITH link AS (
# MAGIC   SELECT * FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.gb_product_link
# MAGIC ),
# MAGIC p AS (
# MAGIC   SELECT product_code, segment_code, subfamily_code
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product
# MAGIC ),
# MAGIC bbl_missing AS (
# MAGIC   SELECT o.BN6 AS missing_code, o.B_Niveau_6 AS code_description, o.GN5 AS old_gn5
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.dim_product_bbl_segmentation o
# MAGIC   LEFT ANTI JOIN link l ON o.BN6 = l.BN6
# MAGIC   WHERE nullif(trim(o.BN6), '') IS NOT NULL
# MAGIC ),
# MAGIC oasis_missing AS (
# MAGIC   SELECT o.ON3 AS missing_code, o.`O_Level_3_-_EN` AS code_description, o.GN5 AS old_gn5
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.dim_product_oasis_segmentation o
# MAGIC   LEFT ANTI JOIN link l ON o.ON3 = l.ON3
# MAGIC   WHERE nullif(trim(o.ON3), '') IS NOT NULL
# MAGIC )
# MAGIC SELECT 'BBL' AS path, m.missing_code, m.code_description, m.old_gn5,
# MAGIC        count(p.product_code) AS impacted_products
# MAGIC FROM bbl_missing m
# MAGIC LEFT JOIN p ON p.segment_code = m.missing_code
# MAGIC GROUP BY ALL
# MAGIC UNION ALL
# MAGIC SELECT 'OASIS', m.missing_code, m.code_description, m.old_gn5,
# MAGIC        count(p.product_code)
# MAGIC FROM oasis_missing m
# MAGIC LEFT JOIN p ON p.subfamily_code = m.missing_code
# MAGIC GROUP BY ALL
# MAGIC ORDER BY impacted_products DESC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM new_mobilities_and_marketing.ba_retaildatahub__d__bronze.gb_bbl_product_link
# MAGIC where bn6 is NULL

# COMMAND ----------

# MAGIC %sql
# MAGIC select * FROM new_mobilities_and_marketing.ba_retaildatahub__d__bronze.gb_oasis_product_link
# MAGIC where ON3 is null

# COMMAND ----------

# MAGIC %sql
# MAGIC select * FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.gb_product_link
# MAGIC

# COMMAND ----------

# DBTITLE 1,Full-row duplicates in gb_product_link
# MAGIC %sql
# MAGIC SELECT GN5, ON3, BN6,
# MAGIC          count(*) 
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.gb_product_link
# MAGIC   GROUP BY ALL
# MAGIC   HAVING count(*) > 1
# MAGIC
# MAGIC