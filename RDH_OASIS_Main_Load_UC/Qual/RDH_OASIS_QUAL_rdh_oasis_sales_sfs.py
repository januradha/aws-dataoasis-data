# Databricks notebook source
# MAGIC %run ./widget_utils.py

# COMMAND ----------

silver_schema = catalog_name + "." + rdh_silver_schema_name
silver_schema

gold_schema = catalog_name + "." + rdh_gold_schema_name
gold_schema

# COMMAND ----------

# DBTITLE 1,Create rdh_oasis_sales
# -- =============================================================================
# -- PHYSICAL TABLE: rdh_oasis_sales
# -- Same source and schema as transactions_view_mat but purpose-built for KPI
# -- aggregation. Drops date_comptable and datesale (raw temporal columns),
# -- adds country_code from poireferentiel, sales_date as DATE, and
# -- sales_date_id as YYYYMM INT for monthly KPI slicing.
# -- Full refresh via INSERT OVERWRITE on each pipeline run (3x daily).
# -- =============================================================================

# -- Step 1: Create the physical table

spark.sql(f"""
CREATE OR REPLACE TABLE {gold_schema}.rdh_oasis_sales (
    sales_date DATE,                    -- Retained as regular column
    sales_month_key INT,                -- YYYYMM (partition key)
    transactionid STRING,
    reference VARCHAR(30),
    quantity DECIMAL(15,2),
    amounttaxes DECIMAL(15,4),
    realsalesprice DECIMAL(15,4),
    poicodesap VARCHAR(10),
    country_code STRING
)
USING DELTA
PARTITIONED BY (sales_month_key)
TBLPROPERTIES (
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.deletedFileRetentionDuration' = 'interval 7 days'
)
""")


# COMMAND ----------

# DBTITLE 1,Insert into the table
# -- =============================================================================
# -- Step 2: Full refresh insert
# -- sales_date: DATE cast from datesale TIMESTAMP, retained for drill-down/reference
# -- sales_month_key: YYYYMM INT derived from datesale, now the partition key
# -- =============================================================================

spark.sql(f"""
INSERT OVERWRITE {gold_schema}.rdh_oasis_sales
SELECT
    DATE(tr_h.datesale) AS sales_date,
    CAST(DATE_FORMAT(tr_h.datesale, 'yyyyMM') AS INT) AS sales_month_key,
    tr.transactionid,
    tr.reference,
    SUM(tr.quantity) AS quantity,
    SUM(tr.amounttaxes) AS amounttaxes,
    SUM(tr.realsalesprice) AS realsalesprice,
    poi.poicodesap,
    poi.country_code
FROM {silver_schema}.transactions tr

LEFT JOIN {silver_schema}.transactionheader tr_h
    ON tr.transactionid = tr_h.transactionid

LEFT JOIN {silver_schema}.poireferentiel poi
    ON tr_h.poicodentt = poi.poicodentt

WHERE tr.date_comptable >= 20250101

GROUP BY
    DATE(tr_h.datesale),
    CAST(DATE_FORMAT(tr_h.datesale, 'yyyyMM') AS INT),
    tr.transactionid,
    tr.reference,
    poi.poicodesap,
    poi.country_code
""")

# COMMAND ----------

# DBTITLE 1,optimize
# -- =============================================================================
# -- Step 3: Optimize for KPI query patterns
# -- Partition by sales_month_key (INT YYYYMM) handles monthly pruning,
# -- matching actual Power BI filter usage.
# --
# -- ZORDER by country_code, reference, poicodesap — these are the columns
# -- business actually filters on.
# --
# -- transactionid intentionally EXCLUDED from ZORDER: business confirmed it
# -- is only ever used in COUNT(DISTINCT transactionid) aggregations, never
# -- as a row-level filter or drill-through key. ZORDER provides file-skipping
# -- benefit only for filtered/predicate columns — it has no effect on
# -- aggregate-only columns, and would only add unnecessary clustering
# -- overhead during OPTIMIZE.

# --Transactionid to be included in the zorder as the business specifically requested 
# -- OPTIMIZE new_mobilities_and_marketing.ba_retaildatahub__a__gold.rdh_oasis_sales
# --   ZORDER BY (country_code, reference, poicodesap);
# -- =============================================================================

# ---Change in the zorder to include transactionid since business is doing a distinct count rather than normal agg

spark.sql(f"""
OPTIMIZE {gold_schema}.rdh_oasis_sales
ZORDER BY (poicodesap, reference, transactionid)
""")

# COMMAND ----------


# -- =============================================================================
# -- Step 4: Reclaim storage from orphaned files
# -- With 3x daily INSERT OVERWRITE, old data files accumulate quickly.
# -- VACUUM removes files older than the 7-day retention window set in
# -- TBLPROPERTIES, keeping storage costs under control while preserving
# -- time-travel within that window.
# -- =============================================================================

spark.sql(f"""
VACUUM {gold_schema}.rdh_oasis_sales
""")

# COMMAND ----------

# DBTITLE 1,Access Grants

# -- =============================================================================
# -- Step 5: Grant permissions
# -- =============================================================================

spark.sql(f"""
GRANT SELECT ON TABLE {gold_schema}.rdh_oasis_sales
TO `{grant_principal}`
""")