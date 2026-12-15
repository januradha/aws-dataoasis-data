# Databricks notebook source
# DBTITLE 1,Create rdh_oasis_sales
# MAGIC %sql
# MAGIC -- =============================================================================
# MAGIC -- PHYSICAL TABLE: rdh_oasis_sales
# MAGIC -- Same source and schema as transactions_view_mat but purpose-built for KPI
# MAGIC -- aggregation. Drops date_comptable and datesale (raw temporal columns),
# MAGIC -- adds country_code from poireferentiel, sales_date as DATE, and
# MAGIC -- sales_date_id as YYYYMM INT for monthly KPI slicing.
# MAGIC -- Full refresh via INSERT OVERWRITE on each pipeline run (3x daily).
# MAGIC -- =============================================================================
# MAGIC
# MAGIC -- Step 1: Create the physical table
# MAGIC CREATE OR REPLACE TABLE new_mobilities_and_marketing.ba_retaildatahub__p__gold.rdh_oasis_sales (
# MAGIC   sales_date        DATE,             -- Retained as regular column, no longer partition key
# MAGIC   sales_month_key   INT,              -- Renamed from sales_date_id; YYYYMM e.g. 202501. Now the partition key.
# MAGIC   transactionid     STRING,
# MAGIC   reference         VARCHAR(30),
# MAGIC   quantity          DECIMAL(15, 2),
# MAGIC   amounttaxes       DECIMAL(15, 4),
# MAGIC   realsalesprice    DECIMAL(15, 4),
# MAGIC   poicodesap        VARCHAR(10),
# MAGIC   country_code      STRING
# MAGIC )
# MAGIC USING DELTA
# MAGIC PARTITIONED BY (sales_month_key)
# MAGIC TBLPROPERTIES (
# MAGIC   'delta.autoOptimize.optimizeWrite'   = 'true',
# MAGIC   'delta.deletedFileRetentionDuration' = 'interval 7 days'
# MAGIC );
# MAGIC
# MAGIC

# COMMAND ----------

# DBTITLE 1,insert rdh_oasis_sales
# MAGIC %sql
# MAGIC
# MAGIC -- =============================================================================
# MAGIC -- Step 2: Full refresh insert
# MAGIC -- sales_date: DATE cast from datesale TIMESTAMP, retained for drill-down/reference
# MAGIC -- sales_month_key: YYYYMM INT derived from datesale, now the partition key
# MAGIC -- =============================================================================
# MAGIC
# MAGIC INSERT OVERWRITE new_mobilities_and_marketing.ba_retaildatahub__p__gold.rdh_oasis_sales
# MAGIC SELECT
# MAGIC   DATE(tr_h.datesale)                                 AS sales_date,
# MAGIC   CAST(DATE_FORMAT(tr_h.datesale, 'yyyyMM') AS INT)   AS sales_month_key,
# MAGIC   tr.transactionid,
# MAGIC   tr.reference,
# MAGIC   SUM(tr.quantity)                                    AS quantity,
# MAGIC   SUM(tr.amounttaxes)                                 AS amounttaxes,
# MAGIC   SUM(tr.realsalesprice)                              AS realsalesprice,
# MAGIC   poi.poicodesap,
# MAGIC   poi.country_code
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__p__silver.transactions tr
# MAGIC
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__p__silver.transactionheader tr_h
# MAGIC   ON tr.transactionid = tr_h.transactionid
# MAGIC
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__p__silver.poireferentiel poi
# MAGIC   ON tr_h.poicodentt = poi.poicodentt
# MAGIC
# MAGIC WHERE tr.date_comptable >= 20250101
# MAGIC
# MAGIC GROUP BY
# MAGIC   DATE(tr_h.datesale),
# MAGIC   CAST(DATE_FORMAT(tr_h.datesale, 'yyyyMM') AS INT),
# MAGIC   tr.transactionid,
# MAGIC   tr.reference,
# MAGIC   poi.poicodesap,
# MAGIC   poi.country_code;
# MAGIC

# COMMAND ----------

# DBTITLE 1,Optimize
# MAGIC %sql
# MAGIC
# MAGIC -- =============================================================================
# MAGIC -- Step 3: Optimize for KPI query patterns
# MAGIC -- Partition by sales_month_key (INT YYYYMM) handles monthly pruning,
# MAGIC -- matching actual Power BI filter usage.
# MAGIC --
# MAGIC -- ZORDER by country_code, reference, poicodesap — these are the columns
# MAGIC -- business actually filters on.
# MAGIC --
# MAGIC -- transactionid intentionally EXCLUDED from ZORDER: business confirmed it
# MAGIC -- is only ever used in COUNT(DISTINCT transactionid) aggregations, never
# MAGIC -- as a row-level filter or drill-through key. ZORDER provides file-skipping
# MAGIC -- benefit only for filtered/predicate columns — it has no effect on
# MAGIC -- aggregate-only columns, and would only add unnecessary clustering
# MAGIC -- overhead during OPTIMIZE.
# MAGIC -- =============================================================================
# MAGIC
# MAGIC OPTIMIZE new_mobilities_and_marketing.ba_retaildatahub__p__gold.rdh_oasis_sales
# MAGIC   ZORDER BY (country_code, reference, poicodesap);

# COMMAND ----------

# DBTITLE 1,Vacuum
# MAGIC %sql
# MAGIC
# MAGIC -- =============================================================================
# MAGIC -- Step 4: Reclaim storage from orphaned files
# MAGIC -- With 3x daily INSERT OVERWRITE, old data files accumulate quickly.
# MAGIC -- VACUUM removes files older than the 7-day retention window set in
# MAGIC -- TBLPROPERTIES, keeping storage costs under control while preserving
# MAGIC -- time-travel within that window.
# MAGIC -- =============================================================================
# MAGIC
# MAGIC VACUUM new_mobilities_and_marketing.ba_retaildatahub__p__gold.rdh_oasis_sales;

# COMMAND ----------

# DBTITLE 1,Grants
# MAGIC %sql
# MAGIC
# MAGIC -- =============================================================================
# MAGIC -- Step 5: Grant permissions
# MAGIC -- =============================================================================
# MAGIC
# MAGIC GRANT SELECT ON TABLE new_mobilities_and_marketing.ba_retaildatahub__p__gold.rdh_oasis_sales
# MAGIC TO `schema__app__ba_retaildatahub__users__schema__app__ba_retaildatahub__users__p_ba_retaildatahub__p__gold_func_custom`;
