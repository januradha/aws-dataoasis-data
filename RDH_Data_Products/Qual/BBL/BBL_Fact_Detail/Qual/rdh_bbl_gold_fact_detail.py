# Databricks notebook source
# DBTITLE 1,Widgets
# MAGIC %sql
# MAGIC -- Drop existing materialized view (idempotent)
# MAGIC EXECUTE IMMEDIATE CONCAT(
# MAGIC   'DROP MATERIALIZED VIEW IF EXISTS `',
# MAGIC   :catalog_name, '`.`', :rdh_qual_schema_name, '`.rdh_bbl_fact_detail'
# MAGIC );

# COMMAND ----------

# DBTITLE 1,Create rdh_bbl_fact_detail table
# MAGIC %sql
# MAGIC -- =============================================================================
# MAGIC -- rdh_bbl_fact_detail — SINGLE MATERIALIZED VIEW AT FULL GRAIN
# MAGIC -- =============================================================================
# MAGIC -- Monthly aggregation of bbl_ligneticket at the finest grain.
# MAGIC -- Grain: stationcode / month_start / article_id / PaymentMethod
# MAGIC
# MAGIC EXECUTE IMMEDIATE CONCAT(
# MAGIC   'CREATE MATERIALIZED VIEW IF NOT EXISTS`',
# MAGIC   :catalog_name, '`.`', :rdh_qual_schema_name, '`.rdh_bbl_fact_detail ',
# MAGIC   'CLUSTER BY (month_start, stationcode, article_id) ',
# MAGIC   'TBLPROPERTIES (',
# MAGIC   CHR(39), 'delta.parquet.compression.codec', CHR(39), ' = ', CHR(39), 'zstd', CHR(39), ', ',
# MAGIC   CHR(39), 'delta.dataSkippingNumIndexedCols', CHR(39), ' = ', CHR(39), '11', CHR(39),
# MAGIC   ') ',
# MAGIC   'AS ',
# MAGIC   'WITH monthly_agg AS ( ',
# MAGIC   'SELECT ',
# MAGIC   'lt.cd_stationsap AS stationcode, ',
# MAGIC   'CAST(MAKE_DATE(YEAR(CAST(lt.dt_ticketvte AS DATE)), MONTH(CAST(lt.dt_ticketvte AS DATE)), 1) AS DATE) AS month_start, ',
# MAGIC   'lt.cd_articleint AS article_id, ',
# MAGIC   'lt.cd_paiement AS PaymentMethod, ',
# MAGIC   'CAST(SUM(CASE WHEN COALESCE(lt.cd_no_pompe, 0) <> 0 THEN lt.nb_artlgnticket ELSE 0 END) AS DECIMAL(18,4)) AS volume, ',
# MAGIC   'CAST(SUM(CASE WHEN COALESCE(lt.cd_no_pompe, 0) = 0 THEN lt.nb_artlgnticket ELSE 0 END) AS DECIMAL(18,4)) AS quantity, ',
# MAGIC   'CAST(SUM(lt.mt_lgnticket_ht) AS DECIMAL(18,2)) AS turnover_ht, ',
# MAGIC   'CAST(SUM(lt.mt_lgnticket_ttc) AS DECIMAL(18,2)) AS turnover_ttc, ',
# MAGIC   'CAST(SUM(lt.mt_lgnremise_ht) AS DECIMAL(18,2)) AS discount_ht ',
# MAGIC   'FROM `', :catalog_name, '`.`', :rdh_prod_schema_name, '`.bbl_ligneticket lt ',
# MAGIC   'GROUP BY ',
# MAGIC   'lt.cd_stationsap, ',
# MAGIC   'CAST(MAKE_DATE(YEAR(CAST(lt.dt_ticketvte AS DATE)), MONTH(CAST(lt.dt_ticketvte AS DATE)), 1) AS DATE), ',
# MAGIC   'lt.cd_articleint, ',
# MAGIC   'lt.cd_paiement ',
# MAGIC   ') ',
# MAGIC   'SELECT ',
# MAGIC   'm.stationcode, ',
# MAGIC   'm.month_start, ',
# MAGIC   'm.article_id, ',
# MAGIC   'm.PaymentMethod, ',
# MAGIC   'm.volume, ',
# MAGIC   'm.quantity, ',
# MAGIC   'm.turnover_ht, ',
# MAGIC   'm.turnover_ttc, ',
# MAGIC   'm.discount_ht, ',
# MAGIC   'seg.BN6 AS bn6, ',
# MAGIC   'seg.GN5 AS gn5 ',
# MAGIC   'FROM monthly_agg m ',
# MAGIC   'LEFT JOIN `', :catalog_name, '`.`', :rdh_prod_schema_name, '`.dim_product_bbl_segmentation seg ',
# MAGIC   'ON m.article_id = seg.CD_ARTICLEINT'
# MAGIC );
# MAGIC

# COMMAND ----------

# DBTITLE 1,Schedule MV refresh daily at 9 AM
# %sql
# -- Schedule the materialized view refresh daily at 9 AM
# EXECUTE IMMEDIATE CONCAT(
#   'ALTER MATERIALIZED VIEW `',
#   :catalog_name, '`.`', :rdh_qual_schema_name, '`.rdh_bbl_fact_detail ',
#   'ADD SCHEDULE CRON ', CHR(39), '0 0 9 * * ? *', CHR(39)
# );