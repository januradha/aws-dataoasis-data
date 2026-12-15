# Databricks notebook source
# MAGIC %run ./widget_utils.py

# COMMAND ----------

spark.sql(f""" DROP VIEW IF EXISTS {catalog}.{target_schema}.{rdh_bbl_dp_sales_trans_count_vw} """)

# COMMAND ----------

# DBTITLE 1,Untitled
spark.sql(f"""
CREATE OR REPLACE VIEW {catalog}.{target_schema}.{rdh_bbl_dp_sales_trans_count_vw} AS

SELECT
    s.cd_stationsap AS site_id,
    s.cd_reseau AS business_model,
    s.nm_station AS site_name,
    -- bpd.LIB_FAMILLE_NIV1 AS category_label,
    -- bpd.CD_FAMILLE_NIV1 AS category_code,
    lt.dt_ticketvte AS date,
    SUM(lt.ticket_count) AS ticket_count,
    'FR' as country_code
FROM 
    {catalog}.{source_schema}.{ligneticket} lt
    JOIN {catalog}.{source_schema}.{product_details} bpd on bpd.cd_articleint = lt.cd_articleint
    JOIN {catalog}.{source_schema}.{station_info} s ON lt.cd_stationsap = s.cd_stationsap
    JOIN {catalog}.{source_schema}.{calendar_vw} cal ON lt.dt_ticketvte = cal.fulldate

GROUP BY 1,2,3,4
""").display()


