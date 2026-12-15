# Databricks notebook source
# MAGIC %run ./widget_utils.py

# COMMAND ----------

spark.sql(f"""
DROP VIEW IF EXISTS {catalog}.{target_schema}.{rdh_bbl_dp_wash_trans_count_vw}
""")

# COMMAND ----------

spark.sql(f"""
Create OR REPLACE View {catalog}.{target_schema}.{rdh_bbl_dp_wash_trans_count_vw} AS

SELECT
    s.cd_stationsap AS site_id,
    s.cd_reseau AS business_model,
    s.nm_station AS site_name,
    bpd.LIB_FAMILLE_NIV1 AS category_label,
    bpd.CD_FAMILLE_NIV1 AS category_code,
    lt.dt_ticketvte AS date,
    -- cal.yearkey AS year,
    -- cal.monthkey AS month,
    SUM(lt.ticket_count) AS total_records,
    -- COUNT(lt.ticket_count) AS ticket_count,
    'FR' as country_code
FROM 
    {catalog}.{source_schema}.{ligneticket} lt
    JOIN {catalog}.{source_schema}.{product_details} bpd on bpd.cd_articleint = lt.cd_articleint
    JOIN {catalog}.{source_schema}.{station_info} s ON lt.cd_stationsap = s.cd_stationsap
    JOIN {catalog}.{source_schema}.{calendar_vw}  cal ON lt.dt_ticketvte = cal.fulldate
where 
    bpd.CD_FAMILLE_NIV1='3'
GROUP BY 1,2,3,4,5,6 
""")


# COMMAND ----------

spark.sql(f"""
select * from {catalog}.{target_schema}.{vw_name}
""").display()