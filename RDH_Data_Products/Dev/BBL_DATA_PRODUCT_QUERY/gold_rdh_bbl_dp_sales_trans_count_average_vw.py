# Databricks notebook source
# MAGIC %run ./widget_utils.py

# COMMAND ----------

spark.sql(f""" DROP VIEW IF EXISTS {catalog}.{target_schema}.{rdh_bbl_dp_sales_trans_count_average_vw} """)

# COMMAND ----------


spark.sql(f"""
Create OR REPLACE View {catalog}.{target_schema}.{rdh_bbl_dp_sales_trans_count_average_vw} AS

WITH daily_transactions AS (
   -- Count transaction groups per site per day
   SELECT
      lt.cd_stationsap AS site_id,
      'FR' AS country_code,
      lt.dt_ticketvte AS sale_date,
      cal.yearkey AS year,
      cal.monthkey AS month,
      lt.dt_ticketvte AS date,
      SUM(lt.ticket_count) AS daily_tickets
  FROM
    {catalog}.{source_schema}.{ligneticket} lt
    JOIN {catalog}.{source_schema}.{calendar_vw} cal ON lt.dt_ticketvte = cal.fulldate
  -- WHERE 
  --   cal.yearkey = 2025
  GROUP BY  lt.cd_stationsap,lt.dt_ticketvte,cal.yearkey,cal.monthkey,lt.dt_ticketvte
)

-- Calculate average daily metrics per site per month
SELECT
    dt.site_id,
    s.cd_reseau AS business_model,
    s.nm_station AS site_name,
    -- dt.year,
    -- dt.month,
    dt.date,
    SUM(dt.daily_tickets) AS tickets_count,
    ROUND(AVG(dt.daily_tickets), 2) AS avg_tickets_per_day,
    'FR' AS country_code
FROM
    daily_transactions dt
JOIN
    {catalog}.{source_schema}.{station_info} s ON dt.site_id = s.cd_stationsap
-- WHERE
--     s.cd_stationsap = 'NF000005'
GROUP BY dt.site_id, s.cd_reseau, s.nm_station, dt.year, dt.month, dt.date
ORDER BY  dt.date  

""").display()
