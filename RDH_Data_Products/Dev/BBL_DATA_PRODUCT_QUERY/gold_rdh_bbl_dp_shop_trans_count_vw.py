# Databricks notebook source
# MAGIC %run ./widget_utils.py

# COMMAND ----------

spark.sql(f""" DROP VIEW IF EXISTS {catalog}.{target_schema}.{rdh_bbl_dp_shop_trans_count_vw} """)

# COMMAND ----------

# DBTITLE 1,Untitled
spark.sql(f"""
CREATE OR REPLACE VIEW {catalog}.{target_schema}.{rdh_bbl_dp_shop_trans_count_vw} AS

SELECT
      to_date(tk.DT_TICKETVTE) AS ticket_date,
      sum(tk.ticket_count) AS ticket_COUNT,
      tk.CD_STATIONSAP,
      st.nm_station,
      st.cd_reseau,
      'FR' AS COUNTRY_CODE,
      prd.lib_famille_niv1 AS PRODUCT_TYPE
  FROM 
      {catalog}.{source_schema}.{ligneticket} tk
      left join {catalog}.{source_schema}.{station_info} st on tk.cd_stationsap = st.cd_stationsap
      left join {catalog}.{source_schema}.{calendar_vw} d on tk.dt_ticketvte = d.fulldate 
      inner join  {catalog}.{source_schema}.{product_details} prd on tk.CD_ARTICLEINT = prd.CD_ARTICLEINT and prd.CD_FAMILLE_NIV1 = '2'
  GROUP BY 
      CAST(tk.DT_TICKETVTE AS DATE),
      tk.CD_STATIONSAP,
      st.NM_STATION,
      st.CD_RESEAU,
      prd.lib_famille_niv1 

  ORDER BY to_date(tk.DT_TICKETVTE),st.NM_STATION desc 
""")