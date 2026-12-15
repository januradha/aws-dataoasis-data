# Databricks notebook source
# MAGIC %run ./widget_utils.py

# COMMAND ----------

spark.sql(f""" DROP VIEW IF EXISTS {catalog}.{target_schema}.{rdh_bbl_dp_shop_trans_count_cashvstpi_vw} """)

# COMMAND ----------


spark.sql(f"""
Create OR REPLACE View {catalog}.{target_schema}.{rdh_bbl_dp_shop_trans_count_cashvstpi_vw} AS

SELECT 
      l.cd_stationsap AS site_id,
      s.cd_reseau AS business_model,
      s.nm_station AS site_name,
      l.CD_PAIEMENT CD_PAIEMENT,
      c.LIB_PAIEMENT,
      bt.LIB_NATURETICKET,
      l.dt_ticketvte AS date,
      -- COUNT(l.ticket_count) AS ticket_count,
      SUM(l.ticket_count) AS ticket_count,
      'FR' as country_code
FROM 
      {catalog}.{source_schema}.{ligneticket} l
      JOIN {catalog}.{source_schema}.{codepaiement_vw} c on c.CD_PAIEMENT=l.CD_PAIEMENT
      JOIN {catalog}.{source_schema}.{ticketnature_vw} bt on bt.cd_natureticket=l.cd_natureticket
      JOIN  {catalog}.{source_schema}.{station_info} s ON l.cd_stationsap = s.cd_stationsap
WHERE
     -- l.CD_PAIEMENT IN ('FF01', '0080')
      c.LIB_PAIEMENT="Esp�ces"
      or bt.cd_natureticket=80
    --  and YEAR(l.DT_TICKETVTE) = 2025
    --  and MONTH(l.DT_TICKETVTE) = 1

group by 1,2,3,4,5,6,7
""").display()


# COMMAND ----------

spark.sql(f"""
select * from {catalog}.{target_schema}.{rdh_bbl_dp_shop_trans_count_cashvstpi_vw}
""").display()