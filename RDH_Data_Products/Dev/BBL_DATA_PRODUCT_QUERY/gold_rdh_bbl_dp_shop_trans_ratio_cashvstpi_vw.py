# Databricks notebook source
# MAGIC %run ./widget_utils.py

# COMMAND ----------

spark.sql(f"""
DROP VIEW IF EXISTS {catalog}.{target_schema}.{rdh_bbl_dp_shop_trans_ratio_cashvstpi_vw}
""")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {catalog}.{target_schema}.{rdh_bbl_dp_shop_trans_ratio_cashvstpi_vw} AS
SELECT
    TO_DATE(tk.DT_TICKETVTE) AS ticket_date,
    tk.CD_STATIONSAP,
    st.NM_STATION,
    st.CD_RESEAU,
    'FR' as country_code,

    ROUND(
        SUM(CASE WHEN tk.CD_PAIEMENT = 'FF01' THEN 1 ELSE 0 END) * 1.0 /
        NULLIF(SUM(CASE WHEN tk.CD_PAIEMENT = '0080' THEN 1 ELSE 0 END), 0),
        2
    ) AS ratio

FROM {catalog}.{source_schema}.{ligneticket} tk

LEFT JOIN  {catalog}.{source_schema}.{station_info} st
    ON tk.CD_STATIONSAP = st.CD_STATIONSAP

JOIN  {catalog}.{source_schema}.{calendar_vw} d
    ON tk.DT_TICKETVTE = d.fulldate

LEFT JOIN {catalog}.{source_schema}.{product_details} prd
    ON prd.cd_articleint = tk.cd_articleint

WHERE tk.CD_PAIEMENT IN ('FF01', '0080') AND  prd.cd_famille_niv1='2'

GROUP BY
    TO_DATE(tk.DT_TICKETVTE),
    tk.CD_STATIONSAP,
    st.NM_STATION,
    st.CD_RESEAU

ORDER BY
    tk.CD_STATIONSAP,
    ticket_date
""")