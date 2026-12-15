# Databricks notebook source
# MAGIC %run ./widget_utils.py

# COMMAND ----------

spark.sql(f""" DROP VIEW IF EXISTS {catalog}.{target_schema}.{rdh_bbl_dp_food_nonfood_trans_count_vw} """)

# COMMAND ----------

spark.sql(f"""
Create OR REPLACE View {catalog}.{target_schema}.{rdh_bbl_dp_food_nonfood_trans_count_vw} AS

SELECT
    lt.cd_stationsap,
    s.nm_station,
    cal.fulldate        AS sale_date,
    cal.yearkey,
    cal.monthkey,
    pd.lib_famille_niv2,

    CASE
        -- FOOD / DRINK
        WHEN pd.lib_famille_niv2 IN (
            'MENU',
            'ENTRÉES',
            'PLATS CHAUDS',
            'SNACKING',
            'PETIT DÉJEUNER',
            'FROMAGES - DESSERTS',
            'INGRÉDIENTS RESTAURATION',
            'DA Resto',
            'DISTRIBUTEUR AUTOMATIQUE',
            'BOUTIQUE ALIMENTS',
            'BOUTIQUE BOISSONS',
            'TABAC'
        ) THEN 'FOOD_DRINK'

        -- EVERYTHING ELSE
        ELSE 'NON_FOOD_DRINK'
    END AS food_drink_flag,
    lt.ticket_count

FROM 
   {catalog}.{source_schema}.{ligneticket} lt
    JOIN {catalog}.{source_schema}.{station_info} s ON lt.cd_stationsap = s.cd_stationsap
    JOIN {catalog}.{source_schema}.{calendar_vw} cal ON lt.dt_ticketvte = cal.FullDate
    JOIN {catalog}.{source_schema}.{product_details} pd ON lt.cd_articleint = pd.cd_articleint;
""")
