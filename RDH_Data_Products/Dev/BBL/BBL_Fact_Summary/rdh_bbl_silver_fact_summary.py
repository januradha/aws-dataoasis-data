# Databricks notebook source
# MAGIC %run ./widget_utils.py

# COMMAND ----------

spark.sql(f"""
DROP TABLE IF EXISTS {catalog_name}.{rdh_silver_schema_name}.fact_rdh_bbl_summary;
""")

spark.sql(f"""

create table if not exists {catalog_name}.{rdh_silver_schema_name}.fact_rdh_bbl_summary
as
WITH line_agg AS (
    SELECT
        CD_STATIONSAP,
        CAST(DT_TICKETVTE AS DATE)  AS DT_TICKETVTE,
        CD_TICKET,
        -- revenue splits (line-level, still based on CD_NO_POMPE)
        SUM(CASE WHEN COALESCE(CD_NO_POMPE, 0) =  0 THEN MT_LGNTICKET_HT  ELSE 0 END) AS NonFuel_HT,
        SUM(CASE WHEN COALESCE(CD_NO_POMPE, 0) =  0 THEN MT_LGNTICKET_TTC ELSE 0 END) AS NonFuel_TTC,
        SUM(CASE WHEN COALESCE(CD_NO_POMPE, 0) <> 0 THEN MT_LGNTICKET_HT  ELSE 0 END) AS Fuel_HT,
        SUM(CASE WHEN COALESCE(CD_NO_POMPE, 0) <> 0 THEN MT_LGNTICKET_TTC ELSE 0 END) AS Fuel_TTC,
        -- volume & quantity
        SUM(CASE WHEN COALESCE(CD_NO_POMPE, 0) <> 0 THEN NB_ARTLGNTICKET ELSE 0 END) AS Fuel_Volume,
        SUM(CASE WHEN COALESCE(CD_NO_POMPE, 0) =  0 THEN NB_ARTLGNTICKET ELSE 0 END) AS NonFuel_Quantity
    FROM {catalog_name}.{rdh_silver_schema_name}.bbl_ligneticket 
    --WHERE  CAST(DT_TICKETVTE AS DATE)>='2026-01-01'
   --AND  CD_STATIONSAP ='NF006369'
    GROUP BY CD_STATIONSAP, CAST(DT_TICKETVTE AS DATE), CD_TICKET
),

-- Step 2: Join to bbl_tickets → classify using ticket-level amounts (aligned with BI4 source)
ticket_summary AS (
    SELECT
        l.CD_STATIONSAP,
        l.DT_TICKETVTE,
        l.CD_TICKET,
        -- fuel/nonfuel flags from bbl_tickets (aligned with Cell 1 BI4 logic)
        CASE WHEN t.VOL_CARBURANT_L <> 0 THEN 1 ELSE 0 END AS has_fuel,
        CASE WHEN (t.MT_HORSCARB_TTC + t.MT_REMISE_HORSCARB_TTC) <> 0 THEN 1 ELSE 0 END AS has_nonfuel,
        -- ticket classification (mixed logic from Cell 2)
        CASE
            WHEN t.VOL_CARBURANT_L <> 0
                 AND (t.MT_HORSCARB_TTC + t.MT_REMISE_HORSCARB_TTC) <> 0 THEN 'MIXED'
            WHEN t.VOL_CARBURANT_L <> 0                                   THEN 'FUEL_ONLY'
            WHEN (t.MT_HORSCARB_TTC + t.MT_REMISE_HORSCARB_TTC) <> 0     THEN 'NONFUEL_ONLY'
            ELSE 'UNKNOWN'
        END AS ticket_class,
        CASE WHEN t.CD_CARTEFID IS NOT NULL THEN 1 ELSE 0 END AS has_loyalty,
        l.NonFuel_HT,
        l.NonFuel_TTC,
        l.Fuel_HT,
        l.Fuel_TTC,
        l.Fuel_Volume,
        l.NonFuel_Quantity
    FROM line_agg l
    LEFT JOIN {catalog_name}.{rdh_silver_schema_name}.bbl_tickets t
      ON  l.CD_STATIONSAP = t.CD_STATIONSAP
      AND l.DT_TICKETVTE  = CAST(t.DT_TICKETVTE AS DATE)
      AND l.CD_TICKET     = t.CD_TICKET
)

-- Step 3: Final aggregation
SELECT
    CD_STATIONSAP,
    DT_TICKETVTE                                   AS sale_date,
    COUNT(CASE WHEN ticket_class = 'FUEL_ONLY'    THEN 1 END)   AS fuel_ticket_count,
    COUNT(CASE WHEN ticket_class = 'NONFUEL_ONLY' THEN 1 END)   AS nonfuel_ticket_count,
    COUNT(CASE WHEN ticket_class = 'MIXED'        THEN 1 END)   AS mixed_ticket_count,
    SUM(has_loyalty)                                             AS loyalty_card_count,
    CAST(SUM(NonFuel_HT)       AS NUMERIC(10,2))                AS Total_NonFuel_HT,
    CAST(SUM(NonFuel_TTC)      AS NUMERIC(10,2))                AS Total_NonFuel_TTC,
    CAST(SUM(Fuel_HT)          AS NUMERIC(20,2))                AS Total_Fuel_HT,
    CAST(SUM(Fuel_TTC)         AS NUMERIC(20,2))                AS Total_Fuel_TTC,
    CAST(SUM(Fuel_Volume)      AS NUMERIC(10,2))                AS Total_Fuel_Volume,
    CAST(SUM(NonFuel_Quantity) AS NUMERIC(10,2))                AS Total_NonFuel_Quantity
FROM ticket_summary
GROUP BY CD_STATIONSAP, DT_TICKETVTE
ORDER BY CD_STATIONSAP, DT_TICKETVTE;
""")