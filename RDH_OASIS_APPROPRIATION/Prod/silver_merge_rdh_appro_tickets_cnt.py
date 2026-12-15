# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW vw_rdh_appro_tickets_cnt_src AS
# MAGIC SELECT
# MAGIC   sd.sapcode AS site_code,
# MAGIC   poi.poicodentt AS poicodentt,
# MAGIC   tr_h.country_code AS country_code,
# MAGIC   TO_DATE(tr_h.datesale, 'yyyy-MM-dd') AS sales_date,
# MAGIC   CURRENT_DATE AS update_date,
# MAGIC   COUNT(DISTINCT tr_h.transactionid) AS total_tickets,
# MAGIC   COUNT(DISTINCT CASE
# MAGIC     WHEN seg.subfamilycode IN (
# MAGIC       'AA000','AA100','AA200','AA201','AA202','AA300','AA400','AA401',
# MAGIC       'AA500','AA501','AA502','AA700','AA800'
# MAGIC     ) THEN tr_h.transactionid
# MAGIC     END
# MAGIC   ) AS energy_tickets,
# MAGIC   COUNT(DISTINCT CASE
# MAGIC     WHEN seg.subfamilycode NOT IN (
# MAGIC       'AA000','AA100','AA200','AA201','AA202','AA300','AA400','AA401',
# MAGIC       'AA500','AA501','AA502','AA700','AA800'
# MAGIC     ) THEN tr_h.transactionid
# MAGIC     END
# MAGIC   ) AS non_energy_tickets
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__p__silver.transactions               AS tr
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__p__silver.transactionheader     AS tr_h
# MAGIC   ON tr.transactionid = tr_h.transactionid
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__p__silver.poireferentiel        AS poi
# MAGIC   ON tr_h.poicodentt = poi.poicodentt
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__p__silver.article               AS art
# MAGIC   ON art.reference = tr.reference
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__p__silver.stationdata           AS sd
# MAGIC   ON sd.sapcode = poi.poicodesap
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__p__silver.segmentation          AS seg
# MAGIC   ON art.subfamilycode = seg.subfamilycode
# MAGIC GROUP BY
# MAGIC   sd.sapcode,
# MAGIC   poi.poicodentt,
# MAGIC   tr_h.country_code,
# MAGIC   TO_DATE(tr_h.datesale, 'yyyy-MM-dd')
# MAGIC ORDER BY
# MAGIC   tr_h.country_code,
# MAGIC   TO_DATE(tr_h.datesale, 'yyyy-MM-dd') ;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- ====================================================================================
# MAGIC -- TEMP VIEW: Deduplicate on (site_code, country_code, sales_date)
# MAGIC -- ====================================================================================
# MAGIC CREATE OR REPLACE TEMP VIEW vw_rdh_appro_tickets_cnt_src_dedup AS
# MAGIC SELECT
# MAGIC   site_code,
# MAGIC   poicodentt,
# MAGIC   country_code,
# MAGIC   sales_date,
# MAGIC   update_date,
# MAGIC   total_tickets,
# MAGIC   energy_tickets,
# MAGIC   non_energy_tickets
# MAGIC FROM (
# MAGIC   SELECT
# MAGIC     s.*,
# MAGIC     ROW_NUMBER() OVER (
# MAGIC       PARTITION BY site_code, country_code, sales_date
# MAGIC       ORDER BY update_date DESC
# MAGIC     ) AS rn
# MAGIC   FROM vw_rdh_appro_tickets_cnt_src s
# MAGIC ) d
# MAGIC WHERE rn = 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- ====================================================================================
# MAGIC -- MERGE (UPSERT): Keeps the target table unique on the dim keys and refreshes KPIs
# MAGIC -- ====================================================================================
# MAGIC MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__p__appropriation_silver.rdh_appro_tickets_cnt AS tgt
# MAGIC USING vw_rdh_appro_tickets_cnt_src_dedup AS src
# MAGIC ON  tgt.site_code    = src.site_code
# MAGIC AND tgt.poicodentt = src.poicodentt
# MAGIC AND tgt.country_code = src.country_code
# MAGIC AND tgt.sales_date   = src.sales_date
# MAGIC WHEN MATCHED THEN UPDATE SET
# MAGIC   tgt.update_date   = CURRENT_DATE,
# MAGIC   tgt.total_tickets = src.total_tickets,
# MAGIC   tgt.energy_tickets    = src.energy_tickets,
# MAGIC   tgt.non_energy_tickets = src.non_energy_tickets
# MAGIC WHEN NOT MATCHED THEN INSERT (
# MAGIC   site_code,poicodentt, country_code, sales_date, update_date,
# MAGIC   total_tickets, energy_tickets, non_energy_tickets
# MAGIC ) VALUES (
# MAGIC   src.site_code,src.poicodentt, src.country_code, src.sales_date, CURRENT_DATE,
# MAGIC   src.total_tickets, src.energy_tickets, src.non_energy_tickets
# MAGIC );
# MAGIC