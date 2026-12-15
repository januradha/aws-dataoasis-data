# Databricks notebook source
# DBTITLE 1,SAP CODE Missing
# MAGIC %sql
# MAGIC ---Poireferential has poicodentt but sapcode null or <>10 length 
# MAGIC
# MAGIC Create or replace view new_mobilities_and_marketing.ba_retaildatahub__a__gold.poiref_anomaly_view AS
# MAGIC select distinct
# MAGIC   country_code,
# MAGIC   RIGHT(poicodentt, 2) as site_number
# MAGIC from
# MAGIC   new_mobilities_and_marketing.ba_retaildatahub__a__silver.poireferentiel_reject;

# COMMAND ----------

# DBTITLE 1,Segmentation Subfamilycode Missing
# MAGIC %sql
# MAGIC ----segmentation subfamily code missing but seen in article TABLE
# MAGIC
# MAGIC Create or replace view  new_mobilities_and_marketing.ba_retaildatahub__a__gold.seg_subfamcode_anomaly_view
# MAGIC AS
# MAGIC SELECT DISTINCT
# MAGIC   tr.country_code,
# MAGIC   --tr.reference AS article_reference,
# MAGIC   LEFT(tr.reference,5) as company_code,
# MAGIC   SUBSTRING(tr.reference, 6, LENGTH(tr.reference)) AS article_reference,
# MAGIC   art.subfamilycode as art_subfamilycode,
# MAGIC   art.subfamily AS art_subfamily,
# MAGIC   art.articlelabel AS art_label,
# MAGIC   seg.subfamilycode AS seg_subfamilycode
# MAGIC FROM
# MAGIC new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions tr
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.article art
# MAGIC       ON art.reference = tr.reference
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.segmentation seg
# MAGIC       ON seg.subfamilycode = art.subfamilycode
# MAGIC WHERE art.reference IS NOT NULL
# MAGIC   AND seg.subfamilycode IS NULL;

# COMMAND ----------

# DBTITLE 1,No transactions collected
# MAGIC %sql
# MAGIC --transaction header missing but seen in transactions
# MAGIC   
# MAGIC Create or replace view new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_header_anomaly_view AS
# MAGIC SELECT DISTINCT
# MAGIC   tr.country_code,
# MAGIC   tr.transactionid
# MAGIC FROM
# MAGIC new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions tr
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader th ON tr.transactionid = th.transactionid
# MAGIC WHERE th.transactionid is null;

# COMMAND ----------

# DBTITLE 1,StationData Rejected SAPCODES
# MAGIC %sql
# MAGIC Create or replace view new_mobilities_and_marketing.ba_retaildatahub__a__gold.stationdata_anomaly_view AS
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_stationdata;

# COMMAND ----------

# DBTITLE 1,Item reference missing
# MAGIC %sql
# MAGIC ---Article reference missing but seen in transactions table
# MAGIC
# MAGIC
# MAGIC Create or replace view new_mobilities_and_marketing.ba_retaildatahub__a__gold.article_reference_anomaly_view AS
# MAGIC select
# MAGIC   distinct tr.country_code,
# MAGIC   --tr.transactionid,
# MAGIC   --tr.reference as trans_reference,
# MAGIC   LEFT(tr.reference,5) as company_code,
# MAGIC   SUBSTRING(tr.reference, 6, LENGTH(tr.reference)) AS article_reference,
# MAGIC   art.reference,
# MAGIC   art.subfamilycode
# MAGIC FROM
# MAGIC   new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions tr
# MAGIC   left JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.article art on art.reference = tr.reference
# MAGIC where
# MAGIC   art.reference is null;

# COMMAND ----------

# DBTITLE 1,Missing territory manager
# MAGIC %sql
# MAGIC Create or replace view new_mobilities_and_marketing.ba_retaildatahub__a__gold.stndata_territorymgr_anomaly_view AS
# MAGIC select distinct sapcode, affiliate, subzone, site
# MAGIC from new_mobilities_and_marketing.ba_retaildatahub__a__silver.stationdata
# MAGIC where territorymanager is null;

# COMMAND ----------

# DBTITLE 1,Missing sitemail
# MAGIC %sql
# MAGIC Create or replace view new_mobilities_and_marketing.ba_retaildatahub__a__gold.stndata_sitemail_anomaly_view AS
# MAGIC select distinct sapcode, affiliate, subzone, site
# MAGIC from new_mobilities_and_marketing.ba_retaildatahub__a__silver.stationdata
# MAGIC where sitemail is null;
# MAGIC

# COMMAND ----------

# DBTITLE 1,Sapcode missing in BackOffice
# MAGIC %sql
# MAGIC --DROP VIEW IF EXISTS new_mobilities_and_marketing.ba_retaildatahub__a__gold.backoff_sapcode_anomaly_view;
# MAGIC create or replace view new_mobilities_and_marketing.ba_retaildatahub__a__gold.backoff_sapcode_anomaly_view as
# MAGIC select distinct pr.country_code,
# MAGIC pr.poicodentt, 
# MAGIC left(pr.poicodentt,5) as company_code,
# MAGIC substring(pr.poicodentt,6,10) as site_number,
# MAGIC pr.poicodesap
# MAGIC from  new_mobilities_and_marketing.ba_retaildatahub__a__silver.poireferentiel_reject pr
# MAGIC left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.poireferentiel poi on poi.poicodentt=pr.poicodentt
# MAGIC where (pr.poicodesap is null or upper(pr.poicodesap) not like '%OLD%'or upper(pr.poicodesap) not like '%DISCARDED%')
