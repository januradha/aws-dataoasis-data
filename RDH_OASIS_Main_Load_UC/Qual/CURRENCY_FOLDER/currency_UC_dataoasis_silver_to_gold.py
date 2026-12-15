# Databricks notebook source
# DBTITLE 1,Truncate gold layer
# %sql
# TRUNCATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__gold.article;
# TRUNCATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__gold.cashier;
# TRUNCATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__gold.poireferentiel;
# TRUNCATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_curr_release;

# COMMAND ----------



# COMMAND ----------

# DBTITLE 1,Load Gold Article
# %sql
# DROP VIEW IF EXISTS temp_article_gold;
# CREATE TEMPORARY VIEW temp_article_gold
# AS
# SELECT *
# from new_mobilities_and_marketing.ba_retaildatahub__a__silver.article
# where date_comptable>='20250101';


# MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__a__gold.article as trg
# USING temp_article_gold as src --silver.article as src 
# ON 
#   trg.reference = src.reference
#   and 
#   trg.poicodesap = src.poicodesap
# WHEN MATCHED THEN
#   UPDATE SET
#     trg.barcode = src.barcode,
#     trg.subfamilycode = src.subfamilycode,
#     trg.subfamily = src.subfamily,
#     trg.articlelabel = src.articlelabel,
#     trg.consignment = src.consignment,
#     trg.islocal = src.islocal 
# WHEN NOT MATCHED
#   THEN INSERT
#     (
#       reference,
#       barcode,
#       subfamilycode,
#       subfamily,
#       articlelabel,
#       consignment,
#       poicodesap,
#       islocal
#     )
#   VALUES
#     (
#       src.reference,
#       src.barcode,
#       src.subfamilycode,
#       src.subfamily,
#       src.articlelabel,
#       src.consignment,
#       src.poicodesap,
#       src.islocal  
#     )
# ;



# COMMAND ----------

# DBTITLE 1,Load gold Cashier
# %sql
# DROP VIEW IF EXISTS temp_cashier_gold;
# CREATE TEMPORARY VIEW temp_cashier_gold AS
# SELECT *
# FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.cashier
# WHERE date_comptable >= '20250101';

# MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__a__gold.cashier as trg
# USING temp_cashier_gold as src 
# ON 
#   trg.cashierid = src.cashierid
#   and
#   trg.poicodesap = src.poicodesap
# WHEN MATCHED THEN
#   UPDATE SET
#     trg.cashiername = src.cashiername
# WHEN NOT MATCHED
#   THEN INSERT
#     (
#       cashierid,
#       cashiername,
#       poicodesap
#     )
#   VALUES
#     (
#       src.cashierid,
#       src.cashiername,
#       src.poicodesap
#     )
# ;

# COMMAND ----------

# DBTITLE 1,Load gold poireferential
# %sql
# DROP VIEW IF EXISTS temp_poireferentiel_gold;
# CREATE TEMPORARY VIEW temp_poireferentiel_gold AS
# SELECT *
# FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.poireferentiel
# WHERE date_comptable >= '20250101';

# MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__a__gold.poireferentiel as trg
# USING temp_poireferentiel_gold as src 
# ON 
#   trg.poicodentt = src.poicodentt
# WHEN MATCHED THEN
#   UPDATE SET
#     trg.poicodesap = src.poicodesap
# WHEN NOT MATCHED
#   THEN INSERT
#     (
#       poicodentt,
#       poicodesap
#     )
#   VALUES
#     (
#       src.poicodentt,
#       src.poicodesap
#     )
# ;

# COMMAND ----------

# DBTITLE 1,Gold Transactions
# %sql
# DROP VIEW IF EXISTS temp_transactions;
# CREATE TEMPORARY VIEW temp_transactions
# AS 
# select tr.date_comptable, 
#   tr_h.datesale,
#   to_date(tr_h.datesale,'YYYY-MM-DD') as sales_date,
#   tr.reference, 
#   sum(quantity) as quantity, 
#   sum(amounttaxes) as amounttaxes, 
#   sum(realsalesprice) as realsalesprice, 
#   poi.poicodesap 
# from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions tr 
# left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader tr_h on tr.transactionid = tr_h.transactionid
# left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.poireferentiel poi on tr_h.poicodentt = poi.poicodentt 
#   where tr.date_comptable>='20250101'  --old 2024 data is corrupted, so inlude only 2025 and above
# group by tr.date_comptable ,tr_h.datesale, to_date(tr_h.datesale,'YYYY-MM-DD'), tr.reference , poi.poicodesap;

# MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_curr_release as trg
# USING temp_transactions as src
# ON 
#   trg.reference = src.reference
#   AND trg.poicodesap = src.poicodesap
# --AND trg.date_comptable = src.date_comptable
#   AND trg.datesale = src.datesale
# WHEN MATCHED THEN
#   UPDATE SET
#     trg.quantity = src.quantity,
#     trg.amounttaxes = src.amounttaxes,
#     trg.realsalesprice = src.realsalesprice
# WHEN NOT MATCHED
#   THEN INSERT 
#   (
#     reference,
#     poicodesap,
#     date_comptable,
#     datesale,
#     sales_date,
#     quantity,
#     amounttaxes,
#     realsalesprice
#   ) 
#   VALUES
#   (
#     src.reference,
#     src.poicodesap,
#     src.date_comptable,
#     src.datesale,
#     src.sales_date,
#     src.quantity,
#     src.amounttaxes,
#     src.realsalesprice
#   );



# COMMAND ----------

# DBTITLE 1,updated-currency-Gold Transactions
# MAGIC %sql
# MAGIC -- xyzxcsdfsdf
# MAGIC -- DROP VIEW IF EXISTS tempp_transactions;
# MAGIC -- CREATE TEMPORARY VIEW tempp_transactions
# MAGIC -- AS 
# MAGIC -- select tr.date_comptable, 
# MAGIC --   tr_h.datesale,
# MAGIC --   to_date(tr_h.datesale,'YYYY-MM-DD') as sales_date,
# MAGIC --   tr.reference, 
# MAGIC --   sum(quantity) as quantity, 
# MAGIC --   sum(amounttaxes) as amounttaxes, 
# MAGIC --   sum(realsalesprice) as realsalesprice, 
# MAGIC --   poi.poicodesap
# MAGIC --   ,sum(tr.realsalesprice_eur) as realsalesprice_eur,
# MAGIC --   sum(tr.realsalesprice_usd) as realsalesprice_usd,
# MAGIC --   sum(tr.amounttaxes_eur) as amounttaxes_eur,
# MAGIC --   sum(tr.amounttaxes_usd) as amounttaxes_usd 
# MAGIC
# MAGIC -- from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions_currency tr 
# MAGIC -- left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader_currency tr_h on tr.transactionid = tr_h.transactionid
# MAGIC -- left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.poireferentiel poi on tr_h.poicodentt = poi.poicodentt 
# MAGIC --   where tr.date_comptable>='20250101'  --old 2024 data is corrupted, so inlude only 2025 and above
# MAGIC -- group by tr.date_comptable ,tr_h.datesale, to_date(tr_h.datesale,'YYYY-MM-DD'), tr.reference , poi.poicodesap;
# MAGIC
# MAGIC -- MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_currency as trg
# MAGIC -- USING tempp_transactions as src
# MAGIC -- ON 
# MAGIC --   trg.reference = src.reference
# MAGIC --   AND trg.poicodesap = src.poicodesap
# MAGIC -- --AND trg.date_comptable = src.date_comptable
# MAGIC --   AND trg.datesale = src.datesale
# MAGIC -- WHEN MATCHED THEN
# MAGIC --   UPDATE SET
# MAGIC --     trg.quantity = src.quantity,
# MAGIC --     trg.amounttaxes = src.amounttaxes,
# MAGIC --     trg.realsalesprice = src.realsalesprice
# MAGIC --     ,trg.amounttaxes_eur = src.amounttaxes_eur,
# MAGIC --     trg.amounttaxes_usd = src.amounttaxes_usd,
# MAGIC --     trg.realsalesprice_eur = src.realsalesprice_eur,
# MAGIC --     trg.realsalesprice_usd = src.realsalesprice_usd
# MAGIC -- WHEN NOT MATCHED
# MAGIC --   THEN INSERT 
# MAGIC --   (
# MAGIC --     reference,
# MAGIC --     poicodesap,
# MAGIC --     date_comptable,
# MAGIC --     datesale,
# MAGIC --     sales_date,
# MAGIC --     quantity,
# MAGIC --     amounttaxes,
# MAGIC --     realsalesprice
# MAGIC --     ,realsalesprice_eur,
# MAGIC --     realsalesprice_usd,
# MAGIC --     amounttaxes_eur,
# MAGIC --     amounttaxes_usd
# MAGIC --   ) 
# MAGIC --   VALUES
# MAGIC --   (
# MAGIC --     src.reference,
# MAGIC --     src.poicodesap,
# MAGIC --     src.date_comptable,
# MAGIC --     src.datesale,
# MAGIC --     src.sales_date,
# MAGIC --     src.quantity,
# MAGIC --     src.amounttaxes,
# MAGIC --     src.realsalesprice
# MAGIC --     ,src.realsalesprice_eur,
# MAGIC --     src.realsalesprice_usd,
# MAGIC --     src.amounttaxes_eur,
# MAGIC --     src.amounttaxes_usd
# MAGIC --   );
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select tr.date_comptable, 
# MAGIC --   tr_h.datesale,
# MAGIC --   to_date(tr_h.datesale,'YYYY-MM-DD') as sales_date,
# MAGIC --   tr.reference, 
# MAGIC --   sum(quantity) as quantity, 
# MAGIC --   sum(amounttaxes) as amounttaxes, 
# MAGIC --   sum(realsalesprice) as realsalesprice, 
# MAGIC --   poi.poicodesap
# MAGIC --   ,sum(tr.realsalesprice_eur) as realsalesprice_eur,
# MAGIC --   sum(tr.realsalesprice_usd) as realsalesprice_usd
# MAGIC
# MAGIC -- from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions_currency tr 
# MAGIC -- left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader_currency tr_h on tr.transactionid = tr_h.transactionid
# MAGIC -- left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.poireferentiel poi on tr_h.poicodentt = poi.poicodentt 
# MAGIC --   where tr.date_comptable>='20250101'  --old 2024 data is corrupted, so inlude only 2025 and above
# MAGIC -- group by tr.date_comptable ,tr_h.datesale, to_date(tr_h.datesale,'YYYY-MM-DD'), tr.reference , poi.poicodesap
# MAGIC
# MAGIC -- select * from new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_currency
# MAGIC -- CREATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_currency
# MAGIC -- USING delta
# MAGIC -- AS
# MAGIC -- SELECT * FROM  tempp_transactions;
# MAGIC
# MAGIC -- CREATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_currency
# MAGIC -- USING delta
# MAGIC -- AS 
# MAGIC -- SELECT *
# MAGIC -- FROM tempp_transactions
# MAGIC -- WHERE 1=0;
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_currency;
# MAGIC -- select * from new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_view_currency;

# COMMAND ----------

# DBTITLE 1,updateed-currency-Gold Transactions View
# MAGIC %sql
# MAGIC -- xyz
# MAGIC -- DROP VIEW IF EXISTS new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_view_currency;
# MAGIC -- CREATE VIEW new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_view_currency
# MAGIC -- AS 
# MAGIC -- select tr.date_comptable,
# MAGIC --   tr_h.datesale, 
# MAGIC --   to_date(tr_h.datesale,'YYYY-MM-DD') as sales_date,
# MAGIC --   tr.transactionid, 
# MAGIC --   tr.reference, 
# MAGIC --   sum(quantity) as quantity, 
# MAGIC --   sum(amounttaxes) as amounttaxes, 
# MAGIC --   sum(realsalesprice) as realsalesprice, 
# MAGIC --   sum(amounttaxes_eur) as amounttaxes_eur,
# MAGIC --   sum(amounttaxes_usd) as amounttaxes_usd,  
# MAGIC --   sum(realsalesprice_eur) as realsalesprice_eur,
# MAGIC --   sum(realsalesprice_usd) as realsalesprice_usd,
# MAGIC --   poi.poicodesap 
# MAGIC -- from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions_currency tr 
# MAGIC -- left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader_currency tr_h on tr.transactionid = tr_h.transactionid
# MAGIC -- left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.poireferentiel poi on tr_h.poicodentt = poi.poicodentt 
# MAGIC -- where tr.date_comptable>='20250101'
# MAGIC -- group by tr.date_comptable , tr_h.datesale, to_date(tr_h.datesale,'YYYY-MM-DD'), tr.reference , poi.poicodesap, tr.transactionid;
# MAGIC

# COMMAND ----------

# DBTITLE 1,Gold Transactions View
# %sql
# DROP VIEW IF EXISTS new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_view;
# CREATE VIEW new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_view
# AS 
# select tr.date_comptable,
#   tr_h.datesale, 
#   to_date(tr_h.datesale,'YYYY-MM-DD') as sales_date,
#   tr.transactionid, 
#   tr.reference, 
#   sum(quantity) as quantity, 
#   sum(amounttaxes) as amounttaxes, 
#   sum(realsalesprice) as realsalesprice, 
#   poi.poicodesap 
# from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions tr 
# left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader tr_h on tr.transactionid = tr_h.transactionid
# left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.poireferentiel poi on tr_h.poicodentt = poi.poicodentt 
# where tr.date_comptable>='20250101'
# group by tr.date_comptable , tr_h.datesale, to_date(tr_h.datesale,'YYYY-MM-DD'), tr.reference , poi.poicodesap, tr.transactionid;


# COMMAND ----------

# DBTITLE 1,Update Gold Calendar
# %sql
# --Update Current Month column 
# UPDATE new_mobilities_and_marketing.ba_retaildatahub__a__gold.calendar SET currentmonth = LEFT(datecomptable,6);

# UPDATE new_mobilities_and_marketing.ba_retaildatahub__a__gold.calendar SET  currentmonth ='Current Month'
# WHERE calendar.currentmonth = date_format(GETDATE(), 'yyyyMM');
# --Update Current day column 
# Update new_mobilities_and_marketing.ba_retaildatahub__a__gold.calendar set currentday = calendar.date;

# Update new_mobilities_and_marketing.ba_retaildatahub__a__gold.calendar set  currentday ='AUJOURDHUI'
# where datecomptable = date_format(GETDATE(), 'yyyyMMdd');

# Update new_mobilities_and_marketing.ba_retaildatahub__a__gold.calendar set  currentday ='HIER'
# where datecomptable = date_format(GETDATE()- INTERVAL 1 DAY, 'yyyyMMdd'); 

# Update new_mobilities_and_marketing.ba_retaildatahub__a__gold.calendar set  currentday ='AVANT-HIER'
# where datecomptable = date_format(GETDATE()- INTERVAL 2 DAY, 'yyyyMMdd');

# COMMAND ----------

# DBTITLE 1,IMPLEmentaion
# Update Silver Layer Schema : Modify existing silver-layer tables to incorporate the new currency column values.
# 2.One-Time Backfill Job : a. Develop a one-time job that calculates the _eur and _usd values.
                            # b.Update the historical records in silver tables so that existing data aligns with the new tabel structure.
#3. Bronze → Silver Data Flow Changes:
    #   a.Update the bronze-to-silver ingestion job to first load data into a staging table in
    #     the silver layer.
    #   b.Implement logic in the staging-to-final silver's table by apply currency entity calculations before inserting into the 
    #     actual silver table. (This approch can be replaned. but for safty, using the staging)
# 4.Update Gold Layer : Modify the gold-layer schema to match the updated silver tables.
# 5.for missing enteries, a new job need to desing which will pick only the exception row and calculate the currency