# Databricks notebook source
# MAGIC %sql
# MAGIC -- DROP VIEW IF EXISTS temp_transactions_org;
# MAGIC -- CREATE TEMPORARY VIEW temp_transactions_org
# MAGIC -- AS 
# MAGIC -- select tr.date_comptable, 
# MAGIC --   tr_h.datesale,
# MAGIC --   to_date(tr_h.datesale,'YYYY-MM-DD') as sales_date,
# MAGIC --   tr.reference, 
# MAGIC --   sum(quantity) as quantity, 
# MAGIC --   sum(amounttaxes) as amounttaxes, 
# MAGIC --   sum(realsalesprice) as realsalesprice, 
# MAGIC --   poi.poicodesap 
# MAGIC -- from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions_curr_release tr 
# MAGIC -- left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader_curr_release tr_h on tr.transactionid = tr_h.transactionid
# MAGIC -- left join new_mobilities_and_marketing.ba_retaildatahub__p__silver.poireferentiel poi on tr_h.poicodentt = poi.poicodentt 
# MAGIC --   where tr.date_comptable>='20250101'  
# MAGIC -- group by tr.date_comptable ,tr_h.datesale, to_date(tr_h.datesale,'YYYY-MM-DD'), tr.reference , poi.poicodesap;
# MAGIC
# MAGIC -- MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_curr_release as trg
# MAGIC -- USING temp_transactions_org as src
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
# MAGIC --   );