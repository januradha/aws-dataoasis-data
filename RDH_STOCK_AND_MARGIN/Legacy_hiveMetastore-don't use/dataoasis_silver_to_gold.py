# Databricks notebook source
# MAGIC %sql
# MAGIC TRUNCATE TABLE hive_metastore.gold.article;
# MAGIC TRUNCATE TABLE hive_metastore.gold.cashier;
# MAGIC TRUNCATE TABLE hive_metastore.gold.poireferentiel;
# MAGIC TRUNCATE TABLE hive_metastore.gold.transactions;

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO gold.article as trg
# MAGIC USING silver.article as src 
# MAGIC ON 
# MAGIC   trg.reference = src.reference
# MAGIC   and 
# MAGIC   trg.poicodesap = src.poicodesap
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     trg.barcode = src.barcode,
# MAGIC     trg.subfamilycode = src.subfamilycode,
# MAGIC     trg.subfamily = src.subfamily,
# MAGIC     trg.articlelabel = src.articlelabel,
# MAGIC     trg.consignment = src.consignment,
# MAGIC     trg.islocal = src.islocal 
# MAGIC WHEN NOT MATCHED
# MAGIC   THEN INSERT
# MAGIC     (
# MAGIC       reference,
# MAGIC       barcode,
# MAGIC       subfamilycode,
# MAGIC       subfamily,
# MAGIC       articlelabel,
# MAGIC       consignment,
# MAGIC       poicodesap,
# MAGIC       islocal
# MAGIC     )
# MAGIC   VALUES
# MAGIC     (
# MAGIC       src.reference,
# MAGIC       src.barcode,
# MAGIC       src.subfamilycode,
# MAGIC       src.subfamily,
# MAGIC       src.articlelabel,
# MAGIC       src.consignment,
# MAGIC       src.poicodesap,
# MAGIC       src.islocal  
# MAGIC     )
# MAGIC ;
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO gold.cashier as trg
# MAGIC USING silver.cashier as src 
# MAGIC ON 
# MAGIC   trg.cashierid = src.cashierid
# MAGIC   and
# MAGIC   trg.poicodesap = src.poicodesap
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     trg.cashiername = src.cashiername
# MAGIC WHEN NOT MATCHED
# MAGIC   THEN INSERT
# MAGIC     (
# MAGIC       cashierid,
# MAGIC       cashiername,
# MAGIC       poicodesap
# MAGIC     )
# MAGIC   VALUES
# MAGIC     (
# MAGIC       src.cashierid,
# MAGIC       src.cashiername,
# MAGIC       src.poicodesap
# MAGIC     )
# MAGIC ;

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO gold.poireferentiel as trg
# MAGIC USING silver.poireferentiel as src 
# MAGIC ON 
# MAGIC   trg.poicodentt = src.poicodentt
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     trg.poicodesap = src.poicodesap
# MAGIC WHEN NOT MATCHED
# MAGIC   THEN INSERT
# MAGIC     (
# MAGIC       poicodentt,
# MAGIC       poicodesap
# MAGIC     )
# MAGIC   VALUES
# MAGIC     (
# MAGIC       src.poicodentt,
# MAGIC       src.poicodesap
# MAGIC     )
# MAGIC ;

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP VIEW IF EXISTS temp_transactions;
# MAGIC CREATE TEMPORARY VIEW temp_transactions
# MAGIC AS 
# MAGIC select tr.date_comptable, 
# MAGIC   tr.reference, 
# MAGIC   sum(quantity) as quantity, 
# MAGIC   sum(amounttaxes) as amounttaxes, 
# MAGIC   sum(realsalesprice) as realsalesprice, 
# MAGIC   poi.poicodesap 
# MAGIC from silver.transactions tr 
# MAGIC left join silver.transactionheader tr_h 
# MAGIC   on tr.transactionid = tr_h.transactionid
# MAGIC left join silver.poireferentiel poi 
# MAGIC   on tr_h.poicodentt = poi.poicodentt 
# MAGIC group by tr.date_comptable , tr.reference , poi.poicodesap;
# MAGIC
# MAGIC MERGE INTO gold.transactions as trg
# MAGIC USING temp_transactions as src
# MAGIC ON 
# MAGIC   trg.reference = src.reference
# MAGIC   AND trg.poicodesap = src.poicodesap
# MAGIC   AND trg.date_comptable = src.date_comptable
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     trg.quantity = src.quantity,
# MAGIC     trg.amounttaxes = src.amounttaxes,
# MAGIC     trg.realsalesprice = src.realsalesprice
# MAGIC WHEN NOT MATCHED
# MAGIC   THEN INSERT 
# MAGIC   (
# MAGIC     reference,
# MAGIC     poicodesap,
# MAGIC     date_comptable,
# MAGIC     quantity,
# MAGIC     amounttaxes,
# MAGIC     realsalesprice
# MAGIC   ) 
# MAGIC   VALUES
# MAGIC   (
# MAGIC     src.reference,
# MAGIC     src.poicodesap,
# MAGIC     src.date_comptable,
# MAGIC     src.quantity,
# MAGIC     src.amounttaxes,
# MAGIC     src.realsalesprice
# MAGIC   );
# MAGIC
# MAGIC
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO gold.segmentation_produit as trg
# MAGIC USING silver.segmentation as src 
# MAGIC ON 
# MAGIC   trg.subfamilycode = src.subfamilycode
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     trg.categorycode = src.categorycode,
# MAGIC     trg.categoryenglishlabel = src.categoryenglishlabel,
# MAGIC     trg.categoryfrenchlabel = src.categoryfrenchlabel,
# MAGIC     trg.familycode = src.familycode,
# MAGIC     trg.familyenglishlabel = src.familyenglishlabel,
# MAGIC     trg.familyfrenchlabel = src.familyfrenchlabel,
# MAGIC     trg.subfamilyenglishlabel = src.subfamilyenglishlabel,
# MAGIC     trg.subfamilyfrenchlabel = src.subfamilyfrenchlabel
# MAGIC WHEN NOT MATCHED
# MAGIC   THEN INSERT
# MAGIC     (
# MAGIC       categorycode, 
# MAGIC       categoryenglishlabel,
# MAGIC       categoryfrenchlabel,
# MAGIC       familycode,
# MAGIC       familyenglishlabel,
# MAGIC       familyfrenchlabel,
# MAGIC       subfamilycode, 
# MAGIC       subfamilyenglishlabel,
# MAGIC       subfamilyfrenchlabel
# MAGIC     )
# MAGIC   VALUES
# MAGIC     (
# MAGIC       src.categorycode, 
# MAGIC       src.categoryenglishlabel,
# MAGIC       src.categoryfrenchlabel,
# MAGIC       src.familycode,
# MAGIC       src.familyenglishlabel,
# MAGIC       src.familyfrenchlabel,
# MAGIC       src.subfamilycode, 
# MAGIC       src.subfamilyenglishlabel,
# MAGIC       src.subfamilyfrenchlabel
# MAGIC     )
# MAGIC ;

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP VIEW IF EXISTS gold.transactions_view;
# MAGIC CREATE VIEW gold.transactions_view
# MAGIC AS 
# MAGIC select tr.date_comptable,
# MAGIC   tr.transactionid, 
# MAGIC   tr.reference, 
# MAGIC   sum(quantity) as quantity, 
# MAGIC   sum(amounttaxes) as amounttaxes, 
# MAGIC   sum(realsalesprice) as realsalesprice, 
# MAGIC   poi.poicodesap 
# MAGIC from silver.transactions tr 
# MAGIC left join silver.transactionheader tr_h 
# MAGIC   on tr.transactionid = tr_h.transactionid
# MAGIC left join silver.poireferentiel poi 
# MAGIC   on tr_h.poicodentt = poi.poicodentt 
# MAGIC group by tr.date_comptable , tr.reference , poi.poicodesap, tr.transactionid;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC --Update Current Month column 
# MAGIC UPDATE gold.calendar SET currentmonth = LEFT(datecomptable,6);
# MAGIC
# MAGIC UPDATE gold.calendar SET  currentmonth ='Current Month'
# MAGIC WHERE calendar.currentmonth = date_format(GETDATE(), 'yyyyMM');
# MAGIC --Update Current day column 
# MAGIC Update gold.calendar set currentday = calendar.date;
# MAGIC
# MAGIC Update gold.calendar set  currentday ='AUJOURDHUI'
# MAGIC where datecomptable = date_format(GETDATE(), 'yyyyMMdd');
# MAGIC
# MAGIC Update gold.calendar set  currentday ='HIER'
# MAGIC where datecomptable = date_format(GETDATE()- INTERVAL 1 DAY, 'yyyyMMdd'); 
# MAGIC
# MAGIC Update gold.calendar set  currentday ='AVANT-HIER'
# MAGIC where datecomptable = date_format(GETDATE()- INTERVAL 2 DAY, 'yyyyMMdd');
