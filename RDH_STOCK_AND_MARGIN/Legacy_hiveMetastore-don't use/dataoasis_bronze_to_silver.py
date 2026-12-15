# Databricks notebook source
# MAGIC %md
# MAGIC Merge into silver tables from bronze

# COMMAND ----------

# MAGIC %sql
# MAGIC use hive_metastore.silver;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC delete from bronze.article where reference in (select distinct reference from bronze.article group by reference , country_code having count(*) > 1);
# MAGIC delete from silver.article where reference in (select distinct reference from silver.article group by reference , country_code having count(*) > 1);

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO silver.article as trg
# MAGIC USING bronze.article as src 
# MAGIC ON 
# MAGIC   trg.reference = src.reference
# MAGIC   AND
# MAGIC   trg.country_code = src.country_code
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     trg.barcode = src.barcode,
# MAGIC     trg.subfamilycode = src.subfamilycode,
# MAGIC     trg.subfamily = src.subfamily,
# MAGIC     trg.articlelabel = src.articlelabel,
# MAGIC     trg.consignment = src.consignment,
# MAGIC     trg.islocal = try_cast(src.islocal as BOOLEAN),
# MAGIC     trg.poicodesap = src.poicodesap,
# MAGIC     trg.date_comptable = src.date_comptable,
# MAGIC     trg.date_modification = now()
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
# MAGIC       islocal,
# MAGIC       country_code,
# MAGIC       date_comptable,
# MAGIC       date_creation,
# MAGIC       date_modification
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
# MAGIC       try_cast(src.islocal AS BOOLEAN),
# MAGIC       src.country_code,
# MAGIC       src.date_comptable,
# MAGIC       now(),
# MAGIC       now()    
# MAGIC     )
# MAGIC ;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC delete from bronze.cashier where cashierid in (select distinct cashierid from bronze.cashier group by cashierid , poicodesap having count(*) > 1);
# MAGIC delete from silver.cashier where cashierid in (select distinct cashierid from silver.cashier group by cashierid , poicodesap having count(*) > 1);

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO silver.cashier as trg
# MAGIC USING bronze.cashier as src 
# MAGIC ON 
# MAGIC   trg.cashierid = src.cashierid
# MAGIC   and
# MAGIC   trg.poicodesap = src.poicodesap
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     trg.cashiername = src.cashiername,
# MAGIC     trg.country_code = src.country_code,
# MAGIC     trg.date_comptable = src.date_comptable,
# MAGIC     trg.date_modification = now()
# MAGIC WHEN NOT MATCHED
# MAGIC   THEN INSERT
# MAGIC     (
# MAGIC       cashierid,
# MAGIC       cashiername,
# MAGIC       poicodesap,
# MAGIC       country_code,
# MAGIC       date_comptable,
# MAGIC       date_creation,
# MAGIC       date_modification
# MAGIC     )
# MAGIC   VALUES
# MAGIC     (
# MAGIC       src.cashierid,
# MAGIC       src.cashiername,
# MAGIC       src.poicodesap,
# MAGIC       src.country_code,
# MAGIC       src.date_comptable,
# MAGIC       now(),
# MAGIC       now()
# MAGIC     )
# MAGIC ;

# COMMAND ----------

# MAGIC %sql
# MAGIC delete from bronze.poireferentiel where poicodentt in (select distinct poicodentt from bronze.poireferentiel group by poicodentt  having count(*) > 1);

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO silver.poireferentiel as trg
# MAGIC USING bronze.poireferentiel as src 
# MAGIC ON 
# MAGIC   trg.poicodentt = src.poicodentt
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     trg.poicodesap = src.poicodesap,
# MAGIC     trg.country_code = src.country_code,
# MAGIC     trg.date_comptable = src.date_comptable,
# MAGIC     trg.date_modification = now()
# MAGIC WHEN NOT MATCHED
# MAGIC   THEN INSERT
# MAGIC     (
# MAGIC       poicodentt,
# MAGIC       poicodesap,
# MAGIC       country_code,
# MAGIC       date_comptable,
# MAGIC       date_creation,
# MAGIC       date_modification
# MAGIC     )
# MAGIC   VALUES
# MAGIC     (
# MAGIC       src.poicodentt,
# MAGIC       src.poicodesap,
# MAGIC       src.country_code,
# MAGIC       src.date_comptable,
# MAGIC       now(),
# MAGIC       now()
# MAGIC     )
# MAGIC ;

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO silver.promotionsale as trg
# MAGIC USING bronze.promotionsale as src 
# MAGIC ON 
# MAGIC   trg.promotionsaleid = src.promotionsaleid
# MAGIC   and 
# MAGIC   trg.transactionid = src.transactionid
# MAGIC   and 
# MAGIC   trg.transactionlinenumber = src.transactionlinenumber
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     trg.promotionname = src.promotionname,
# MAGIC     trg.reference = src.reference,
# MAGIC     trg.totaldiscountedamount = src.totaldiscountedamount,
# MAGIC     trg.unitarypricetax = src.unitarypricetax,
# MAGIC     trg.numberproductsimpactes = src.numberproductsimpactes,
# MAGIC     trg.country_code = src.country_code,
# MAGIC     trg.date_comptable = src.date_comptable,
# MAGIC     trg.date_modification = now()
# MAGIC WHEN NOT MATCHED
# MAGIC   THEN INSERT
# MAGIC     (
# MAGIC       promotionsaleid,
# MAGIC       transactionid,
# MAGIC       transactionlinenumber,
# MAGIC       reference,
# MAGIC       promotionname,
# MAGIC       totaldiscountedamount,
# MAGIC       unitarypricetax,
# MAGIC       numberproductsimpactes,
# MAGIC       country_code,
# MAGIC       date_comptable,
# MAGIC       date_creation,
# MAGIC       date_modification
# MAGIC     )
# MAGIC   VALUES
# MAGIC     (
# MAGIC       src.promotionsaleid,
# MAGIC       src.transactionid,
# MAGIC       src.transactionlinenumber,
# MAGIC       src.reference,
# MAGIC       src.promotionname,
# MAGIC       src.totaldiscountedamount,
# MAGIC       src.unitarypricetax,
# MAGIC       src.numberproductsimpactes,
# MAGIC       src.country_code,
# MAGIC       src.date_comptable,
# MAGIC       now(),
# MAGIC       now()
# MAGIC     )
# MAGIC ;

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO silver.transactionheader as trg
# MAGIC USING bronze.transactionheader as src 
# MAGIC ON 
# MAGIC   trg.transactionid = src.transactionid
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     trg.cashierid = src.cashierid,
# MAGIC     trg.poicodentt = src.poicodentt,
# MAGIC     trg.posid = src.posid,
# MAGIC     trg.datesale = TO_TIMESTAMP(src.datesale, "MM/dd/yyyy HH:mm:ss.SSS"),
# MAGIC     trg.taxablebase = src.taxablebase,
# MAGIC     trg.totaltax = src.totaltax,
# MAGIC     trg.subtotal = src.subtotal,
# MAGIC     trg.discountamount = src.discountamount,
# MAGIC     trg.totalamount = src.totalamount,
# MAGIC     trg.ispaid = src.ispaid,
# MAGIC     trg.origintransactionid = src.origintransactionid,
# MAGIC     trg.typetransaction = src.typetransaction,
# MAGIC     trg.country_code = src.country_code,
# MAGIC     trg.date_comptable = src.date_comptable,
# MAGIC     trg.date_modification = now()
# MAGIC WHEN NOT MATCHED
# MAGIC   THEN INSERT
# MAGIC     (
# MAGIC       transactionid,
# MAGIC       cashierid,
# MAGIC       poicodentt,
# MAGIC       posid,
# MAGIC       datesale,
# MAGIC       taxablebase,
# MAGIC       totaltax,
# MAGIC       subtotal,
# MAGIC       discountamount,
# MAGIC       totalamount,
# MAGIC       ispaid,
# MAGIC       origintransactionid,
# MAGIC       typetransaction,
# MAGIC       country_code,
# MAGIC       date_comptable,
# MAGIC       date_creation,
# MAGIC       date_modification
# MAGIC     )
# MAGIC   VALUES
# MAGIC     (
# MAGIC       src.transactionid,
# MAGIC       src.cashierid,
# MAGIC       src.poicodentt,
# MAGIC       src.posid,
# MAGIC       TO_TIMESTAMP(src.datesale, "MM/dd/yyyy HH:mm:ss.SSS"),
# MAGIC       src.taxablebase,
# MAGIC       src.totaltax,
# MAGIC       src.subtotal,
# MAGIC       src.discountamount,
# MAGIC       src.totalamount,
# MAGIC       src.ispaid,
# MAGIC       src.origintransactionid,
# MAGIC       src.typetransaction,
# MAGIC       src.country_code,
# MAGIC       src.date_comptable,
# MAGIC       now(),
# MAGIC       now()
# MAGIC     )
# MAGIC ;

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO silver.transactionpayment as trg
# MAGIC USING bronze.transactionpayment as src 
# MAGIC ON 
# MAGIC   trg.paymentid = src.paymentid 
# MAGIC   and 
# MAGIC   trg.transactionid = src.transactionid
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     trg.meanspaymentname = src.meanspaymentname,
# MAGIC     trg.datepayment = TO_TIMESTAMP(src.datepayment, "MM/dd/yyyy HH:mm:ss.SSS"),
# MAGIC     trg.amount = src.amount,
# MAGIC     trg.country_code = src.country_code,
# MAGIC     trg.date_comptable = src.date_comptable,
# MAGIC     trg.date_modification = now()
# MAGIC WHEN NOT MATCHED
# MAGIC   THEN INSERT
# MAGIC     (
# MAGIC       paymentid,
# MAGIC       transactionid,
# MAGIC       meanspaymentid,
# MAGIC       meanspaymentname,
# MAGIC       datepayment,
# MAGIC       amount,
# MAGIC       country_code,
# MAGIC       date_comptable,
# MAGIC       date_creation,
# MAGIC       date_modification
# MAGIC     )
# MAGIC   VALUES
# MAGIC     (
# MAGIC       src.paymentid,
# MAGIC       src.transactionid,
# MAGIC       src.meanspaymentid,
# MAGIC       src.meanspaymentname,
# MAGIC       TO_TIMESTAMP(src.datepayment, "MM/dd/yyyy HH:mm:ss.SSS"),
# MAGIC       try_cast(src.amount as NUMERIC),
# MAGIC       src.country_code,
# MAGIC       src.date_comptable,
# MAGIC       now(),
# MAGIC       now()
# MAGIC     )
# MAGIC ;

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO silver.transactions as trg
# MAGIC USING bronze.transactions as src 
# MAGIC ON 
# MAGIC   trg.transactionid = src.transactionid
# MAGIC   AND trg.transactionlinenumber = src.transactionlinenumber
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     trg.reference = src.reference,
# MAGIC     trg.quantity = src.quantity,
# MAGIC     trg.saleprice = src.saleprice,
# MAGIC     trg.taxablebase = src.taxablebase,
# MAGIC     trg.discount = src.discount,
# MAGIC     trg.amountdiscount = src.amountdiscount,
# MAGIC     trg.purchansingcostitem = src.purchansingcostitem,
# MAGIC     trg.weightedaveragecost = src.weightedaveragecost,
# MAGIC     trg.tax = src.tax,
# MAGIC     trg.amounttaxes = src.amounttaxes,
# MAGIC     trg.salesamount = src.salesamount,
# MAGIC     trg.realsalesprice = src.realsalesprice,
# MAGIC     trg.loyalty = src.loyalty,
# MAGIC     trg.loyaltybenefitamount = TRY_CAST(src.loyaltybenefitamount AS DECIMAL(15,4)),
# MAGIC     trg.loyaltycustomerid = src.loyaltycustomerid,
# MAGIC     trg.manualdiscountapplied = src.manualdiscountapplied,
# MAGIC     trg.promotionapplied = src.promotionapplied,
# MAGIC     trg.country_code = src.country_code,
# MAGIC     trg.date_comptable = src.date_comptable,
# MAGIC     trg.date_modification = now()
# MAGIC WHEN NOT MATCHED
# MAGIC   THEN INSERT
# MAGIC     (
# MAGIC       transactionid,
# MAGIC       transactionlinenumber,
# MAGIC       reference,
# MAGIC       quantity,
# MAGIC       saleprice,
# MAGIC       taxablebase,
# MAGIC       discount,
# MAGIC       amountdiscount,
# MAGIC       purchansingcostitem,
# MAGIC       weightedaveragecost,
# MAGIC       tax,
# MAGIC       amounttaxes,
# MAGIC       salesamount,
# MAGIC       realsalesprice,
# MAGIC       loyalty,
# MAGIC       loyaltybenefitamount,
# MAGIC       loyaltycustomerid,
# MAGIC       manualdiscountapplied,
# MAGIC       promotionapplied,
# MAGIC       country_code,
# MAGIC       date_comptable,
# MAGIC       date_creation,
# MAGIC       date_modification
# MAGIC     )
# MAGIC   VALUES
# MAGIC     (
# MAGIC       src.transactionid,
# MAGIC       src.transactionlinenumber,
# MAGIC       src.reference,
# MAGIC       src.quantity,
# MAGIC       src.saleprice,
# MAGIC       src.taxablebase,
# MAGIC       src.discount,
# MAGIC       src.amountdiscount,
# MAGIC       src.purchansingcostitem,
# MAGIC       src.weightedaveragecost,
# MAGIC       src.tax,
# MAGIC       src.amounttaxes,
# MAGIC       src.salesamount,
# MAGIC       src.realsalesprice,
# MAGIC       src.loyalty,
# MAGIC       src.loyaltybenefitamount,
# MAGIC       src.loyaltycustomerid,
# MAGIC       src.manualdiscountapplied,
# MAGIC       src.promotionapplied,
# MAGIC       src.country_code,
# MAGIC       src.date_comptable,
# MAGIC       now(),
# MAGIC       now()
# MAGIC     );
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO silver.segmentation as trg
# MAGIC USING bronze.segmentation as src 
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
# MAGIC     trg.subfamilyfrenchlabel = src.subfamilyfrenchlabel,
# MAGIC     trg.date_modification = now()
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
# MAGIC       subfamilyfrenchlabel, 
# MAGIC       date_creation,
# MAGIC       date_modification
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
# MAGIC       src.subfamilyfrenchlabel, 
# MAGIC       now(),
# MAGIC       now()    
# MAGIC     )
# MAGIC ;
