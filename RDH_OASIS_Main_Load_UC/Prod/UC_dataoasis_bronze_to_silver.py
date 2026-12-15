# Databricks notebook source
# MAGIC %md
# MAGIC Merge into silver tables from bronze

# COMMAND ----------

# DBTITLE 1,Use silver schema from hive_metastore
# MAGIC %sql
# MAGIC use new_mobilities_and_marketing.ba_retaildatahub__p__silver;
# MAGIC

# COMMAND ----------

# DBTITLE 1,Load silver.article table
# MAGIC %sql
# MAGIC
# MAGIC DROP VIEW IF EXISTS temp_article;
# MAGIC CREATE TEMPORARY VIEW temp_article
# MAGIC AS
# MAGIC SELECT * FROM(
# MAGIC SELECT DISTINCT
# MAGIC       reference,
# MAGIC       barcode,
# MAGIC       CASE WHEN LENGTH(subfamilycode)>5 THEN RIGHT(subfamilycode,5) ELSE subfamilycode END as subfamilycode,
# MAGIC       subfamily,
# MAGIC       articlelabel,
# MAGIC       consignment,
# MAGIC       poicodesap,
# MAGIC       try_cast(islocal AS BOOLEAN),
# MAGIC       country_code,
# MAGIC       date_comptable,
# MAGIC 	  row_number() over (partition by reference order by date_comptable desc) as rnk
# MAGIC 	  FROM new_mobilities_and_marketing.ba_retaildatahub__p__bronze.article
# MAGIC 	  )
# MAGIC 	  WHERE rnk=1;
# MAGIC 	  
# MAGIC MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__p__silver.article as trg
# MAGIC USING temp_article as src 
# MAGIC ON 
# MAGIC   trg.reference = src.reference
# MAGIC   AND trg.country_code = src.country_code
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     trg.barcode = src.barcode,
# MAGIC     trg.subfamilycode = src.subfamilycode,
# MAGIC 	  --trg.country_code = src.country_code,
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

# COMMAND ----------

# DBTITLE 1,Load silver.cashier
# MAGIC %sql
# MAGIC DROP VIEW IF EXISTS temp_cashier;
# MAGIC CREATE TEMPORARY VIEW temp_cashier
# MAGIC AS
# MAGIC SELECT * from (
# MAGIC SELECT 
# MAGIC cashierid,
# MAGIC cashiername,
# MAGIC poicodesap,
# MAGIC country_code,
# MAGIC date_comptable,
# MAGIC row_number() over (partition by cashierid order by date_comptable desc) as rnk
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__p__bronze.cashier
# MAGIC )
# MAGIC WHERE rnk=1;
# MAGIC
# MAGIC MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__p__silver.cashier as trg
# MAGIC USING temp_cashier as src 
# MAGIC ON trg.cashierid = src.cashierid
# MAGIC and trg.poicodesap = src.poicodesap
# MAGIC  WHEN MATCHED THEN
# MAGIC    UPDATE SET
# MAGIC      trg.cashiername = src.cashiername,
# MAGIC 	  --trg.poicodesap = src.poicodesap,
# MAGIC      trg.country_code = src.country_code,
# MAGIC      trg.date_comptable = src.date_comptable,
# MAGIC      trg.date_modification = now()
# MAGIC  WHEN NOT MATCHED
# MAGIC    THEN INSERT
# MAGIC      (
# MAGIC        cashierid,
# MAGIC        cashiername,
# MAGIC        poicodesap,
# MAGIC        country_code,
# MAGIC        date_comptable,
# MAGIC        date_creation,
# MAGIC        date_modification
# MAGIC      )
# MAGIC    VALUES
# MAGIC      (
# MAGIC        src.cashierid,
# MAGIC        src.cashiername,
# MAGIC        src.poicodesap,
# MAGIC        src.country_code,
# MAGIC        src.date_comptable,
# MAGIC        now(),
# MAGIC        now()
# MAGIC      )
# MAGIC  ;
# MAGIC

# COMMAND ----------

# DBTITLE 1,Load silver.poireferential
# MAGIC %sql
# MAGIC DROP VIEW IF EXISTS temp_poireferential;
# MAGIC CREATE TEMPORARY VIEW temp_poireferential
# MAGIC AS
# MAGIC SELECT * from (
# MAGIC SELECT DISTINCT
# MAGIC poicodentt,
# MAGIC poicodesap,
# MAGIC country_code,
# MAGIC date_comptable,
# MAGIC row_number() over (partition by poicodentt order by date_comptable desc) as rnk
# MAGIC from new_mobilities_and_marketing.ba_retaildatahub__p__bronze.poireferentiel
# MAGIC )
# MAGIC where rnk=1;
# MAGIC
# MAGIC MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__p__silver.poireferentiel as trg
# MAGIC USING temp_poireferential as src 
# MAGIC ON trg.poicodentt = src.poicodentt
# MAGIC WHEN MATCHED THEN
# MAGIC UPDATE SET
# MAGIC      trg.poicodesap = src.poicodesap,
# MAGIC      trg.country_code = src.country_code,
# MAGIC      trg.date_comptable = src.date_comptable,
# MAGIC      trg.date_modification = now()
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT
# MAGIC      (
# MAGIC        poicodentt,
# MAGIC        poicodesap,
# MAGIC        country_code,
# MAGIC        date_comptable,
# MAGIC        date_creation,
# MAGIC        date_modification
# MAGIC      )
# MAGIC    VALUES
# MAGIC      (
# MAGIC        src.poicodentt,
# MAGIC        src.poicodesap,
# MAGIC        src.country_code,
# MAGIC        src.date_comptable,
# MAGIC        now(),
# MAGIC        now()
# MAGIC      )
# MAGIC  ;

# COMMAND ----------

# DBTITLE 1,Load silver.promotionsale
# MAGIC %sql
# MAGIC
# MAGIC DROP VIEW IF EXISTS temp_promotionsale;
# MAGIC CREATE TEMPORARY VIEW temp_promotionsale
# MAGIC AS
# MAGIC select * from(
# MAGIC select distinct
# MAGIC promotionsaleid,
# MAGIC transactionid,
# MAGIC transactionlinenumber,
# MAGIC reference,
# MAGIC promotionname,
# MAGIC totaldiscountedamount,
# MAGIC unitarypricetax,
# MAGIC numberproductsimpactes,
# MAGIC country_code,
# MAGIC date_comptable,
# MAGIC row_number() over (partition by promotionsaleid,transactionid,transactionlinenumber
# MAGIC  order by date_comptable desc) as rnk
# MAGIC from new_mobilities_and_marketing.ba_retaildatahub__p__bronze.promotionsale
# MAGIC )
# MAGIC where rnk=1;
# MAGIC 	  
# MAGIC MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__p__silver.promotionsale as trg
# MAGIC USING temp_promotionsale as src 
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

# DBTITLE 1,Load silver.transactionheader
# MAGIC %sql
# MAGIC DROP VIEW IF EXISTS temp_transactionheader;
# MAGIC CREATE TEMPORARY VIEW temp_transactionheader
# MAGIC AS
# MAGIC SELECT * from (
# MAGIC SELECT DISTINCT
# MAGIC transactionid,
# MAGIC cashierid,
# MAGIC poicodentt,
# MAGIC posid,
# MAGIC TO_TIMESTAMP(datesale, "MM/dd/yyyy HH:mm:ss.SSS")datesale,
# MAGIC taxablebase,
# MAGIC totaltax,
# MAGIC subtotal,
# MAGIC discountamount,
# MAGIC totalamount,
# MAGIC ispaid,
# MAGIC origintransactionid,
# MAGIC typetransaction,
# MAGIC country_code,
# MAGIC date_comptable,
# MAGIC row_number() over (partition by transactionid order by date_comptable desc) as rnk
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__p__bronze.transactionheader
# MAGIC )
# MAGIC WHERE rnk=1;
# MAGIC
# MAGIC
# MAGIC MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__p__silver.transactionheader as trg
# MAGIC  USING temp_transactionheader as src 
# MAGIC  ON 
# MAGIC    trg.transactionid = src.transactionid
# MAGIC  WHEN MATCHED THEN
# MAGIC    UPDATE SET
# MAGIC      trg.cashierid = src.cashierid,
# MAGIC      trg.poicodentt = src.poicodentt,
# MAGIC      trg.posid = src.posid,
# MAGIC      trg.datesale = src.datesale,
# MAGIC      trg.taxablebase = src.taxablebase,
# MAGIC      trg.totaltax = src.totaltax,
# MAGIC      trg.subtotal = src.subtotal,
# MAGIC      trg.discountamount = src.discountamount,
# MAGIC      trg.totalamount = src.totalamount,
# MAGIC      trg.ispaid = src.ispaid,
# MAGIC      trg.origintransactionid = src.origintransactionid,
# MAGIC      trg.typetransaction = src.typetransaction,
# MAGIC      trg.country_code = src.country_code,
# MAGIC      trg.date_comptable = src.date_comptable,
# MAGIC      trg.date_modification = now()
# MAGIC  WHEN NOT MATCHED
# MAGIC    THEN INSERT
# MAGIC      (
# MAGIC        transactionid,
# MAGIC        cashierid,
# MAGIC        poicodentt,
# MAGIC        posid,
# MAGIC        datesale,
# MAGIC        taxablebase,
# MAGIC        totaltax,
# MAGIC        subtotal,
# MAGIC        discountamount,
# MAGIC        totalamount,
# MAGIC        ispaid,
# MAGIC        origintransactionid,
# MAGIC        typetransaction,
# MAGIC        country_code,
# MAGIC        date_comptable,
# MAGIC        date_creation,
# MAGIC        date_modification
# MAGIC      )
# MAGIC    VALUES
# MAGIC      (
# MAGIC        src.transactionid,
# MAGIC        src.cashierid,
# MAGIC        src.poicodentt,
# MAGIC        src.posid,
# MAGIC        src.datesale,
# MAGIC        src.taxablebase,
# MAGIC        src.totaltax,
# MAGIC        src.subtotal,
# MAGIC        src.discountamount,
# MAGIC        src.totalamount,
# MAGIC        src.ispaid,
# MAGIC        src.origintransactionid,
# MAGIC        src.typetransaction,
# MAGIC        src.country_code,
# MAGIC        src.date_comptable,
# MAGIC        now(),
# MAGIC        now()
# MAGIC      )
# MAGIC  ;

# COMMAND ----------

# DBTITLE 1,Load silver.transactionpayment
# MAGIC %sql
# MAGIC
# MAGIC DROP VIEW IF EXISTS temp_transactionpayment;
# MAGIC CREATE TEMPORARY VIEW temp_transactionpayment
# MAGIC AS
# MAGIC SELECT * from (
# MAGIC SELECT DISTINCT
# MAGIC paymentid,
# MAGIC transactionid,
# MAGIC meanspaymentid,
# MAGIC meanspaymentname,
# MAGIC --TO_TIMESTAMP(datepayment, "MM/dd/yyyy HH:mm:ss.SSS"),
# MAGIC try_to_timestamp(datepayment, 'MM/dd/yyyy HH:mm:ss.SSS')datepayment,
# MAGIC try_cast(amount as NUMERIC),
# MAGIC country_code,
# MAGIC date_comptable,
# MAGIC row_number() over (partition by paymentid,transactionid order by date_comptable desc) as rnk
# MAGIC from new_mobilities_and_marketing.ba_retaildatahub__p__bronze.transactionpayment src
# MAGIC )
# MAGIC where rnk=1;
# MAGIC 	  
# MAGIC MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__p__silver.transactionpayment as trg
# MAGIC USING temp_transactionpayment as src 
# MAGIC ON 
# MAGIC   trg.paymentid = src.paymentid 
# MAGIC   and trg.transactionid = src.transactionid
# MAGIC   --and trg.country_code = src.country_code
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     trg.meanspaymentname = src.meanspaymentname,
# MAGIC     trg.datepayment = src.datepayment,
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
# MAGIC       src.datepayment,
# MAGIC       try_cast(src.amount as NUMERIC),
# MAGIC       src.country_code,
# MAGIC       src.date_comptable,
# MAGIC       now(),
# MAGIC       now()
# MAGIC     )
# MAGIC ;

# COMMAND ----------

# DBTITLE 1,Load silver.transactions
# MAGIC %sql
# MAGIC
# MAGIC DROP VIEW IF EXISTS temp_transactions;
# MAGIC CREATE TEMPORARY VIEW temp_transactions
# MAGIC AS
# MAGIC SELECT * from (
# MAGIC SELECT DISTINCT
# MAGIC transactionid,
# MAGIC transactionlinenumber,
# MAGIC reference,
# MAGIC quantity,
# MAGIC saleprice,
# MAGIC taxablebase,
# MAGIC discount,
# MAGIC amountdiscount,
# MAGIC purchansingcostitem,
# MAGIC weightedaveragecost,
# MAGIC tax,
# MAGIC amounttaxes,
# MAGIC salesamount,
# MAGIC realsalesprice,
# MAGIC loyalty,
# MAGIC loyaltybenefitamount,
# MAGIC loyaltycustomerid,
# MAGIC manualdiscountapplied,
# MAGIC promotionapplied,
# MAGIC country_code,
# MAGIC date_comptable,
# MAGIC row_number() over (partition by transactionid,transactionlinenumber order by date_comptable desc) as rnk
# MAGIC from new_mobilities_and_marketing.ba_retaildatahub__p__bronze.transactions 
# MAGIC )
# MAGIC where rnk=1;
# MAGIC
# MAGIC MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__p__silver.transactions as trg
# MAGIC  USING temp_transactions as src 
# MAGIC  ON 
# MAGIC    trg.transactionid = src.transactionid
# MAGIC    AND trg.transactionlinenumber = src.transactionlinenumber
# MAGIC  WHEN MATCHED THEN
# MAGIC    UPDATE SET
# MAGIC      trg.reference = src.reference,
# MAGIC      trg.quantity = src.quantity,
# MAGIC      trg.saleprice = src.saleprice,
# MAGIC      trg.taxablebase = src.taxablebase,
# MAGIC      trg.discount = src.discount,
# MAGIC      trg.amountdiscount = src.amountdiscount,
# MAGIC      trg.purchansingcostitem = src.purchansingcostitem,
# MAGIC      trg.weightedaveragecost = src.weightedaveragecost,
# MAGIC      trg.tax = src.tax,
# MAGIC      trg.amounttaxes = src.amounttaxes,
# MAGIC      trg.salesamount = src.salesamount,
# MAGIC      trg.realsalesprice = src.realsalesprice,
# MAGIC      trg.loyalty = src.loyalty,
# MAGIC      trg.loyaltybenefitamount = TRY_CAST(src.loyaltybenefitamount AS DECIMAL(15,4)),
# MAGIC      trg.loyaltycustomerid = src.loyaltycustomerid,
# MAGIC      trg.manualdiscountapplied = src.manualdiscountapplied,
# MAGIC      trg.promotionapplied = src.promotionapplied,
# MAGIC      trg.country_code = src.country_code,
# MAGIC      trg.date_comptable = src.date_comptable,
# MAGIC      trg.date_modification = now()
# MAGIC  WHEN NOT MATCHED
# MAGIC    THEN INSERT
# MAGIC      (
# MAGIC        transactionid,
# MAGIC        transactionlinenumber,
# MAGIC        reference,
# MAGIC        quantity,
# MAGIC        saleprice,
# MAGIC        taxablebase,
# MAGIC        discount,
# MAGIC        amountdiscount,
# MAGIC        purchansingcostitem,
# MAGIC        weightedaveragecost,
# MAGIC        tax,
# MAGIC        amounttaxes,
# MAGIC        salesamount,
# MAGIC        realsalesprice,
# MAGIC        loyalty,
# MAGIC        loyaltybenefitamount,
# MAGIC        loyaltycustomerid,
# MAGIC        manualdiscountapplied,
# MAGIC        promotionapplied,
# MAGIC        country_code,
# MAGIC        date_comptable,
# MAGIC        date_creation,
# MAGIC        date_modification
# MAGIC      )
# MAGIC    VALUES
# MAGIC      (
# MAGIC        src.transactionid,
# MAGIC        src.transactionlinenumber,
# MAGIC        src.reference,
# MAGIC        src.quantity,
# MAGIC        src.saleprice,
# MAGIC        src.taxablebase,
# MAGIC        src.discount,
# MAGIC        src.amountdiscount,
# MAGIC        src.purchansingcostitem,
# MAGIC        src.weightedaveragecost,
# MAGIC        src.tax,
# MAGIC        src.amounttaxes,
# MAGIC        src.salesamount,
# MAGIC        src.realsalesprice,
# MAGIC        src.loyalty,
# MAGIC        src.loyaltybenefitamount,
# MAGIC        src.loyaltycustomerid,
# MAGIC        src.manualdiscountapplied,
# MAGIC        src.promotionapplied,
# MAGIC        src.country_code,
# MAGIC        src.date_comptable,
# MAGIC        now(),
# MAGIC        now()
# MAGIC      );
# MAGIC
# MAGIC
# MAGIC
