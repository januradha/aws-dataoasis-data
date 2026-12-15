# Databricks notebook source
# MAGIC %md
# MAGIC Merge into silver tables from bronze

# COMMAND ----------

# MAGIC %run ./widget_utils.py

# COMMAND ----------

bronze_schema = catalog_name + "." + rdh_bronze_schema_name
bronze_schema

silver_schema = catalog_name + "." + rdh_silver_schema_name
silver_schema

# COMMAND ----------

# DBTITLE 1,Use silver schema from hive_metastore
spark.sql(f"""
use {silver_schema};
""")


# COMMAND ----------

# DBTITLE 1,Load silver.article table
spark.sql(f"""
DROP VIEW IF EXISTS temp_article;
""")

spark.sql(f"""
CREATE TEMPORARY VIEW temp_article AS
SELECT *
FROM (
    SELECT DISTINCT
        reference,
        barcode,
        CASE
            WHEN LENGTH(subfamilycode) > 5 THEN RIGHT(subfamilycode, 5)
            ELSE subfamilycode
        END AS subfamilycode,
        subfamily,
        articlelabel,
        consignment,
        poicodesap,
        TRY_CAST(islocal AS BOOLEAN) AS islocal,
        country_code,
        date_comptable,
        ROW_NUMBER() OVER (
            PARTITION BY reference
            ORDER BY date_comptable DESC
        ) AS rnk
    FROM {bronze_schema}.article
)
WHERE rnk = 1;
""")

spark.sql(f"""
MERGE INTO {silver_schema}.article AS trg
USING temp_article AS src
ON trg.reference = src.reference
AND trg.country_code = src.country_code

WHEN MATCHED THEN
UPDATE SET
    trg.barcode = src.barcode,
    trg.subfamilycode = src.subfamilycode,
    trg.subfamily = src.subfamily,
    trg.articlelabel = src.articlelabel,
    trg.consignment = src.consignment,
    trg.islocal = TRY_CAST(src.islocal AS BOOLEAN),
    trg.poicodesap = src.poicodesap,
    trg.date_comptable = src.date_comptable,
    trg.date_modification = now()

WHEN NOT MATCHED THEN
INSERT (
    reference,
    barcode,
    subfamilycode,
    subfamily,
    articlelabel,
    consignment,
    poicodesap,
    islocal,
    country_code,
    date_comptable,
    date_creation,
    date_modification
)
VALUES (
    src.reference,
    src.barcode,
    src.subfamilycode,
    src.subfamily,
    src.articlelabel,
    src.consignment,
    src.poicodesap,
    TRY_CAST(src.islocal AS BOOLEAN),
    src.country_code,
    src.date_comptable,
    now(),
    now()
)
""")

# COMMAND ----------

# DBTITLE 1,Load silver.cashier
spark.sql(f"""
DROP VIEW IF EXISTS temp_cashier;
""")

spark.sql(f"""
CREATE TEMPORARY VIEW temp_cashier AS
SELECT *
FROM (
    SELECT
        cashierid,
        cashiername,
        poicodesap,
        country_code,
        date_comptable,
        ROW_NUMBER() OVER (
            PARTITION BY cashierid
            ORDER BY date_comptable DESC
        ) AS rnk
    FROM {bronze_schema}.cashier
)
WHERE rnk = 1;
""")

spark.sql(f"""
MERGE INTO {silver_schema}.cashier AS trg
USING temp_cashier AS src
ON trg.cashierid = src.cashierid
AND trg.poicodesap = src.poicodesap

WHEN MATCHED THEN
UPDATE SET
    trg.cashiername = src.cashiername,
    trg.country_code = src.country_code,
    trg.date_comptable = src.date_comptable,
    trg.date_modification = NOW()

WHEN NOT MATCHED THEN
INSERT (
    cashierid,
    cashiername,
    poicodesap,
    country_code,
    date_comptable,
    date_creation,
    date_modification
)
VALUES (
    src.cashierid,
    src.cashiername,
    src.poicodesap,
    src.country_code,
    src.date_comptable,
    NOW(),
    NOW()
)
""")


# COMMAND ----------

# DBTITLE 1,Load silver.poireferential
spark.sql(f"""
DROP VIEW IF EXISTS temp_poireferential;
""")

spark.sql(f"""
CREATE TEMPORARY VIEW temp_poireferential AS
SELECT *
FROM (
    SELECT DISTINCT
        poicodentt,
        poicodesap,
        dealer,
        country_code,
        date_comptable,
        ROW_NUMBER() OVER (
            PARTITION BY poicodentt
            ORDER BY date_comptable DESC
        ) AS rnk
    FROM {bronze_schema}.poireferentiel
)
WHERE rnk = 1;
""")

spark.sql(f"""
MERGE INTO {silver_schema}.poireferentiel AS trg
USING temp_poireferential AS src
ON trg.poicodentt = src.poicodentt

WHEN MATCHED THEN
UPDATE SET
    trg.poicodesap = src.poicodesap,
    trg.dealer = src.dealer,
    trg.country_code = src.country_code,
    trg.date_comptable = src.date_comptable,
    trg.date_modification = NOW()

WHEN NOT MATCHED THEN
INSERT (
    poicodentt,
    poicodesap,
    dealer,
    country_code,
    date_comptable,
    date_creation,
    date_modification
)
VALUES (
    src.poicodentt,
    src.poicodesap,
    src.dealer,
    src.country_code,
    src.date_comptable,
    NOW(),
    NOW()
)
""")

# COMMAND ----------

# DBTITLE 1,Load silver.promotionsale
spark.sql(f"""
DROP VIEW IF EXISTS temp_promotionsale;
""")

spark.sql(f"""
CREATE TEMPORARY VIEW temp_promotionsale AS
SELECT *
FROM (
    SELECT DISTINCT
        promotionsaleid,
        transactionid,
        transactionlinenumber,
        reference,
        promotionname,
        totaldiscountedamount,
        unitarypricetax,
        numberproductsimpactes,
        country_code,
        date_comptable,
        ROW_NUMBER() OVER (
            PARTITION BY promotionsaleid, transactionid, transactionlinenumber
            ORDER BY date_comptable DESC
        ) AS rnk
    FROM {bronze_schema}.promotionsale
)
WHERE rnk = 1;
""")

spark.sql(f"""
MERGE INTO {silver_schema}.promotionsale AS trg
USING temp_promotionsale AS src
ON trg.promotionsaleid = src.promotionsaleid
AND trg.transactionid = src.transactionid
AND trg.transactionlinenumber = src.transactionlinenumber

WHEN MATCHED THEN
UPDATE SET
    trg.promotionname = src.promotionname,
    trg.reference = src.reference,
    trg.totaldiscountedamount = src.totaldiscountedamount,
    trg.unitarypricetax = src.unitarypricetax,
    trg.numberproductsimpactes = src.numberproductsimpactes,
    trg.country_code = src.country_code,
    trg.date_comptable = src.date_comptable,
    trg.date_modification = NOW()

WHEN NOT MATCHED THEN
INSERT (
    promotionsaleid,
    transactionid,
    transactionlinenumber,
    reference,
    promotionname,
    totaldiscountedamount,
    unitarypricetax,
    numberproductsimpactes,
    country_code,
    date_comptable,
    date_creation,
    date_modification
)
VALUES (
    src.promotionsaleid,
    src.transactionid,
    src.transactionlinenumber,
    src.reference,
    src.promotionname,
    src.totaldiscountedamount,
    src.unitarypricetax,
    src.numberproductsimpactes,
    src.country_code,
    src.date_comptable,
    NOW(),
    NOW()
)
""")

# COMMAND ----------

# DBTITLE 1,Load silver.transactionheader
spark.sql(f"""
DROP VIEW IF EXISTS temp_transactionheader;
""")

spark.sql(f"""
CREATE TEMPORARY VIEW temp_transactionheader AS
SELECT *
FROM (
    SELECT DISTINCT
        transactionid,
        cashierid,
        poicodentt,
        posid,
        TO_TIMESTAMP(datesale, 'MM/dd/yyyy HH:mm:ss.SSS') AS datesale,
        taxablebase,
        totaltax,
        subtotal,
        discountamount,
        totalamount,
        ispaid,
        origintransactionid,
        typetransaction,
        country_code,
        date_comptable,
        ROW_NUMBER() OVER (
            PARTITION BY transactionid
            ORDER BY date_comptable DESC
        ) AS rnk
    FROM {bronze_schema}.transactionheader
)
WHERE rnk = 1;
""")

spark.sql(f"""
MERGE INTO {silver_schema}.transactionheader AS trg
USING temp_transactionheader AS src
ON trg.transactionid = src.transactionid

WHEN MATCHED THEN
UPDATE SET
    trg.cashierid = src.cashierid,
    trg.poicodentt = src.poicodentt,
    trg.posid = src.posid,
    trg.datesale = src.datesale,
    trg.taxablebase = src.taxablebase,
    trg.totaltax = src.totaltax,
    trg.subtotal = src.subtotal,
    trg.discountamount = src.discountamount,
    trg.totalamount = src.totalamount,
    trg.ispaid = src.ispaid,
    trg.origintransactionid = src.origintransactionid,
    trg.typetransaction = src.typetransaction,
    trg.country_code = src.country_code,
    trg.date_comptable = src.date_comptable,
    trg.date_modification = NOW()

WHEN NOT MATCHED THEN
INSERT (
    transactionid,
    cashierid,
    poicodentt,
    posid,
    datesale,
    taxablebase,
    totaltax,
    subtotal,
    discountamount,
    totalamount,
    ispaid,
    origintransactionid,
    typetransaction,
    country_code,
    date_comptable,
    date_creation,
    date_modification
)
VALUES (
    src.transactionid,
    src.cashierid,
    src.poicodentt,
    src.posid,
    src.datesale,
    src.taxablebase,
    src.totaltax,
    src.subtotal,
    src.discountamount,
    src.totalamount,
    src.ispaid,
    src.origintransactionid,
    src.typetransaction,
    src.country_code,
    src.date_comptable,
    NOW(),
    NOW()
)
""")

# COMMAND ----------

# DBTITLE 1,Load silver.transactionpayment
spark.sql(f"""
DROP VIEW IF EXISTS temp_transactionpayment;
""")

spark.sql(f"""
CREATE TEMPORARY VIEW temp_transactionpayment AS
SELECT *
FROM (
    SELECT DISTINCT
        paymentid,
        transactionid,
        meanspaymentid,
        meanspaymentname,
        TRY_TO_TIMESTAMP(datepayment, 'MM/dd/yyyy HH:mm:ss.SSS') AS datepayment,
        TRY_CAST(amount AS NUMERIC) AS amount,
        country_code,
        date_comptable,
        ROW_NUMBER() OVER (
            PARTITION BY paymentid, transactionid
            ORDER BY date_comptable DESC
        ) AS rnk
    FROM {bronze_schema}.transactionpayment
)
WHERE rnk = 1;
""")

spark.sql(f"""
MERGE INTO {silver_schema}.transactionpayment AS trg
USING temp_transactionpayment AS src
ON trg.paymentid = src.paymentid
AND trg.transactionid = src.transactionid

WHEN MATCHED THEN
UPDATE SET
    trg.meanspaymentname = src.meanspaymentname,
    trg.datepayment = src.datepayment,
    trg.amount = src.amount,
    trg.country_code = src.country_code,
    trg.date_comptable = src.date_comptable,
    trg.date_modification = NOW()

WHEN NOT MATCHED THEN
INSERT (
    paymentid,
    transactionid,
    meanspaymentid,
    meanspaymentname,
    datepayment,
    amount,
    country_code,
    date_comptable,
    date_creation,
    date_modification
)
VALUES (
    src.paymentid,
    src.transactionid,
    src.meanspaymentid,
    src.meanspaymentname,
    src.datepayment,
    TRY_CAST(src.amount AS NUMERIC),
    src.country_code,
    src.date_comptable,
    NOW(),
    NOW()
)
""")

# COMMAND ----------

# DBTITLE 1,Load silver.transactions
spark.sql(f"""
DROP VIEW IF EXISTS temp_transactions;
""")

spark.sql(f"""
CREATE TEMPORARY VIEW temp_transactions AS
SELECT *
FROM (
    SELECT DISTINCT
        transactionid,
        transactionlinenumber,
        reference,
        quantity,
        saleprice,
        taxablebase,
        discount,
        amountdiscount,
        purchansingcostitem,
        TRY_CAST(weightedaveragecost AS DECIMAL(15,4)) AS weightedaveragecost,
        tax,
        amounttaxes,
        salesamount,
        realsalesprice,
        loyalty,
        TRY_CAST(loyaltybenefitamount AS DECIMAL(15,4)) AS loyaltybenefitamount,
        loyaltycustomerid,
        manualdiscountapplied,
        promotionapplied,
        country_code,
        date_comptable,
        ROW_NUMBER() OVER (
            PARTITION BY transactionid, transactionlinenumber
            ORDER BY date_comptable DESC
        ) AS rnk
    FROM {bronze_schema}.transactions
)
WHERE rnk = 1;
""")

spark.sql(f"""
MERGE INTO {silver_schema}.transactions AS trg
USING temp_transactions AS src
ON trg.transactionid = src.transactionid
AND trg.transactionlinenumber = src.transactionlinenumber

WHEN MATCHED THEN
UPDATE SET
    trg.reference = src.reference,
    trg.quantity = src.quantity,
    trg.saleprice = src.saleprice,
    trg.taxablebase = src.taxablebase,
    trg.discount = src.discount,
    trg.amountdiscount = src.amountdiscount,
    trg.purchansingcostitem = src.purchansingcostitem,
    trg.weightedaveragecost = src.weightedaveragecost,
    trg.tax = src.tax,
    trg.amounttaxes = src.amounttaxes,
    trg.salesamount = src.salesamount,
    trg.realsalesprice = src.realsalesprice,
    trg.loyalty = src.loyalty,
    trg.loyaltybenefitamount = src.loyaltybenefitamount,
    trg.loyaltycustomerid = src.loyaltycustomerid,
    trg.manualdiscountapplied = src.manualdiscountapplied,
    trg.promotionapplied = src.promotionapplied,
    trg.country_code = src.country_code,
    trg.date_comptable = src.date_comptable,
    trg.date_modification = NOW()

WHEN NOT MATCHED THEN
INSERT (
    transactionid,
    transactionlinenumber,
    reference,
    quantity,
    saleprice,
    taxablebase,
    discount,
    amountdiscount,
    purchansingcostitem,
    weightedaveragecost,
    tax,
    amounttaxes,
    salesamount,
    realsalesprice,
    loyalty,
    loyaltybenefitamount,
    loyaltycustomerid,
    manualdiscountapplied,
    promotionapplied,
    country_code,
    date_comptable,
    date_creation,
    date_modification
)
VALUES (
    src.transactionid,
    src.transactionlinenumber,
    src.reference,
    src.quantity,
    src.saleprice,
    src.taxablebase,
    src.discount,
    src.amountdiscount,
    src.purchansingcostitem,
    src.weightedaveragecost,
    src.tax,
    src.amounttaxes,
    src.salesamount,
    src.realsalesprice,
    src.loyalty,
    src.loyaltybenefitamount,
    src.loyaltycustomerid,
    src.manualdiscountapplied,
    src.promotionapplied,
    src.country_code,
    src.date_comptable,
    NOW(),
    NOW()
)
""")