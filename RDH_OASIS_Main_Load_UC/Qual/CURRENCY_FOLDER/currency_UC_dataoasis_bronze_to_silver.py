# Databricks notebook source
# DBTITLE 1,Final-Bronze_silver_transactionHeader
# MAGIC %sql
# MAGIC DROP VIEW IF EXISTS temp_transactionheader;
# MAGIC CREATE TEMPORARY VIEW temp_transactionheader AS
# MAGIC SELECT *
# MAGIC FROM (
# MAGIC     SELECT DISTINCT
# MAGIC         th.transactionid,
# MAGIC         th.cashierid,
# MAGIC         th.poicodentt,
# MAGIC         th.posid,
# MAGIC         TO_TIMESTAMP(th.datesale, "MM/dd/yyyy HH:mm:ss.SSS") AS datesale,
# MAGIC         th.taxablebase,
# MAGIC         th.totaltax,
# MAGIC         th.subtotal,
# MAGIC         th.discountamount,
# MAGIC         th.totalamount,
# MAGIC         th.ispaid,
# MAGIC         th.origintransactionid,
# MAGIC         th.typetransaction,
# MAGIC         th.country_code,
# MAGIC         th.date_comptable,
# MAGIC         ROW_NUMBER() OVER (PARTITION BY th.transactionid ORDER BY th.date_comptable DESC) AS rnk
# MAGIC     FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.transactionheader th
# MAGIC )
# MAGIC WHERE rnk = 1;
# MAGIC
# MAGIC -- Step 2: Enrich with currency codes and rates
# MAGIC DROP VIEW IF EXISTS temp_transactionheader_currency;
# MAGIC CREATE TEMPORARY VIEW temp_transactionheader_currency AS
# MAGIC SELECT 
# MAGIC     a.transactionid,
# MAGIC     a.cashierid,
# MAGIC     a.poicodentt,
# MAGIC     a.posid,
# MAGIC     a.datesale,
# MAGIC     a.taxablebase,
# MAGIC     a.totaltax,
# MAGIC     a.subtotal,
# MAGIC     a.discountamount,
# MAGIC     a.totalamount,
# MAGIC     a.ispaid,
# MAGIC     a.origintransactionid,
# MAGIC     a.typetransaction,
# MAGIC     a.country_code,
# MAGIC     a.date_comptable,
# MAGIC     -- currency code from mapping
# MAGIC     cc.currency_code,
# MAGIC     -- derive month for rate join
# MAGIC     DATE_FORMAT(a.datesale, 'yyyy-MM') AS sale_month,
# MAGIC     -- attach currency rates
# MAGIC     eur.rate_eur,
# MAGIC     usd.rate_usd,
# MAGIC     -- conversions
# MAGIC     CASE WHEN eur.rate_eur = 0 THEN NULL ELSE ROUND(a.totalamount / eur.rate_eur, 4) END AS totalamount_eur,
# MAGIC     CASE WHEN usd.rate_usd = 0 THEN NULL ELSE ROUND(a.totalamount / usd.rate_usd, 4) END AS totalamount_usd,
# MAGIC     CASE WHEN eur.rate_eur = 0 THEN NULL ELSE ROUND(a.taxablebase / eur.rate_eur, 4) END AS taxablebase_eur,
# MAGIC     CASE WHEN usd.rate_usd = 0 THEN NULL ELSE ROUND(a.taxablebase / usd.rate_usd, 4) END AS taxablebase_usd,
# MAGIC     CASE WHEN eur.rate_eur = 0 THEN NULL ELSE ROUND(a.totaltax / eur.rate_eur, 4) END AS totaltax_eur,
# MAGIC     CASE WHEN usd.rate_usd = 0 THEN NULL ELSE ROUND(a.totaltax / usd.rate_usd, 4) END AS totaltax_usd,
# MAGIC     CASE WHEN eur.rate_eur = 0 THEN NULL ELSE ROUND(a.subtotal / eur.rate_eur, 4) END AS subtotal_eur,
# MAGIC     CASE WHEN usd.rate_usd = 0 THEN NULL ELSE ROUND(a.subtotal / usd.rate_usd, 4) END AS subtotal_usd,
# MAGIC     CASE WHEN eur.rate_eur = 0 THEN NULL ELSE ROUND(a.discountamount / eur.rate_eur, 4) END AS discountamount_eur,
# MAGIC     CASE WHEN usd.rate_usd = 0 THEN NULL ELSE ROUND(a.discountamount / usd.rate_usd, 4) END AS discountamount_usd
# MAGIC FROM temp_transactionheader a
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency cc
# MAGIC   ON cc.country_code = a.country_code
# MAGIC LEFT JOIN (
# MAGIC     SELECT code AS currency_code_eur, month AS month_eur, rate AS rate_eur
# MAGIC     FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.currency_table
# MAGIC     WHERE type = 'Rate_1EUR_MTH_AVG'
# MAGIC ) eur
# MAGIC   ON eur.currency_code_eur = cc.currency_code
# MAGIC  AND eur.month_eur = DATE_FORMAT(a.datesale, 'yyyy-MM')
# MAGIC LEFT JOIN (
# MAGIC     SELECT code AS currency_code_usd, month AS month_usd, rate AS rate_usd
# MAGIC     FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.currency_table
# MAGIC     WHERE type = 'Rate_1USD_MTH_AVG'
# MAGIC ) usd
# MAGIC   ON usd.currency_code_usd = cc.currency_code
# MAGIC  AND usd.month_usd = DATE_FORMAT(a.datesale, 'yyyy-MM');
# MAGIC
# MAGIC -- Step 3: Merge into Silver table
# MAGIC MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader_curr_release AS trg
# MAGIC USING temp_transactionheader_currency AS src
# MAGIC ON trg.transactionid = src.transactionid
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     trg.cashierid = src.cashierid,
# MAGIC     trg.poicodentt = src.poicodentt,
# MAGIC     trg.posid = src.posid,
# MAGIC     trg.datesale = src.datesale,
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
# MAGIC     trg.currency_code = src.currency_code,
# MAGIC     trg.totalamount_eur = src.totalamount_eur,
# MAGIC     trg.totalamount_usd = src.totalamount_usd,
# MAGIC     trg.taxablebase_eur = src.taxablebase_eur,
# MAGIC     trg.taxablebase_usd = src.taxablebase_usd,
# MAGIC     trg.totaltax_eur = src.totaltax_eur,
# MAGIC     trg.totaltax_usd = src.totaltax_usd,
# MAGIC     trg.subtotal_eur = src.subtotal_eur,
# MAGIC     trg.subtotal_usd = src.subtotal_usd,
# MAGIC     trg.discountamount_eur = src.discountamount_eur,
# MAGIC     trg.discountamount_usd = src.discountamount_usd,
# MAGIC     trg.date_modification = now()
# MAGIC WHEN NOT MATCHED THEN
# MAGIC   INSERT (
# MAGIC     transactionid,
# MAGIC     cashierid,
# MAGIC     poicodentt,
# MAGIC     posid,
# MAGIC     datesale,
# MAGIC     taxablebase,
# MAGIC     totaltax,
# MAGIC     subtotal,
# MAGIC     discountamount,
# MAGIC     totalamount,
# MAGIC     ispaid,
# MAGIC     origintransactionid,
# MAGIC     typetransaction,
# MAGIC     country_code,
# MAGIC     date_comptable,
# MAGIC     currency_code,
# MAGIC     totalamount_eur,
# MAGIC     totalamount_usd,
# MAGIC     taxablebase_eur,
# MAGIC     taxablebase_usd,
# MAGIC     totaltax_eur,
# MAGIC     totaltax_usd,
# MAGIC     subtotal_eur,
# MAGIC     subtotal_usd,
# MAGIC     discountamount_eur,
# MAGIC     discountamount_usd,
# MAGIC     date_creation,
# MAGIC     date_modification
# MAGIC   )
# MAGIC   VALUES (
# MAGIC     src.transactionid,
# MAGIC     src.cashierid,
# MAGIC     src.poicodentt,
# MAGIC     src.posid,
# MAGIC     src.datesale,
# MAGIC     src.taxablebase,
# MAGIC     src.totaltax,
# MAGIC     src.subtotal,
# MAGIC     src.discountamount,
# MAGIC     src.totalamount,
# MAGIC     src.ispaid,
# MAGIC     src.origintransactionid,
# MAGIC     src.typetransaction,
# MAGIC     src.country_code,
# MAGIC     src.date_comptable,
# MAGIC     src.currency_code,
# MAGIC     src.totalamount_eur,
# MAGIC     src.totalamount_usd,
# MAGIC     src.taxablebase_eur,
# MAGIC     src.taxablebase_usd,
# MAGIC     src.totaltax_eur,
# MAGIC     src.totaltax_usd,
# MAGIC     src.subtotal_eur,
# MAGIC     src.subtotal_usd,
# MAGIC     src.discountamount_eur,
# MAGIC     src.discountamount_usd,
# MAGIC     now(),
# MAGIC     now()
# MAGIC   );

# COMMAND ----------

# DBTITLE 1,Final-Bronze_silver_transactions
# MAGIC %sql
# MAGIC -- - 1️ Create a temporary view with distinct + latest Bronze rows
# MAGIC DROP VIEW IF EXISTS temp_transactions;
# MAGIC CREATE TEMPORARY VIEW temp_transactions AS
# MAGIC SELECT * FROM (
# MAGIC     SELECT DISTINCT
# MAGIC         t.transactionid,
# MAGIC         t.transactionlinenumber,
# MAGIC         t.reference,
# MAGIC         t.quantity,
# MAGIC         t.saleprice,
# MAGIC         t.taxablebase,
# MAGIC         t.discount,
# MAGIC         t.amountdiscount,
# MAGIC         t.purchansingcostitem,
# MAGIC         t.weightedaveragecost,
# MAGIC         t.tax,
# MAGIC         t.amounttaxes,
# MAGIC         t.salesamount,
# MAGIC         t.realsalesprice,
# MAGIC         t.loyalty,
# MAGIC         t.loyaltybenefitamount,
# MAGIC         t.loyaltycustomerid,
# MAGIC         t.manualdiscountapplied,
# MAGIC         t.promotionapplied,
# MAGIC         t.country_code,
# MAGIC         t.date_comptable,
# MAGIC         ROW_NUMBER() OVER (PARTITION BY t.transactionid, t.transactionlinenumber ORDER BY t.date_comptable DESC) AS rnk
# MAGIC     FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.transactions t
# MAGIC )
# MAGIC WHERE rnk = 1;
# MAGIC
# MAGIC -- # -- 2️ Merge into Silver table with currency conversion
# MAGIC MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions_curr_release AS trg
# MAGIC USING (
# MAGIC     SELECT 
# MAGIC         a.*,
# MAGIC         cc.currency_code,
# MAGIC         eur.rate_eur,
# MAGIC         usd.rate_usd,
# MAGIC         -- Calculate sale_month for join with currency table
# MAGIC         DATE_FORMAT(th.datesale, 'yyyy-MM') AS sale_month,
# MAGIC         -- EUR conversion
# MAGIC         CASE WHEN eur.rate_eur IS NULL OR eur.rate_eur = 0 THEN NULL ELSE a.saleprice/eur.rate_eur END AS saleprice_eur,
# MAGIC         CASE WHEN eur.rate_eur IS NULL OR eur.rate_eur = 0 THEN NULL ELSE a.taxablebase/eur.rate_eur END AS taxablebase_eur,
# MAGIC         CASE WHEN eur.rate_eur IS NULL OR eur.rate_eur = 0 THEN NULL ELSE a.discount/eur.rate_eur END AS discount_eur,
# MAGIC         CASE WHEN eur.rate_eur IS NULL OR eur.rate_eur = 0 THEN NULL ELSE a.amountdiscount/eur.rate_eur END AS amountdiscount_eur,
# MAGIC         CASE WHEN eur.rate_eur IS NULL OR eur.rate_eur = 0 THEN NULL ELSE a.purchansingcostitem/eur.rate_eur END AS purchansingcostitem_eur,
# MAGIC         CASE WHEN eur.rate_eur IS NULL OR eur.rate_eur = 0 THEN NULL ELSE a.weightedaveragecost/eur.rate_eur END AS weightedaveragecost_eur,
# MAGIC         CASE WHEN eur.rate_eur IS NULL OR eur.rate_eur = 0 THEN NULL ELSE a.tax/eur.rate_eur END AS tax_eur,
# MAGIC         CASE WHEN eur.rate_eur IS NULL OR eur.rate_eur = 0 THEN NULL ELSE a.amounttaxes/eur.rate_eur END AS amounttaxes_eur,
# MAGIC         CASE WHEN eur.rate_eur IS NULL OR eur.rate_eur = 0 THEN NULL ELSE a.salesamount/eur.rate_eur END AS salesamount_eur,
# MAGIC         CASE WHEN eur.rate_eur IS NULL OR eur.rate_eur = 0 THEN NULL ELSE a.realsalesprice/eur.rate_eur END AS realsalesprice_eur,
# MAGIC         -- USD conversion
# MAGIC         CASE WHEN usd.rate_usd IS NULL OR usd.rate_usd = 0 THEN NULL ELSE a.saleprice/usd.rate_usd END AS saleprice_usd,
# MAGIC         CASE WHEN usd.rate_usd IS NULL OR usd.rate_usd = 0 THEN NULL ELSE a.taxablebase/usd.rate_usd END AS taxablebase_usd,
# MAGIC         CASE WHEN usd.rate_usd IS NULL OR usd.rate_usd = 0 THEN NULL ELSE a.discount/usd.rate_usd END AS discount_usd,
# MAGIC         CASE WHEN usd.rate_usd IS NULL OR usd.rate_usd = 0 THEN NULL ELSE a.amountdiscount/usd.rate_usd END AS amountdiscount_usd,
# MAGIC         CASE WHEN usd.rate_usd IS NULL OR usd.rate_usd = 0 THEN NULL ELSE a.purchansingcostitem/usd.rate_usd END AS purchansingcostitem_usd,
# MAGIC         CASE WHEN usd.rate_usd IS NULL OR usd.rate_usd = 0 THEN NULL ELSE a.weightedaveragecost/usd.rate_usd END AS weightedaveragecost_usd,
# MAGIC         CASE WHEN usd.rate_usd IS NULL OR usd.rate_usd = 0 THEN NULL ELSE a.tax/usd.rate_usd END AS tax_usd,
# MAGIC         CASE WHEN usd.rate_usd IS NULL OR usd.rate_usd = 0 THEN NULL ELSE a.amounttaxes/usd.rate_usd END AS amounttaxes_usd,
# MAGIC         CASE WHEN usd.rate_usd IS NULL OR usd.rate_usd = 0 THEN NULL ELSE a.salesamount/usd.rate_usd END AS salesamount_usd,
# MAGIC         CASE WHEN usd.rate_usd IS NULL OR usd.rate_usd = 0 THEN NULL ELSE a.realsalesprice/usd.rate_usd END AS realsalesprice_usd
# MAGIC     FROM temp_transactions a
# MAGIC     LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader th
# MAGIC         ON th.transactionid = a.transactionid
# MAGIC     LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency cc
# MAGIC         ON cc.country_code = a.country_code
# MAGIC     LEFT JOIN (
# MAGIC         SELECT code AS currency_code_eur, month AS month_eur, rate AS rate_eur
# MAGIC         FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.currency_table
# MAGIC         WHERE type = 'Rate_1EUR_MTH_AVG'
# MAGIC     ) eur
# MAGIC         ON eur.currency_code_eur = cc.currency_code
# MAGIC        AND eur.month_eur = DATE_FORMAT(th.datesale, 'yyyy-MM')
# MAGIC     LEFT JOIN (
# MAGIC         SELECT code AS currency_code_usd, month AS month_usd, rate AS rate_usd
# MAGIC         FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.currency_table
# MAGIC         WHERE type = 'Rate_1USD_MTH_AVG'
# MAGIC     ) usd
# MAGIC         ON usd.currency_code_usd = cc.currency_code
# MAGIC        AND usd.month_usd = DATE_FORMAT(th.datesale, 'yyyy-MM')
# MAGIC ) src
# MAGIC ON trg.transactionid = src.transactionid
# MAGIC AND trg.transactionlinenumber = src.transactionlinenumber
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
# MAGIC     trg.saleprice_eur = src.saleprice_eur,
# MAGIC     trg.taxablebase_eur = src.taxablebase_eur,
# MAGIC     trg.discount_eur = src.discount_eur,
# MAGIC     trg.amountdiscount_eur = src.amountdiscount_eur,
# MAGIC     trg.purchansingcostitem_eur = src.purchansingcostitem_eur,
# MAGIC     trg.weightedaveragecost_eur = src.weightedaveragecost_eur,
# MAGIC     trg.tax_eur = src.tax_eur,
# MAGIC     trg.amounttaxes_eur = src.amounttaxes_eur,
# MAGIC     trg.salesamount_eur = src.salesamount_eur,
# MAGIC     trg.realsalesprice_eur = src.realsalesprice_eur,
# MAGIC     trg.saleprice_usd = src.saleprice_usd,
# MAGIC     trg.taxablebase_usd = src.taxablebase_usd,
# MAGIC     trg.discount_usd = src.discount_usd,
# MAGIC     trg.amountdiscount_usd = src.amountdiscount_usd,
# MAGIC     trg.purchansingcostitem_usd = src.purchansingcostitem_usd,
# MAGIC     trg.weightedaveragecost_usd = src.weightedaveragecost_usd,
# MAGIC     trg.tax_usd = src.tax_usd,
# MAGIC     trg.amounttaxes_usd = src.amounttaxes_usd,
# MAGIC     trg.salesamount_usd = src.salesamount_usd,
# MAGIC     trg.realsalesprice_usd = src.realsalesprice_usd,
# MAGIC     trg.currency_code = src.currency_code,
# MAGIC     trg.date_modification = NOW()
# MAGIC WHEN NOT MATCHED THEN
# MAGIC   INSERT (
# MAGIC     transactionid, transactionlinenumber, reference, quantity, saleprice, taxablebase, discount,
# MAGIC     amountdiscount, purchansingcostitem, weightedaveragecost, tax, amounttaxes, salesamount,
# MAGIC     realsalesprice, loyalty, loyaltybenefitamount, loyaltycustomerid, manualdiscountapplied,
# MAGIC     promotionapplied, country_code, date_comptable, saleprice_eur, taxablebase_eur, discount_eur,
# MAGIC     amountdiscount_eur, purchansingcostitem_eur, weightedaveragecost_eur, tax_eur, amounttaxes_eur,
# MAGIC     salesamount_eur, realsalesprice_eur, saleprice_usd, taxablebase_usd, discount_usd, amountdiscount_usd,
# MAGIC     purchansingcostitem_usd, weightedaveragecost_usd, tax_usd, amounttaxes_usd, salesamount_usd,
# MAGIC     realsalesprice_usd, currency_code, date_creation, date_modification
# MAGIC   )
# MAGIC   VALUES (
# MAGIC     src.transactionid, src.transactionlinenumber, src.reference, src.quantity, src.saleprice,
# MAGIC     src.taxablebase, src.discount, src.amountdiscount, src.purchansingcostitem, src.weightedaveragecost,
# MAGIC     src.tax, src.amounttaxes, src.salesamount, src.realsalesprice, src.loyalty, src.loyaltybenefitamount,
# MAGIC     src.loyaltycustomerid, src.manualdiscountapplied, src.promotionapplied, src.country_code,
# MAGIC     src.date_comptable, src.saleprice_eur, src.taxablebase_eur, src.discount_eur, src.amountdiscount_eur,
# MAGIC     src.purchansingcostitem_eur, src.weightedaveragecost_eur, src.tax_eur, src.amounttaxes_eur,
# MAGIC     src.salesamount_eur, src.realsalesprice_eur, src.saleprice_usd, src.taxablebase_usd, src.discount_usd,
# MAGIC     src.amountdiscount_usd, src.purchansingcostitem_usd, src.weightedaveragecost_usd, src.tax_usd,
# MAGIC     src.amounttaxes_usd, src.salesamount_usd, src.realsalesprice_usd, src.currency_code, NOW(), NOW()
# MAGIC   );

# COMMAND ----------

# DBTITLE 1,Final-Bronze_silver_promotionsale
# MAGIC %sql
# MAGIC -- 1. Prepare deduplicated promotionsale from bronze
# MAGIC DROP VIEW IF EXISTS temp_promotionsale;
# MAGIC CREATE TEMPORARY VIEW temp_promotionsale AS
# MAGIC SELECT *
# MAGIC FROM (
# MAGIC     SELECT DISTINCT
# MAGIC         ps.promotionsaleid,
# MAGIC         ps.transactionid,
# MAGIC         ps.transactionlinenumber,
# MAGIC         ps.reference,
# MAGIC         ps.promotionname,
# MAGIC         ps.totaldiscountedamount,
# MAGIC         ps.unitarypricetax,
# MAGIC         ps.numberproductsimpactes,
# MAGIC         ps.country_code,
# MAGIC         ps.date_comptable,
# MAGIC         row_number() OVER (
# MAGIC             PARTITION BY ps.promotionsaleid, ps.transactionid, ps.transactionlinenumber
# MAGIC             ORDER BY ps.date_comptable DESC
# MAGIC         ) AS rnk
# MAGIC     FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.promotionsale ps
# MAGIC )
# MAGIC WHERE rnk = 1;
# MAGIC
# MAGIC -- 2. Enhance temp_promotionsale with currency conversion
# MAGIC CREATE OR REPLACE TEMP VIEW temp_promotionsale_final AS
# MAGIC SELECT
# MAGIC     t.promotionsaleid,
# MAGIC     t.transactionid,
# MAGIC     t.transactionlinenumber,
# MAGIC     t.reference,
# MAGIC     t.promotionname,
# MAGIC     t.totaldiscountedamount,
# MAGIC     t.unitarypricetax,
# MAGIC     t.numberproductsimpactes,
# MAGIC     t.country_code,
# MAGIC     t.date_comptable,
# MAGIC     cc.currency_code,
# MAGIC     -- sale month for joining with currency table
# MAGIC     date_format(to_date(th.datesale), 'yyyy-MM') AS sale_month,
# MAGIC     -- currency conversion
# MAGIC     CASE WHEN ce.rate_eur IS NULL OR ce.rate_eur = 0 THEN NULL
# MAGIC          ELSE round(t.totaldiscountedamount / ce.rate_eur, 4) END AS totaldiscountedamount_eur,
# MAGIC     CASE WHEN cu.rate_usd IS NULL OR cu.rate_usd = 0 THEN NULL
# MAGIC          ELSE round(t.totaldiscountedamount / cu.rate_usd, 4) END AS totaldiscountedamount_usd,
# MAGIC     CASE WHEN ce.rate_eur IS NULL OR ce.rate_eur = 0 THEN NULL
# MAGIC          ELSE round(t.unitarypricetax / ce.rate_eur, 4) END AS unitarypricetax_eur,
# MAGIC     CASE WHEN cu.rate_usd IS NULL OR cu.rate_usd = 0 THEN NULL
# MAGIC          ELSE round(t.unitarypricetax / cu.rate_usd, 4) END AS unitarypricetax_usd,
# MAGIC     current_timestamp() AS date_creation,
# MAGIC     current_timestamp() AS date_modification
# MAGIC FROM temp_promotionsale t
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader_curr_release th
# MAGIC     ON t.transactionid = th.transactionid
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency cc
# MAGIC     ON t.country_code = cc.country_code
# MAGIC LEFT JOIN (
# MAGIC     SELECT code AS currency_code_eur, month AS month_eur, rate AS rate_eur
# MAGIC     FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.currency_table
# MAGIC     WHERE type = 'Rate_1EUR_MTH_AVG'
# MAGIC ) ce
# MAGIC     ON cc.currency_code = ce.currency_code_eur
# MAGIC    AND date_format(to_date(th.datesale), 'yyyy-MM') = ce.month_eur
# MAGIC LEFT JOIN (
# MAGIC     SELECT code AS currency_code_usd, month AS month_usd, rate AS rate_usd
# MAGIC     FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.currency_table
# MAGIC     WHERE type = 'Rate_1USD_MTH_AVG'
# MAGIC ) cu
# MAGIC     ON cc.currency_code = cu.currency_code_usd
# MAGIC    AND date_format(to_date(th.datesale), 'yyyy-MM') = cu.month_usd;
# MAGIC    
# MAGIC
# MAGIC -- 3. Merge into silver table with both raw and currency values
# MAGIC MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.promotionsale_curr_release AS trg
# MAGIC USING temp_promotionsale_final AS src
# MAGIC ON trg.promotionsaleid = src.promotionsaleid
# MAGIC    AND trg.transactionid = src.transactionid
# MAGIC    AND trg.transactionlinenumber = src.transactionlinenumber
# MAGIC
# MAGIC WHEN MATCHED THEN UPDATE SET
# MAGIC     trg.promotionname = src.promotionname,
# MAGIC     trg.reference = src.reference,
# MAGIC     trg.totaldiscountedamount = src.totaldiscountedamount,
# MAGIC     trg.unitarypricetax = src.unitarypricetax,
# MAGIC     trg.numberproductsimpactes = src.numberproductsimpactes,
# MAGIC     trg.country_code = src.country_code,
# MAGIC     trg.date_comptable = src.date_comptable,
# MAGIC     trg.currency_code = src.currency_code,
# MAGIC     trg.totaldiscountedamount_eur = src.totaldiscountedamount_eur,
# MAGIC     trg.totaldiscountedamount_usd = src.totaldiscountedamount_usd,
# MAGIC     trg.unitarypricetax_eur = src.unitarypricetax_eur,
# MAGIC     trg.unitarypricetax_usd = src.unitarypricetax_usd,
# MAGIC     trg.date_modification = src.date_modification
# MAGIC
# MAGIC WHEN NOT MATCHED THEN INSERT (
# MAGIC     promotionsaleid,
# MAGIC     transactionid,
# MAGIC     transactionlinenumber,
# MAGIC     reference,
# MAGIC     promotionname,
# MAGIC     totaldiscountedamount,
# MAGIC     unitarypricetax,
# MAGIC     numberproductsimpactes,
# MAGIC     country_code,
# MAGIC     date_comptable,
# MAGIC     currency_code,
# MAGIC     totaldiscountedamount_eur,
# MAGIC     totaldiscountedamount_usd,
# MAGIC     unitarypricetax_eur,
# MAGIC     unitarypricetax_usd,
# MAGIC     date_creation,
# MAGIC     date_modification
# MAGIC )
# MAGIC VALUES (
# MAGIC     src.promotionsaleid,
# MAGIC     src.transactionid,
# MAGIC     src.transactionlinenumber,
# MAGIC     src.reference,
# MAGIC     src.promotionname,
# MAGIC     src.totaldiscountedamount,
# MAGIC     src.unitarypricetax,
# MAGIC     src.numberproductsimpactes,
# MAGIC     src.country_code,
# MAGIC     src.date_comptable,
# MAGIC     src.currency_code,
# MAGIC     src.totaldiscountedamount_eur,
# MAGIC     src.totaldiscountedamount_usd,
# MAGIC     src.unitarypricetax_eur,
# MAGIC     src.unitarypricetax_usd,
# MAGIC     src.date_creation,
# MAGIC     src.date_modification
# MAGIC );