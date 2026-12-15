# Databricks notebook source
# DBTITLE 1,transactions - Currency Conversion
# MAGIC %sql
# MAGIC
# MAGIC WITH fx_monthly_raw AS (
# MAGIC   -- Convert wide-format silver table to long format (one row per currency x year x month x rate_type)
# MAGIC   SELECT
# MAGIC     r.currency_code,
# MAGIC     r.year,
# MAGIC     r.rate_type,
# MAGIC     m.month_num                 AS month,
# MAGIC     CASE m.month_num
# MAGIC       WHEN 1  THEN r.january    WHEN 2  THEN r.february
# MAGIC       WHEN 3  THEN r.march      WHEN 4  THEN r.april
# MAGIC       WHEN 5  THEN r.may        WHEN 6  THEN r.june
# MAGIC       WHEN 7  THEN r.july       WHEN 8  THEN r.august
# MAGIC       WHEN 9  THEN r.september  WHEN 10 THEN r.october
# MAGIC       WHEN 11 THEN r.november   WHEN 12 THEN r.december
# MAGIC     END                         AS ytd_monthly_rate
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.rdh_currency_exchange_rates r
# MAGIC   CROSS JOIN (SELECT EXPLODE(SEQUENCE(1, 12)) AS month_num) m
# MAGIC   WHERE r.rate_type IN ('Moyennes Euro', 'Moyennes USD')
# MAGIC ),
# MAGIC
# MAGIC fx_monthly AS (
# MAGIC   -- Fallback: if current month rate is NULL, use previous month's rate (handles Dec→Jan year rollover)
# MAGIC   SELECT
# MAGIC     currency_code,
# MAGIC     year,
# MAGIC     rate_type,
# MAGIC     month,
# MAGIC     COALESCE(
# MAGIC       ytd_monthly_rate,
# MAGIC       LAG(ytd_monthly_rate, 1) OVER (PARTITION BY currency_code, rate_type ORDER BY year, month)
# MAGIC     ) AS ytd_monthly_rate
# MAGIC   FROM fx_monthly_raw
# MAGIC ),
# MAGIC
# MAGIC transactions_parsed AS (
# MAGIC   -- Parse date_comptable STRING to DATE safely using RLIKE format detection
# MAGIC   SELECT *,
# MAGIC     CASE
# MAGIC       WHEN date_comptable RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}' THEN TO_DATE(date_comptable, 'yyyy-MM-dd')
# MAGIC       WHEN date_comptable RLIKE '^[0-9]{8}'                    THEN TO_DATE(date_comptable, 'yyyyMMdd')
# MAGIC       WHEN date_comptable RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}' THEN TO_DATE(date_comptable, 'dd/MM/yyyy')
# MAGIC       ELSE NULL
# MAGIC     END AS sale_date_parsed
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions
# MAGIC ),
# MAGIC
# MAGIC converted AS (
# MAGIC   SELECT
# MAGIC     -- ── Identity & reference columns ────────────────────────────────────
# MAGIC     t.transactionid,
# MAGIC     t.transactionlinenumber,
# MAGIC     t.reference,
# MAGIC     t.quantity,
# MAGIC     t.country_code,
# MAGIC     t.date_comptable,
# MAGIC     t.sale_date_parsed,
# MAGIC     cc.Currency_Code                                               AS currency_code,
# MAGIC     -- ── Non-monetary columns ──────────────────────────────────────────
# MAGIC     t.discount,
# MAGIC     t.tax,
# MAGIC     t.loyalty,
# MAGIC     t.loyaltycustomerid,
# MAGIC     t.manualdiscountapplied,
# MAGIC     t.promotionapplied,
# MAGIC     -- ── Monetary columns grouped: local | EUR | USD ───────────────────
# MAGIC     t.saleprice,
# MAGIC     CAST(t.saleprice            / fx_eur.ytd_monthly_rate AS DECIMAL(25,6))  AS saleprice_EUR,
# MAGIC     CAST(t.saleprice            / fx_usd.ytd_monthly_rate AS DECIMAL(25,6))  AS saleprice_USD,
# MAGIC
# MAGIC     t.taxablebase,
# MAGIC     CAST(t.taxablebase          / fx_eur.ytd_monthly_rate AS DECIMAL(25,6))  AS taxablebase_EUR,
# MAGIC     CAST(t.taxablebase          / fx_usd.ytd_monthly_rate AS DECIMAL(25,6))  AS taxablebase_USD,
# MAGIC
# MAGIC     t.amountdiscount,
# MAGIC     CAST(t.amountdiscount       / fx_eur.ytd_monthly_rate AS DECIMAL(25,6))  AS amountdiscount_EUR,
# MAGIC     CAST(t.amountdiscount       / fx_usd.ytd_monthly_rate AS DECIMAL(25,6))  AS amountdiscount_USD,
# MAGIC
# MAGIC     t.purchansingcostitem,
# MAGIC     CAST(t.purchansingcostitem  / fx_eur.ytd_monthly_rate AS DECIMAL(25,6))  AS purchansingcostitem_EUR,
# MAGIC     CAST(t.purchansingcostitem  / fx_usd.ytd_monthly_rate AS DECIMAL(25,6))  AS purchansingcostitem_USD,
# MAGIC
# MAGIC     t.weightedaveragecost,
# MAGIC     CAST(t.weightedaveragecost  / fx_eur.ytd_monthly_rate AS DECIMAL(25,6))  AS weightedaveragecost_EUR,
# MAGIC     CAST(t.weightedaveragecost  / fx_usd.ytd_monthly_rate AS DECIMAL(25,6))  AS weightedaveragecost_USD,
# MAGIC
# MAGIC     t.amounttaxes,
# MAGIC     CAST(t.amounttaxes          / fx_eur.ytd_monthly_rate AS DECIMAL(25,6))  AS amounttaxes_EUR,
# MAGIC     CAST(t.amounttaxes          / fx_usd.ytd_monthly_rate AS DECIMAL(25,6))  AS amounttaxes_USD,
# MAGIC
# MAGIC     t.salesamount,
# MAGIC     CAST(t.salesamount          / fx_eur.ytd_monthly_rate AS DECIMAL(25,6))  AS salesamount_EUR,
# MAGIC     CAST(t.salesamount          / fx_usd.ytd_monthly_rate AS DECIMAL(25,6))  AS salesamount_USD,
# MAGIC
# MAGIC     t.realsalesprice,
# MAGIC     CAST(t.realsalesprice       / fx_eur.ytd_monthly_rate AS DECIMAL(25,6))  AS realsalesprice_EUR,
# MAGIC     CAST(t.realsalesprice       / fx_usd.ytd_monthly_rate AS DECIMAL(25,6))  AS realsalesprice_USD,
# MAGIC
# MAGIC     t.loyaltybenefitamount,
# MAGIC     CAST(t.loyaltybenefitamount / fx_eur.ytd_monthly_rate AS DECIMAL(25,6))  AS loyaltybenefitamount_EUR,
# MAGIC     CAST(t.loyaltybenefitamount / fx_usd.ytd_monthly_rate AS DECIMAL(25,6))  AS loyaltybenefitamount_USD,
# MAGIC     -- ── Rate audit columns ─────────────────────────────────────────────
# MAGIC     fx_eur.ytd_monthly_rate                                        AS rate_EUR_applied,
# MAGIC     fx_usd.ytd_monthly_rate                                        AS rate_USD_applied,
# MAGIC     -- ── Dedup: one row per (country, month) combination ──
# MAGIC     ROW_NUMBER() OVER (
# MAGIC       PARTITION BY MONTH(t.sale_date_parsed), t.country_code 
# MAGIC       ORDER BY t.sale_date_parsed
# MAGIC     ) AS rn_dedup
# MAGIC
# MAGIC   FROM transactions_parsed t
# MAGIC
# MAGIC   -- Step 1: 2-char country_code → 3-char ISO Currency_Code
# MAGIC   LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency cc
# MAGIC       ON  t.country_code = cc.Country_Code
# MAGIC
# MAGIC   -- Step 2: EUR rate — currency_code + YEAR + MONTH of the accounting date
# MAGIC   LEFT JOIN fx_monthly fx_eur
# MAGIC       ON  cc.Currency_Code          = fx_eur.currency_code
# MAGIC       AND YEAR(t.sale_date_parsed)  = fx_eur.year
# MAGIC       AND MONTH(t.sale_date_parsed) = fx_eur.month
# MAGIC       AND fx_eur.rate_type          = 'Moyennes Euro'
# MAGIC       AND fx_eur.ytd_monthly_rate   IS NOT NULL
# MAGIC
# MAGIC   -- Step 3: USD rate — same join, different rate type
# MAGIC   LEFT JOIN fx_monthly fx_usd
# MAGIC       ON  cc.Currency_Code          = fx_usd.currency_code
# MAGIC       AND YEAR(t.sale_date_parsed)  = fx_usd.year
# MAGIC       AND MONTH(t.sale_date_parsed) = fx_usd.month
# MAGIC       AND fx_usd.rate_type          = 'Moyennes USD'
# MAGIC       AND fx_usd.ytd_monthly_rate   IS NOT NULL
# MAGIC )
# MAGIC
# MAGIC -- Stagger selection: for month N, pick the Nth country → guarantees different months AND countries
# MAGIC , staggered AS (
# MAGIC   SELECT *,
# MAGIC     DENSE_RANK() OVER (ORDER BY MONTH(sale_date_parsed)) AS month_rank,
# MAGIC     DENSE_RANK() OVER (
# MAGIC       PARTITION BY MONTH(sale_date_parsed) 
# MAGIC       ORDER BY CASE WHEN country_code = 'JM' THEN 'BE' ELSE country_code END
# MAGIC     ) AS country_pos
# MAGIC   FROM converted
# MAGIC   WHERE rn_dedup = 1
# MAGIC     AND currency_code IS NOT NULL  -- exclude countries without currency mapping (e.g. BF)
# MAGIC     AND rate_EUR_applied IS NOT NULL  -- exclude countries with unmapped currency codes (e.g. CM→CFA not in fx table)
# MAGIC )
# MAGIC
# MAGIC SELECT * EXCEPT (
# MAGIC   rn_dedup, month_rank, country_pos,
# MAGIC   reference, currency_code, discount, loyalty, loyaltycustomerid,
# MAGIC   manualdiscountapplied, promotionapplied,
# MAGIC   amountdiscount_EUR, amountdiscount_USD,
# MAGIC   loyaltybenefitamount, loyaltybenefitamount_EUR, loyaltybenefitamount_USD
# MAGIC )
# MAGIC FROM staggered
# MAGIC WHERE country_pos = month_rank
# MAGIC ORDER BY sale_date_parsed
# MAGIC LIMIT 5

# COMMAND ----------

# DBTITLE 1,transactionheader - Currency Conversion
# MAGIC %sql
# MAGIC WITH fx_monthly_raw AS (
# MAGIC   SELECT r.currency_code, r.year, r.rate_type, m.month_num AS month,
# MAGIC     CASE m.month_num
# MAGIC       WHEN 1 THEN r.january WHEN 2 THEN r.february WHEN 3 THEN r.march
# MAGIC       WHEN 4 THEN r.april WHEN 5 THEN r.may WHEN 6 THEN r.june
# MAGIC       WHEN 7 THEN r.july WHEN 8 THEN r.august WHEN 9 THEN r.september
# MAGIC       WHEN 10 THEN r.october WHEN 11 THEN r.november WHEN 12 THEN r.december
# MAGIC     END AS ytd_monthly_rate
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.rdh_currency_exchange_rates r
# MAGIC   CROSS JOIN (SELECT EXPLODE(SEQUENCE(1, 12)) AS month_num) m
# MAGIC   WHERE r.rate_type IN ('Moyennes Euro', 'Moyennes USD')
# MAGIC ),
# MAGIC fx_monthly AS (
# MAGIC   SELECT currency_code, year, rate_type, month,
# MAGIC     COALESCE(ytd_monthly_rate, LAG(ytd_monthly_rate, 1) OVER (PARTITION BY currency_code, rate_type ORDER BY year, month)) AS ytd_monthly_rate
# MAGIC   FROM fx_monthly_raw
# MAGIC ),
# MAGIC parsed AS (
# MAGIC   SELECT *,
# MAGIC     CASE
# MAGIC       WHEN date_comptable RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}' THEN TO_DATE(date_comptable, 'yyyy-MM-dd')
# MAGIC       WHEN date_comptable RLIKE '^[0-9]{8}' THEN TO_DATE(date_comptable, 'yyyyMMdd')
# MAGIC       WHEN date_comptable RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}' THEN TO_DATE(date_comptable, 'dd/MM/yyyy')
# MAGIC       ELSE NULL
# MAGIC     END AS sale_date_parsed
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader
# MAGIC ),
# MAGIC converted AS (
# MAGIC   SELECT
# MAGIC     t.transactionid,
# MAGIC     t.cashierid,
# MAGIC     t.poicodentt,
# MAGIC     t.posid,
# MAGIC     t.country_code,
# MAGIC     t.date_comptable,
# MAGIC     t.sale_date_parsed,
# MAGIC     t.datesale,
# MAGIC     t.typetransaction,
# MAGIC     t.ispaid,
# MAGIC     -- taxablebase
# MAGIC     t.taxablebase,
# MAGIC     CAST(t.taxablebase / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS taxablebase_EUR,
# MAGIC     CAST(t.taxablebase / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS taxablebase_USD,
# MAGIC     -- totaltax
# MAGIC     t.totaltax,
# MAGIC     CAST(t.totaltax / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS totaltax_EUR,
# MAGIC     CAST(t.totaltax / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS totaltax_USD,
# MAGIC     -- subtotal
# MAGIC     t.subtotal,
# MAGIC     CAST(t.subtotal / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS subtotal_EUR,
# MAGIC     CAST(t.subtotal / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS subtotal_USD,
# MAGIC     -- discountamount
# MAGIC     t.discountamount,
# MAGIC     CAST(t.discountamount / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS discountamount_EUR,
# MAGIC     CAST(t.discountamount / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS discountamount_USD,
# MAGIC     -- totalamount
# MAGIC     t.totalamount,
# MAGIC     CAST(t.totalamount / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS totalamount_EUR,
# MAGIC     CAST(t.totalamount / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS totalamount_USD,
# MAGIC     -- rates
# MAGIC     fx_eur.ytd_monthly_rate AS rate_EUR_applied,
# MAGIC     fx_usd.ytd_monthly_rate AS rate_USD_applied,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY MONTH(t.sale_date_parsed), t.country_code ORDER BY t.sale_date_parsed) AS rn_dedup
# MAGIC   FROM parsed t
# MAGIC   LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency cc
# MAGIC     ON t.country_code = cc.Country_Code
# MAGIC   LEFT JOIN fx_monthly fx_eur
# MAGIC     ON cc.Currency_Code = fx_eur.currency_code AND YEAR(t.sale_date_parsed) = fx_eur.year
# MAGIC     AND MONTH(t.sale_date_parsed) = fx_eur.month AND fx_eur.rate_type = 'Moyennes Euro' AND fx_eur.ytd_monthly_rate IS NOT NULL
# MAGIC   LEFT JOIN fx_monthly fx_usd
# MAGIC     ON cc.Currency_Code = fx_usd.currency_code AND YEAR(t.sale_date_parsed) = fx_usd.year
# MAGIC     AND MONTH(t.sale_date_parsed) = fx_usd.month AND fx_usd.rate_type = 'Moyennes USD' AND fx_usd.ytd_monthly_rate IS NOT NULL
# MAGIC ),
# MAGIC staggered AS (
# MAGIC   SELECT *,
# MAGIC     DENSE_RANK() OVER (ORDER BY MONTH(sale_date_parsed)) AS month_rank,
# MAGIC     DENSE_RANK() OVER (PARTITION BY MONTH(sale_date_parsed) ORDER BY country_code) AS country_pos
# MAGIC   FROM converted
# MAGIC   WHERE rn_dedup = 1 AND rate_EUR_applied IS NOT NULL
# MAGIC )
# MAGIC SELECT * EXCEPT (rn_dedup, month_rank, country_pos)
# MAGIC FROM staggered WHERE country_pos = month_rank
# MAGIC ORDER BY sale_date_parsed LIMIT 5

# COMMAND ----------

# DBTITLE 1,transactionpayment - Currency Conversion
# MAGIC %sql
# MAGIC WITH fx_monthly_raw AS (
# MAGIC   SELECT r.currency_code, r.year, r.rate_type, m.month_num AS month,
# MAGIC     CASE m.month_num
# MAGIC       WHEN 1 THEN r.january WHEN 2 THEN r.february WHEN 3 THEN r.march
# MAGIC       WHEN 4 THEN r.april WHEN 5 THEN r.may WHEN 6 THEN r.june
# MAGIC       WHEN 7 THEN r.july WHEN 8 THEN r.august WHEN 9 THEN r.september
# MAGIC       WHEN 10 THEN r.october WHEN 11 THEN r.november WHEN 12 THEN r.december
# MAGIC     END AS ytd_monthly_rate
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.rdh_currency_exchange_rates r
# MAGIC   CROSS JOIN (SELECT EXPLODE(SEQUENCE(1, 12)) AS month_num) m
# MAGIC   WHERE r.rate_type IN ('Moyennes Euro', 'Moyennes USD')
# MAGIC ),
# MAGIC fx_monthly AS (
# MAGIC   SELECT currency_code, year, rate_type, month,
# MAGIC     COALESCE(ytd_monthly_rate, LAG(ytd_monthly_rate, 1) OVER (PARTITION BY currency_code, rate_type ORDER BY year, month)) AS ytd_monthly_rate
# MAGIC   FROM fx_monthly_raw
# MAGIC ),
# MAGIC parsed AS (
# MAGIC   SELECT *,
# MAGIC     CASE
# MAGIC       WHEN date_comptable RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}' THEN TO_DATE(date_comptable, 'yyyy-MM-dd')
# MAGIC       WHEN date_comptable RLIKE '^[0-9]{8}' THEN TO_DATE(date_comptable, 'yyyyMMdd')
# MAGIC       WHEN date_comptable RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}' THEN TO_DATE(date_comptable, 'dd/MM/yyyy')
# MAGIC       ELSE NULL
# MAGIC     END AS sale_date_parsed
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionpayment
# MAGIC ),
# MAGIC converted AS (
# MAGIC   SELECT
# MAGIC     t.paymentid,
# MAGIC     t.transactionid,
# MAGIC     t.meanspaymentname,
# MAGIC     t.datepayment,
# MAGIC     t.country_code,
# MAGIC     t.date_comptable,
# MAGIC     t.sale_date_parsed,
# MAGIC     -- amount
# MAGIC     t.amount,
# MAGIC     CAST(t.amount / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS amount_EUR,
# MAGIC     CAST(t.amount / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS amount_USD,
# MAGIC     -- rates
# MAGIC     fx_eur.ytd_monthly_rate AS rate_EUR_applied,
# MAGIC     fx_usd.ytd_monthly_rate AS rate_USD_applied,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY MONTH(t.sale_date_parsed), t.country_code ORDER BY t.sale_date_parsed) AS rn_dedup
# MAGIC   FROM parsed t
# MAGIC   LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency cc
# MAGIC     ON t.country_code = cc.Country_Code
# MAGIC   LEFT JOIN fx_monthly fx_eur
# MAGIC     ON cc.Currency_Code = fx_eur.currency_code AND YEAR(t.sale_date_parsed) = fx_eur.year
# MAGIC     AND MONTH(t.sale_date_parsed) = fx_eur.month AND fx_eur.rate_type = 'Moyennes Euro' AND fx_eur.ytd_monthly_rate IS NOT NULL
# MAGIC   LEFT JOIN fx_monthly fx_usd
# MAGIC     ON cc.Currency_Code = fx_usd.currency_code AND YEAR(t.sale_date_parsed) = fx_usd.year
# MAGIC     AND MONTH(t.sale_date_parsed) = fx_usd.month AND fx_usd.rate_type = 'Moyennes USD' AND fx_usd.ytd_monthly_rate IS NOT NULL
# MAGIC ),
# MAGIC staggered AS (
# MAGIC   SELECT *,
# MAGIC     DENSE_RANK() OVER (ORDER BY MONTH(sale_date_parsed)) AS month_rank,
# MAGIC     DENSE_RANK() OVER (PARTITION BY MONTH(sale_date_parsed) ORDER BY country_code) AS country_pos
# MAGIC   FROM converted
# MAGIC   WHERE rn_dedup = 1 AND rate_EUR_applied IS NOT NULL
# MAGIC )
# MAGIC SELECT * EXCEPT (rn_dedup, month_rank, country_pos)
# MAGIC FROM staggered WHERE country_pos = month_rank
# MAGIC ORDER BY sale_date_parsed LIMIT 5

# COMMAND ----------

# DBTITLE 1,promotionsale - Currency Conversion
# MAGIC %sql
# MAGIC WITH fx_monthly_raw AS (
# MAGIC   SELECT r.currency_code, r.year, r.rate_type, m.month_num AS month,
# MAGIC     CASE m.month_num
# MAGIC       WHEN 1 THEN r.january WHEN 2 THEN r.february WHEN 3 THEN r.march
# MAGIC       WHEN 4 THEN r.april WHEN 5 THEN r.may WHEN 6 THEN r.june
# MAGIC       WHEN 7 THEN r.july WHEN 8 THEN r.august WHEN 9 THEN r.september
# MAGIC       WHEN 10 THEN r.october WHEN 11 THEN r.november WHEN 12 THEN r.december
# MAGIC     END AS ytd_monthly_rate
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.rdh_currency_exchange_rates r
# MAGIC   CROSS JOIN (SELECT EXPLODE(SEQUENCE(1, 12)) AS month_num) m
# MAGIC   WHERE r.rate_type IN ('Moyennes Euro', 'Moyennes USD')
# MAGIC ),
# MAGIC fx_monthly AS (
# MAGIC   SELECT currency_code, year, rate_type, month,
# MAGIC     COALESCE(ytd_monthly_rate, LAG(ytd_monthly_rate, 1) OVER (PARTITION BY currency_code, rate_type ORDER BY year, month)) AS ytd_monthly_rate
# MAGIC   FROM fx_monthly_raw
# MAGIC ),
# MAGIC parsed AS (
# MAGIC   SELECT *,
# MAGIC     CASE
# MAGIC       WHEN date_comptable RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}' THEN TO_DATE(date_comptable, 'yyyy-MM-dd')
# MAGIC       WHEN date_comptable RLIKE '^[0-9]{8}' THEN TO_DATE(date_comptable, 'yyyyMMdd')
# MAGIC       WHEN date_comptable RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}' THEN TO_DATE(date_comptable, 'dd/MM/yyyy')
# MAGIC       ELSE NULL
# MAGIC     END AS sale_date_parsed
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.promotionsale
# MAGIC ),
# MAGIC converted AS (
# MAGIC   SELECT
# MAGIC     t.promotionsaleid,
# MAGIC     t.transactionid,
# MAGIC     t.transactionlinenumber,
# MAGIC     t.promotionname,
# MAGIC     t.numberproductsimpactes,
# MAGIC     t.country_code,
# MAGIC     t.date_comptable,
# MAGIC     t.sale_date_parsed,
# MAGIC     -- totaldiscountedamount
# MAGIC     t.totaldiscountedamount,
# MAGIC     CAST(t.totaldiscountedamount / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS totaldiscountedamount_EUR,
# MAGIC     CAST(t.totaldiscountedamount / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS totaldiscountedamount_USD,
# MAGIC     -- unitarypricetax
# MAGIC     t.unitarypricetax,
# MAGIC     CAST(t.unitarypricetax / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS unitarypricetax_EUR,
# MAGIC     CAST(t.unitarypricetax / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS unitarypricetax_USD,
# MAGIC     -- rates
# MAGIC     fx_eur.ytd_monthly_rate AS rate_EUR_applied,
# MAGIC     fx_usd.ytd_monthly_rate AS rate_USD_applied,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY MONTH(t.sale_date_parsed), t.country_code ORDER BY t.sale_date_parsed) AS rn_dedup
# MAGIC   FROM parsed t
# MAGIC   LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency cc
# MAGIC     ON t.country_code = cc.Country_Code
# MAGIC   LEFT JOIN fx_monthly fx_eur
# MAGIC     ON cc.Currency_Code = fx_eur.currency_code AND YEAR(t.sale_date_parsed) = fx_eur.year
# MAGIC     AND MONTH(t.sale_date_parsed) = fx_eur.month AND fx_eur.rate_type = 'Moyennes Euro' AND fx_eur.ytd_monthly_rate IS NOT NULL
# MAGIC   LEFT JOIN fx_monthly fx_usd
# MAGIC     ON cc.Currency_Code = fx_usd.currency_code AND YEAR(t.sale_date_parsed) = fx_usd.year
# MAGIC     AND MONTH(t.sale_date_parsed) = fx_usd.month AND fx_usd.rate_type = 'Moyennes USD' AND fx_usd.ytd_monthly_rate IS NOT NULL
# MAGIC ),
# MAGIC staggered AS (
# MAGIC   SELECT *,
# MAGIC     DENSE_RANK() OVER (ORDER BY MONTH(sale_date_parsed)) AS month_rank,
# MAGIC     DENSE_RANK() OVER (PARTITION BY MONTH(sale_date_parsed) ORDER BY country_code) AS country_pos
# MAGIC   FROM converted
# MAGIC   WHERE rn_dedup = 1 AND rate_EUR_applied IS NOT NULL
# MAGIC )
# MAGIC SELECT * EXCEPT (rn_dedup, month_rank, country_pos)
# MAGIC FROM staggered WHERE country_pos = month_rank
# MAGIC ORDER BY sale_date_parsed LIMIT 5

# COMMAND ----------

# DBTITLE 1,marginreport - Currency Conversion
# MAGIC %sql
# MAGIC WITH fx_monthly_raw AS (
# MAGIC   SELECT r.currency_code, r.year, r.rate_type, m.month_num AS month,
# MAGIC     CASE m.month_num
# MAGIC       WHEN 1 THEN r.january WHEN 2 THEN r.february WHEN 3 THEN r.march
# MAGIC       WHEN 4 THEN r.april WHEN 5 THEN r.may WHEN 6 THEN r.june
# MAGIC       WHEN 7 THEN r.july WHEN 8 THEN r.august WHEN 9 THEN r.september
# MAGIC       WHEN 10 THEN r.october WHEN 11 THEN r.november WHEN 12 THEN r.december
# MAGIC     END AS ytd_monthly_rate
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.rdh_currency_exchange_rates r
# MAGIC   CROSS JOIN (SELECT EXPLODE(SEQUENCE(1, 12)) AS month_num) m
# MAGIC   WHERE r.rate_type IN ('Moyennes Euro', 'Moyennes USD')
# MAGIC ),
# MAGIC fx_monthly AS (
# MAGIC   SELECT currency_code, year, rate_type, month,
# MAGIC     COALESCE(ytd_monthly_rate, LAG(ytd_monthly_rate, 1) OVER (PARTITION BY currency_code, rate_type ORDER BY year, month)) AS ytd_monthly_rate
# MAGIC   FROM fx_monthly_raw
# MAGIC ),
# MAGIC converted AS (
# MAGIC   SELECT
# MAGIC     t.AccountingDate,
# MAGIC     t.category,
# MAGIC     t.family,
# MAGIC     t.Subfamily,
# MAGIC     t.PoiCodentt,
# MAGIC     t.PoiCodeSAP,
# MAGIC     t.Country_code,
# MAGIC     t.Units,
# MAGIC     -- Costs (STRING → TRY_CAST)
# MAGIC     TRY_CAST(REPLACE(t.Costs, ',', '') AS DECIMAL(25,6)) AS Costs,
# MAGIC     CAST(TRY_CAST(REPLACE(t.Costs, ',', '') AS DECIMAL(25,6)) / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS Costs_EUR,
# MAGIC     CAST(TRY_CAST(REPLACE(t.Costs, ',', '') AS DECIMAL(25,6)) / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS Costs_USD,
# MAGIC     -- Sales (STRING → TRY_CAST)
# MAGIC     TRY_CAST(REPLACE(t.Sales, ',', '') AS DECIMAL(25,6)) AS Sales,
# MAGIC     CAST(TRY_CAST(REPLACE(t.Sales, ',', '') AS DECIMAL(25,6)) / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS Sales_EUR,
# MAGIC     CAST(TRY_CAST(REPLACE(t.Sales, ',', '') AS DECIMAL(25,6)) / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS Sales_USD,
# MAGIC     -- GrossMargin (STRING → TRY_CAST)
# MAGIC     TRY_CAST(REPLACE(t.GrossMargin, ',', '') AS DECIMAL(25,6)) AS GrossMargin,
# MAGIC     CAST(TRY_CAST(REPLACE(t.GrossMargin, ',', '') AS DECIMAL(25,6)) / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS GrossMargin_EUR,
# MAGIC     CAST(TRY_CAST(REPLACE(t.GrossMargin, ',', '') AS DECIMAL(25,6)) / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS GrossMargin_USD,
# MAGIC     -- NetMargin (STRING → TRY_CAST)
# MAGIC     TRY_CAST(REPLACE(t.NetMargin, ',', '') AS DECIMAL(25,6)) AS NetMargin,
# MAGIC     CAST(TRY_CAST(REPLACE(t.NetMargin, ',', '') AS DECIMAL(25,6)) / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS NetMargin_EUR,
# MAGIC     CAST(TRY_CAST(REPLACE(t.NetMargin, ',', '') AS DECIMAL(25,6)) / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS NetMargin_USD,
# MAGIC     -- rates
# MAGIC     fx_eur.ytd_monthly_rate AS rate_EUR_applied,
# MAGIC     fx_usd.ytd_monthly_rate AS rate_USD_applied,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY MONTH(t.AccountingDate), t.Country_code ORDER BY t.AccountingDate) AS rn_dedup
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.marginreport t
# MAGIC   LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency cc
# MAGIC     ON t.Country_code = cc.Country_Code
# MAGIC   LEFT JOIN fx_monthly fx_eur
# MAGIC     ON cc.Currency_Code = fx_eur.currency_code AND YEAR(t.AccountingDate) = fx_eur.year
# MAGIC     AND MONTH(t.AccountingDate) = fx_eur.month AND fx_eur.rate_type = 'Moyennes Euro' AND fx_eur.ytd_monthly_rate IS NOT NULL
# MAGIC   LEFT JOIN fx_monthly fx_usd
# MAGIC     ON cc.Currency_Code = fx_usd.currency_code AND YEAR(t.AccountingDate) = fx_usd.year
# MAGIC     AND MONTH(t.AccountingDate) = fx_usd.month AND fx_usd.rate_type = 'Moyennes USD' AND fx_usd.ytd_monthly_rate IS NOT NULL
# MAGIC )
# MAGIC SELECT * EXCEPT (rn_dedup)
# MAGIC FROM converted
# MAGIC WHERE rn_dedup = 1 AND rate_EUR_applied IS NOT NULL
# MAGIC ORDER BY AccountingDate LIMIT 5

# COMMAND ----------

# DBTITLE 1,fuelstockvariance - Currency Conversion
# MAGIC %sql
# MAGIC WITH fx_monthly_raw AS (
# MAGIC   SELECT r.currency_code, r.year, r.rate_type, m.month_num AS month,
# MAGIC     CASE m.month_num
# MAGIC       WHEN 1 THEN r.january WHEN 2 THEN r.february WHEN 3 THEN r.march
# MAGIC       WHEN 4 THEN r.april WHEN 5 THEN r.may WHEN 6 THEN r.june
# MAGIC       WHEN 7 THEN r.july WHEN 8 THEN r.august WHEN 9 THEN r.september
# MAGIC       WHEN 10 THEN r.october WHEN 11 THEN r.november WHEN 12 THEN r.december
# MAGIC     END AS ytd_monthly_rate
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.rdh_currency_exchange_rates r
# MAGIC   CROSS JOIN (SELECT EXPLODE(SEQUENCE(1, 12)) AS month_num) m
# MAGIC   WHERE r.rate_type IN ('Moyennes Euro', 'Moyennes USD')
# MAGIC ),
# MAGIC fx_monthly AS (
# MAGIC   SELECT currency_code, year, rate_type, month,
# MAGIC     COALESCE(ytd_monthly_rate, LAG(ytd_monthly_rate, 1) OVER (PARTITION BY currency_code, rate_type ORDER BY year, month)) AS ytd_monthly_rate
# MAGIC   FROM fx_monthly_raw
# MAGIC ),
# MAGIC converted AS (
# MAGIC   SELECT
# MAGIC     t.AccountingDate,
# MAGIC     t.PoiCodentt,
# MAGIC     t.PoiCodeSAP,
# MAGIC     t.Subfamily,
# MAGIC     t.Tank,
# MAGIC     t.Country_code,
# MAGIC     -- Difference_Sales
# MAGIC     t.Difference_Sales,
# MAGIC     CAST(t.Difference_Sales / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS Difference_Sales_EUR,
# MAGIC     CAST(t.Difference_Sales / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS Difference_Sales_USD,
# MAGIC     -- SalesAfterDipping
# MAGIC     t.SalesAfterDipping,
# MAGIC     CAST(t.SalesAfterDipping / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS SalesAfterDipping_EUR,
# MAGIC     CAST(t.SalesAfterDipping / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS SalesAfterDipping_USD,
# MAGIC     -- TheoreticalFinalStockValue
# MAGIC     t.TheoreticalFinalStockValue,
# MAGIC     CAST(t.TheoreticalFinalStockValue / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS TheoreticalFinalStockValue_EUR,
# MAGIC     CAST(t.TheoreticalFinalStockValue / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS TheoreticalFinalStockValue_USD,
# MAGIC     -- rates
# MAGIC     fx_eur.ytd_monthly_rate AS rate_EUR_applied,
# MAGIC     fx_usd.ytd_monthly_rate AS rate_USD_applied,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY MONTH(t.AccountingDate), t.Country_code ORDER BY t.AccountingDate) AS rn_dedup
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.fuelstockvariance t
# MAGIC   LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency cc
# MAGIC     ON t.Country_code = cc.Country_Code
# MAGIC   LEFT JOIN fx_monthly fx_eur
# MAGIC     ON cc.Currency_Code = fx_eur.currency_code AND YEAR(t.AccountingDate) = fx_eur.year
# MAGIC     AND MONTH(t.AccountingDate) = fx_eur.month AND fx_eur.rate_type = 'Moyennes Euro' AND fx_eur.ytd_monthly_rate IS NOT NULL
# MAGIC   LEFT JOIN fx_monthly fx_usd
# MAGIC     ON cc.Currency_Code = fx_usd.currency_code AND YEAR(t.AccountingDate) = fx_usd.year
# MAGIC     AND MONTH(t.AccountingDate) = fx_usd.month AND fx_usd.rate_type = 'Moyennes USD' AND fx_usd.ytd_monthly_rate IS NOT NULL
# MAGIC )
# MAGIC SELECT * EXCEPT (rn_dedup)
# MAGIC FROM converted
# MAGIC WHERE rn_dedup = 1 AND rate_EUR_applied IS NOT NULL
# MAGIC ORDER BY AccountingDate LIMIT 5

# COMMAND ----------

# DBTITLE 1,inventorystock - Currency Conversion
# MAGIC %sql
# MAGIC WITH fx_monthly_raw AS (
# MAGIC   SELECT r.currency_code, r.year, r.rate_type, m.month_num AS month,
# MAGIC     CASE m.month_num
# MAGIC       WHEN 1 THEN r.january WHEN 2 THEN r.february WHEN 3 THEN r.march
# MAGIC       WHEN 4 THEN r.april WHEN 5 THEN r.may WHEN 6 THEN r.june
# MAGIC       WHEN 7 THEN r.july WHEN 8 THEN r.august WHEN 9 THEN r.september
# MAGIC       WHEN 10 THEN r.october WHEN 11 THEN r.november WHEN 12 THEN r.december
# MAGIC     END AS ytd_monthly_rate
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.rdh_currency_exchange_rates r
# MAGIC   CROSS JOIN (SELECT EXPLODE(SEQUENCE(1, 12)) AS month_num) m
# MAGIC   WHERE r.rate_type IN ('Moyennes Euro', 'Moyennes USD')
# MAGIC ),
# MAGIC fx_monthly AS (
# MAGIC   SELECT currency_code, year, rate_type, month,
# MAGIC     COALESCE(ytd_monthly_rate, LAG(ytd_monthly_rate, 1) OVER (PARTITION BY currency_code, rate_type ORDER BY year, month)) AS ytd_monthly_rate
# MAGIC   FROM fx_monthly_raw
# MAGIC ),
# MAGIC converted AS (
# MAGIC   SELECT
# MAGIC     t.AccountingDate,
# MAGIC     t.PoiCodeNTT,
# MAGIC     t.PoiCodeSAP,
# MAGIC     t.Subfamily,
# MAGIC     t.Country_code,
# MAGIC     t.InitialStock,
# MAGIC     t.CountedStock,
# MAGIC     t.Difference,
# MAGIC     -- Cost
# MAGIC     t.Cost,
# MAGIC     CAST(t.Cost / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS Cost_EUR,
# MAGIC     CAST(t.Cost / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS Cost_USD,
# MAGIC     -- DifferenceStockValues
# MAGIC     t.DifferenceStockValues,
# MAGIC     CAST(t.DifferenceStockValues / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS DifferenceStockValues_EUR,
# MAGIC     CAST(t.DifferenceStockValues / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS DifferenceStockValues_USD,
# MAGIC     -- rates
# MAGIC     fx_eur.ytd_monthly_rate AS rate_EUR_applied,
# MAGIC     fx_usd.ytd_monthly_rate AS rate_USD_applied,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY MONTH(t.AccountingDate), t.Country_code ORDER BY t.AccountingDate) AS rn_dedup
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.inventorystock t
# MAGIC   LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency cc
# MAGIC     ON t.Country_code = cc.Country_Code
# MAGIC   LEFT JOIN fx_monthly fx_eur
# MAGIC     ON cc.Currency_Code = fx_eur.currency_code AND YEAR(t.AccountingDate) = fx_eur.year
# MAGIC     AND MONTH(t.AccountingDate) = fx_eur.month AND fx_eur.rate_type = 'Moyennes Euro' AND fx_eur.ytd_monthly_rate IS NOT NULL
# MAGIC   LEFT JOIN fx_monthly fx_usd
# MAGIC     ON cc.Currency_Code = fx_usd.currency_code AND YEAR(t.AccountingDate) = fx_usd.year
# MAGIC     AND MONTH(t.AccountingDate) = fx_usd.month AND fx_usd.rate_type = 'Moyennes USD' AND fx_usd.ytd_monthly_rate IS NOT NULL
# MAGIC )
# MAGIC SELECT * EXCEPT (rn_dedup)
# MAGIC FROM converted
# MAGIC WHERE rn_dedup = 1 AND rate_EUR_applied IS NOT NULL
# MAGIC ORDER BY AccountingDate LIMIT 5

# COMMAND ----------

# DBTITLE 1,stockadjustments - Currency Conversion
# MAGIC %sql
# MAGIC WITH fx_monthly_raw AS (
# MAGIC   SELECT r.currency_code, r.year, r.rate_type, m.month_num AS month,
# MAGIC     CASE m.month_num
# MAGIC       WHEN 1 THEN r.january WHEN 2 THEN r.february WHEN 3 THEN r.march
# MAGIC       WHEN 4 THEN r.april WHEN 5 THEN r.may WHEN 6 THEN r.june
# MAGIC       WHEN 7 THEN r.july WHEN 8 THEN r.august WHEN 9 THEN r.september
# MAGIC       WHEN 10 THEN r.october WHEN 11 THEN r.november WHEN 12 THEN r.december
# MAGIC     END AS ytd_monthly_rate
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.rdh_currency_exchange_rates r
# MAGIC   CROSS JOIN (SELECT EXPLODE(SEQUENCE(1, 12)) AS month_num) m
# MAGIC   WHERE r.rate_type IN ('Moyennes Euro', 'Moyennes USD')
# MAGIC ),
# MAGIC fx_monthly AS (
# MAGIC   SELECT currency_code, year, rate_type, month,
# MAGIC     COALESCE(ytd_monthly_rate, LAG(ytd_monthly_rate, 1) OVER (PARTITION BY currency_code, rate_type ORDER BY year, month)) AS ytd_monthly_rate
# MAGIC   FROM fx_monthly_raw
# MAGIC ),
# MAGIC converted AS (
# MAGIC   SELECT
# MAGIC     t.AccountingDate,
# MAGIC     t.Category,
# MAGIC     t.Family,
# MAGIC     t.Subfamily,
# MAGIC     t.PoiCodentt,
# MAGIC     t.PoiCodeSAP,
# MAGIC     t.Country_code,
# MAGIC     t.ReasonCode,
# MAGIC     t.Quantity,
# MAGIC     -- Cost
# MAGIC     t.Cost,
# MAGIC     CAST(t.Cost / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS Cost_EUR,
# MAGIC     CAST(t.Cost / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS Cost_USD,
# MAGIC     -- StockValue
# MAGIC     t.StockValue,
# MAGIC     CAST(t.StockValue / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS StockValue_EUR,
# MAGIC     CAST(t.StockValue / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS StockValue_USD,
# MAGIC     -- rates
# MAGIC     fx_eur.ytd_monthly_rate AS rate_EUR_applied,
# MAGIC     fx_usd.ytd_monthly_rate AS rate_USD_applied,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY MONTH(t.AccountingDate), t.Country_code ORDER BY t.AccountingDate) AS rn_dedup
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.stockadjustments t
# MAGIC   LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency cc
# MAGIC     ON t.Country_code = cc.Country_Code
# MAGIC   LEFT JOIN fx_monthly fx_eur
# MAGIC     ON cc.Currency_Code = fx_eur.currency_code AND YEAR(t.AccountingDate) = fx_eur.year
# MAGIC     AND MONTH(t.AccountingDate) = fx_eur.month AND fx_eur.rate_type = 'Moyennes Euro' AND fx_eur.ytd_monthly_rate IS NOT NULL
# MAGIC   LEFT JOIN fx_monthly fx_usd
# MAGIC     ON cc.Currency_Code = fx_usd.currency_code AND YEAR(t.AccountingDate) = fx_usd.year
# MAGIC     AND MONTH(t.AccountingDate) = fx_usd.month AND fx_usd.rate_type = 'Moyennes USD' AND fx_usd.ytd_monthly_rate IS NOT NULL
# MAGIC )
# MAGIC SELECT * EXCEPT (rn_dedup)
# MAGIC FROM converted
# MAGIC WHERE rn_dedup = 1 AND rate_EUR_applied IS NOT NULL
# MAGIC ORDER BY AccountingDate LIMIT 5

# COMMAND ----------

# DBTITLE 1,stockvaluation - Currency Conversion
# MAGIC %sql
# MAGIC WITH fx_monthly_raw AS (
# MAGIC   SELECT r.currency_code, r.year, r.rate_type, m.month_num AS month,
# MAGIC     CASE m.month_num
# MAGIC       WHEN 1 THEN r.january WHEN 2 THEN r.february WHEN 3 THEN r.march
# MAGIC       WHEN 4 THEN r.april WHEN 5 THEN r.may WHEN 6 THEN r.june
# MAGIC       WHEN 7 THEN r.july WHEN 8 THEN r.august WHEN 9 THEN r.september
# MAGIC       WHEN 10 THEN r.october WHEN 11 THEN r.november WHEN 12 THEN r.december
# MAGIC     END AS ytd_monthly_rate
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.rdh_currency_exchange_rates r
# MAGIC   CROSS JOIN (SELECT EXPLODE(SEQUENCE(1, 12)) AS month_num) m
# MAGIC   WHERE r.rate_type IN ('Moyennes Euro', 'Moyennes USD')
# MAGIC ),
# MAGIC fx_monthly AS (
# MAGIC   SELECT currency_code, year, rate_type, month,
# MAGIC     COALESCE(ytd_monthly_rate, LAG(ytd_monthly_rate, 1) OVER (PARTITION BY currency_code, rate_type ORDER BY year, month)) AS ytd_monthly_rate
# MAGIC   FROM fx_monthly_raw
# MAGIC ),
# MAGIC converted AS (
# MAGIC   SELECT
# MAGIC     t.AccountingDate,
# MAGIC     t.Category,
# MAGIC     t.Family,
# MAGIC     t.Subfamily,
# MAGIC     t.PoiCodentt,
# MAGIC     t.PoiCodeSAP,
# MAGIC     t.Country_code,
# MAGIC     -- POSSales
# MAGIC     t.POSSales,
# MAGIC     CAST(t.POSSales / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS POSSales_EUR,
# MAGIC     CAST(t.POSSales / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS POSSales_USD,
# MAGIC     -- InitialStockValuation
# MAGIC     t.InitialStockValuation,
# MAGIC     CAST(t.InitialStockValuation / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS InitialStockValuation_EUR,
# MAGIC     CAST(t.InitialStockValuation / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS InitialStockValuation_USD,
# MAGIC     -- FinalStockValuation
# MAGIC     t.FinalStockValuation,
# MAGIC     CAST(t.FinalStockValuation / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS FinalStockValuation_EUR,
# MAGIC     CAST(t.FinalStockValuation / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS FinalStockValuation_USD,
# MAGIC     -- DifferenceValuation
# MAGIC     t.DifferenceValuation,
# MAGIC     CAST(t.DifferenceValuation / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS DifferenceValuation_EUR,
# MAGIC     CAST(t.DifferenceValuation / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS DifferenceValuation_USD,
# MAGIC     -- PurchaseInvoices
# MAGIC     t.PurchaseInvoices,
# MAGIC     CAST(t.PurchaseInvoices / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS PurchaseInvoices_EUR,
# MAGIC     CAST(t.PurchaseInvoices / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS PurchaseInvoices_USD,
# MAGIC     -- CustomerInvoices
# MAGIC     t.CustomerInvoices,
# MAGIC     CAST(t.CustomerInvoices / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS CustomerInvoices_EUR,
# MAGIC     CAST(t.CustomerInvoices / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS CustomerInvoices_USD,
# MAGIC     -- rates
# MAGIC     fx_eur.ytd_monthly_rate AS rate_EUR_applied,
# MAGIC     fx_usd.ytd_monthly_rate AS rate_USD_applied,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY MONTH(t.AccountingDate), t.Country_code ORDER BY t.AccountingDate) AS rn_dedup
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.stockvaluation t
# MAGIC   LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency cc
# MAGIC     ON t.Country_code = cc.Country_Code
# MAGIC   LEFT JOIN fx_monthly fx_eur
# MAGIC     ON cc.Currency_Code = fx_eur.currency_code AND YEAR(t.AccountingDate) = fx_eur.year
# MAGIC     AND MONTH(t.AccountingDate) = fx_eur.month AND fx_eur.rate_type = 'Moyennes Euro' AND fx_eur.ytd_monthly_rate IS NOT NULL
# MAGIC   LEFT JOIN fx_monthly fx_usd
# MAGIC     ON cc.Currency_Code = fx_usd.currency_code AND YEAR(t.AccountingDate) = fx_usd.year
# MAGIC     AND MONTH(t.AccountingDate) = fx_usd.month AND fx_usd.rate_type = 'Moyennes USD' AND fx_usd.ytd_monthly_rate IS NOT NULL
# MAGIC )
# MAGIC SELECT * EXCEPT (rn_dedup)
# MAGIC FROM converted
# MAGIC WHERE rn_dedup = 1 AND rate_EUR_applied IS NOT NULL
# MAGIC ORDER BY AccountingDate LIMIT 5

# COMMAND ----------

# DBTITLE 1,bbl_ligneticket - Currency Conversion
# MAGIC %sql
# MAGIC WITH fx_monthly_raw AS (
# MAGIC   SELECT r.currency_code, r.year, r.rate_type, m.month_num AS month,
# MAGIC     CASE m.month_num
# MAGIC       WHEN 1 THEN r.january WHEN 2 THEN r.february WHEN 3 THEN r.march
# MAGIC       WHEN 4 THEN r.april WHEN 5 THEN r.may WHEN 6 THEN r.june
# MAGIC       WHEN 7 THEN r.july WHEN 8 THEN r.august WHEN 9 THEN r.september
# MAGIC       WHEN 10 THEN r.october WHEN 11 THEN r.november WHEN 12 THEN r.december
# MAGIC     END AS ytd_monthly_rate
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.rdh_currency_exchange_rates r
# MAGIC   CROSS JOIN (SELECT EXPLODE(SEQUENCE(1, 12)) AS month_num) m
# MAGIC   WHERE r.rate_type IN ('Moyennes Euro', 'Moyennes USD')
# MAGIC ),
# MAGIC fx_monthly AS (
# MAGIC   SELECT currency_code, year, rate_type, month,
# MAGIC     COALESCE(ytd_monthly_rate, LAG(ytd_monthly_rate, 1) OVER (PARTITION BY currency_code, rate_type ORDER BY year, month)) AS ytd_monthly_rate
# MAGIC   FROM fx_monthly_raw
# MAGIC ),
# MAGIC parsed AS (
# MAGIC   SELECT *,
# MAGIC     CASE
# MAGIC       WHEN DATE_COMPTABLE RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}' THEN TO_DATE(DATE_COMPTABLE, 'yyyy-MM-dd')
# MAGIC       WHEN DATE_COMPTABLE RLIKE '^[0-9]{8}' THEN TO_DATE(DATE_COMPTABLE, 'yyyyMMdd')
# MAGIC       WHEN DATE_COMPTABLE RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}' THEN TO_DATE(DATE_COMPTABLE, 'dd/MM/yyyy')
# MAGIC       ELSE NULL
# MAGIC     END AS sale_date_parsed
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.bbl_ligneticket
# MAGIC ),
# MAGIC converted AS (
# MAGIC   SELECT
# MAGIC     t.CD_TICKET,
# MAGIC     t.DT_TICKETVTE,
# MAGIC     t.CD_GENCODEPRD,
# MAGIC     t.LIB_ARTICLEPRD,
# MAGIC     t.NB_ARTLGNTICKET,
# MAGIC     t.COUNTRY_CODE,
# MAGIC     t.DATE_COMPTABLE,
# MAGIC     t.sale_date_parsed,
# MAGIC     -- MT_LGNTICKET_HT
# MAGIC     t.MT_LGNTICKET_HT,
# MAGIC     CAST(t.MT_LGNTICKET_HT / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_LGNTICKET_HT_EUR,
# MAGIC     CAST(t.MT_LGNTICKET_HT / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_LGNTICKET_HT_USD,
# MAGIC     -- MT_LGNTICKET_TTC
# MAGIC     t.MT_LGNTICKET_TTC,
# MAGIC     CAST(t.MT_LGNTICKET_TTC / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_LGNTICKET_TTC_EUR,
# MAGIC     CAST(t.MT_LGNTICKET_TTC / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_LGNTICKET_TTC_USD,
# MAGIC     -- MT_LGNREMISE_HT
# MAGIC     t.MT_LGNREMISE_HT,
# MAGIC     CAST(t.MT_LGNREMISE_HT / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_LGNREMISE_HT_EUR,
# MAGIC     CAST(t.MT_LGNREMISE_HT / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_LGNREMISE_HT_USD,
# MAGIC     -- MT_MAXXING_HT
# MAGIC     t.MT_MAXXING_HT,
# MAGIC     CAST(t.MT_MAXXING_HT / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_MAXXING_HT_EUR,
# MAGIC     CAST(t.MT_MAXXING_HT / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_MAXXING_HT_USD,
# MAGIC     -- MT_MAXXING_TTC
# MAGIC     t.MT_MAXXING_TTC,
# MAGIC     CAST(t.MT_MAXXING_TTC / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_MAXXING_TTC_EUR,
# MAGIC     CAST(t.MT_MAXXING_TTC / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_MAXXING_TTC_USD,
# MAGIC     -- rates
# MAGIC     fx_eur.ytd_monthly_rate AS rate_EUR_applied,
# MAGIC     fx_usd.ytd_monthly_rate AS rate_USD_applied,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY MONTH(t.sale_date_parsed), t.COUNTRY_CODE ORDER BY t.sale_date_parsed) AS rn_dedup
# MAGIC   FROM parsed t
# MAGIC   LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency cc
# MAGIC     ON t.COUNTRY_CODE = cc.Country_Code
# MAGIC   LEFT JOIN fx_monthly fx_eur
# MAGIC     ON cc.Currency_Code = fx_eur.currency_code AND YEAR(t.sale_date_parsed) = fx_eur.year
# MAGIC     AND MONTH(t.sale_date_parsed) = fx_eur.month AND fx_eur.rate_type = 'Moyennes Euro' AND fx_eur.ytd_monthly_rate IS NOT NULL
# MAGIC   LEFT JOIN fx_monthly fx_usd
# MAGIC     ON cc.Currency_Code = fx_usd.currency_code AND YEAR(t.sale_date_parsed) = fx_usd.year
# MAGIC     AND MONTH(t.sale_date_parsed) = fx_usd.month AND fx_usd.rate_type = 'Moyennes USD' AND fx_usd.ytd_monthly_rate IS NOT NULL
# MAGIC )
# MAGIC SELECT * EXCEPT (rn_dedup)
# MAGIC FROM converted
# MAGIC WHERE rn_dedup = 1 AND rate_EUR_applied IS NOT NULL
# MAGIC ORDER BY sale_date_parsed LIMIT 5

# COMMAND ----------

# DBTITLE 1,bbl_tickets - Currency Conversion
# MAGIC %sql
# MAGIC WITH fx_monthly_raw AS (
# MAGIC   SELECT r.currency_code, r.year, r.rate_type, m.month_num AS month,
# MAGIC     CASE m.month_num
# MAGIC       WHEN 1 THEN r.january WHEN 2 THEN r.february WHEN 3 THEN r.march
# MAGIC       WHEN 4 THEN r.april WHEN 5 THEN r.may WHEN 6 THEN r.june
# MAGIC       WHEN 7 THEN r.july WHEN 8 THEN r.august WHEN 9 THEN r.september
# MAGIC       WHEN 10 THEN r.october WHEN 11 THEN r.november WHEN 12 THEN r.december
# MAGIC     END AS ytd_monthly_rate
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.rdh_currency_exchange_rates r
# MAGIC   CROSS JOIN (SELECT EXPLODE(SEQUENCE(1, 12)) AS month_num) m
# MAGIC   WHERE r.rate_type IN ('Moyennes Euro', 'Moyennes USD')
# MAGIC ),
# MAGIC fx_monthly AS (
# MAGIC   SELECT currency_code, year, rate_type, month,
# MAGIC     COALESCE(ytd_monthly_rate, LAG(ytd_monthly_rate, 1) OVER (PARTITION BY currency_code, rate_type ORDER BY year, month)) AS ytd_monthly_rate
# MAGIC   FROM fx_monthly_raw
# MAGIC ),
# MAGIC parsed AS (
# MAGIC   SELECT *,
# MAGIC     CASE
# MAGIC       WHEN DATE_COMPTABLE RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}' THEN TO_DATE(DATE_COMPTABLE, 'yyyy-MM-dd')
# MAGIC       WHEN DATE_COMPTABLE RLIKE '^[0-9]{8}' THEN TO_DATE(DATE_COMPTABLE, 'yyyyMMdd')
# MAGIC       WHEN DATE_COMPTABLE RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}' THEN TO_DATE(DATE_COMPTABLE, 'dd/MM/yyyy')
# MAGIC       ELSE NULL
# MAGIC     END AS sale_date_parsed
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.bbl_tickets
# MAGIC ),
# MAGIC converted AS (
# MAGIC   SELECT
# MAGIC     t.CD_TICKET,
# MAGIC     t.DT_TICKETVTE,
# MAGIC     t.CD_TYPETICKET,
# MAGIC     t.NB_LIGNES,
# MAGIC     t.VOL_CARBURANT_L,
# MAGIC     t.COUNTRY_CODE,
# MAGIC     t.DATE_COMPTABLE,
# MAGIC     t.sale_date_parsed,
# MAGIC     -- MT_TICKET_TTC
# MAGIC     t.MT_TICKET_TTC,
# MAGIC     CAST(t.MT_TICKET_TTC / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_TICKET_TTC_EUR,
# MAGIC     CAST(t.MT_TICKET_TTC / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_TICKET_TTC_USD,
# MAGIC     -- MT_CARBURANT_TTC
# MAGIC     t.MT_CARBURANT_TTC,
# MAGIC     CAST(t.MT_CARBURANT_TTC / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_CARBURANT_TTC_EUR,
# MAGIC     CAST(t.MT_CARBURANT_TTC / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_CARBURANT_TTC_USD,
# MAGIC     -- MT_HORSCARB_TTC
# MAGIC     t.MT_HORSCARB_TTC,
# MAGIC     CAST(t.MT_HORSCARB_TTC / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_HORSCARB_TTC_EUR,
# MAGIC     CAST(t.MT_HORSCARB_TTC / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_HORSCARB_TTC_USD,
# MAGIC     -- MT_REMISE_HORSCARB_TTC
# MAGIC     t.MT_REMISE_HORSCARB_TTC,
# MAGIC     CAST(t.MT_REMISE_HORSCARB_TTC / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_REMISE_HORSCARB_TTC_EUR,
# MAGIC     CAST(t.MT_REMISE_HORSCARB_TTC / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_REMISE_HORSCARB_TTC_USD,
# MAGIC     -- MT_MANDAT_TTC
# MAGIC     t.MT_MANDAT_TTC,
# MAGIC     CAST(t.MT_MANDAT_TTC / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_MANDAT_TTC_EUR,
# MAGIC     CAST(t.MT_MANDAT_TTC / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_MANDAT_TTC_USD,
# MAGIC     -- rates
# MAGIC     fx_eur.ytd_monthly_rate AS rate_EUR_applied,
# MAGIC     fx_usd.ytd_monthly_rate AS rate_USD_applied,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY MONTH(t.sale_date_parsed), t.COUNTRY_CODE ORDER BY t.sale_date_parsed) AS rn_dedup
# MAGIC   FROM parsed t
# MAGIC   LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency cc
# MAGIC     ON t.COUNTRY_CODE = cc.Country_Code
# MAGIC   LEFT JOIN fx_monthly fx_eur
# MAGIC     ON cc.Currency_Code = fx_eur.currency_code AND YEAR(t.sale_date_parsed) = fx_eur.year
# MAGIC     AND MONTH(t.sale_date_parsed) = fx_eur.month AND fx_eur.rate_type = 'Moyennes Euro' AND fx_eur.ytd_monthly_rate IS NOT NULL
# MAGIC   LEFT JOIN fx_monthly fx_usd
# MAGIC     ON cc.Currency_Code = fx_usd.currency_code AND YEAR(t.sale_date_parsed) = fx_usd.year
# MAGIC     AND MONTH(t.sale_date_parsed) = fx_usd.month AND fx_usd.rate_type = 'Moyennes USD' AND fx_usd.ytd_monthly_rate IS NOT NULL
# MAGIC )
# MAGIC SELECT * EXCEPT (rn_dedup)
# MAGIC FROM converted
# MAGIC WHERE rn_dedup = 1 AND rate_EUR_applied IS NOT NULL
# MAGIC ORDER BY sale_date_parsed LIMIT 5

# COMMAND ----------

# DBTITLE 1,bbl_ventes - Currency Conversion
# MAGIC %sql
# MAGIC WITH fx_monthly_raw AS (
# MAGIC   SELECT r.currency_code, r.year, r.rate_type, m.month_num AS month,
# MAGIC     CASE m.month_num
# MAGIC       WHEN 1 THEN r.january WHEN 2 THEN r.february WHEN 3 THEN r.march
# MAGIC       WHEN 4 THEN r.april WHEN 5 THEN r.may WHEN 6 THEN r.june
# MAGIC       WHEN 7 THEN r.july WHEN 8 THEN r.august WHEN 9 THEN r.september
# MAGIC       WHEN 10 THEN r.october WHEN 11 THEN r.november WHEN 12 THEN r.december
# MAGIC     END AS ytd_monthly_rate
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.rdh_currency_exchange_rates r
# MAGIC   CROSS JOIN (SELECT EXPLODE(SEQUENCE(1, 12)) AS month_num) m
# MAGIC   WHERE r.rate_type IN ('Moyennes Euro', 'Moyennes USD')
# MAGIC ),
# MAGIC fx_monthly AS (
# MAGIC   SELECT currency_code, year, rate_type, month,
# MAGIC     COALESCE(ytd_monthly_rate, LAG(ytd_monthly_rate, 1) OVER (PARTITION BY currency_code, rate_type ORDER BY year, month)) AS ytd_monthly_rate
# MAGIC   FROM fx_monthly_raw
# MAGIC ),
# MAGIC parsed AS (
# MAGIC   SELECT *,
# MAGIC     CASE
# MAGIC       WHEN DATE_COMPTABLE RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}' THEN TO_DATE(DATE_COMPTABLE, 'yyyy-MM-dd')
# MAGIC       WHEN DATE_COMPTABLE RLIKE '^[0-9]{8}' THEN TO_DATE(DATE_COMPTABLE, 'yyyyMMdd')
# MAGIC       WHEN DATE_COMPTABLE RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}' THEN TO_DATE(DATE_COMPTABLE, 'dd/MM/yyyy')
# MAGIC       ELSE NULL
# MAGIC     END AS sale_date_parsed
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.bbl_ventes
# MAGIC ),
# MAGIC converted AS (
# MAGIC   SELECT
# MAGIC     t.CD_GENCODEPRD,
# MAGIC     t.LIB_ARTICLEPRD,
# MAGIC     t.DT_VTEARTSS,
# MAGIC     t.NB_ARTVTEJOUR,
# MAGIC     t.COUNTRY_CODE,
# MAGIC     t.DATE_COMPTABLE,
# MAGIC     t.sale_date_parsed,
# MAGIC     -- MT_CAARTVTE_HT
# MAGIC     t.MT_CAARTVTE_HT,
# MAGIC     CAST(t.MT_CAARTVTE_HT / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_CAARTVTE_HT_EUR,
# MAGIC     CAST(t.MT_CAARTVTE_HT / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_CAARTVTE_HT_USD,
# MAGIC     -- MT_CAARTVTE_TTC
# MAGIC     t.MT_CAARTVTE_TTC,
# MAGIC     CAST(t.MT_CAARTVTE_TTC / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_CAARTVTE_TTC_EUR,
# MAGIC     CAST(t.MT_CAARTVTE_TTC / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_CAARTVTE_TTC_USD,
# MAGIC     -- TX_MARGETHEORIQUE
# MAGIC     t.TX_MARGETHEORIQUE,
# MAGIC     CAST(t.TX_MARGETHEORIQUE / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS TX_MARGETHEORIQUE_EUR,
# MAGIC     CAST(t.TX_MARGETHEORIQUE / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS TX_MARGETHEORIQUE_USD,
# MAGIC     -- rates
# MAGIC     fx_eur.ytd_monthly_rate AS rate_EUR_applied,
# MAGIC     fx_usd.ytd_monthly_rate AS rate_USD_applied,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY MONTH(t.sale_date_parsed), t.COUNTRY_CODE ORDER BY t.sale_date_parsed) AS rn_dedup
# MAGIC   FROM parsed t
# MAGIC   LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency cc
# MAGIC     ON t.COUNTRY_CODE = cc.Country_Code
# MAGIC   LEFT JOIN fx_monthly fx_eur
# MAGIC     ON cc.Currency_Code = fx_eur.currency_code AND YEAR(t.sale_date_parsed) = fx_eur.year
# MAGIC     AND MONTH(t.sale_date_parsed) = fx_eur.month AND fx_eur.rate_type = 'Moyennes Euro' AND fx_eur.ytd_monthly_rate IS NOT NULL
# MAGIC   LEFT JOIN fx_monthly fx_usd
# MAGIC     ON cc.Currency_Code = fx_usd.currency_code AND YEAR(t.sale_date_parsed) = fx_usd.year
# MAGIC     AND MONTH(t.sale_date_parsed) = fx_usd.month AND fx_usd.rate_type = 'Moyennes USD' AND fx_usd.ytd_monthly_rate IS NOT NULL
# MAGIC )
# MAGIC SELECT * EXCEPT (rn_dedup)
# MAGIC FROM converted
# MAGIC WHERE rn_dedup = 1 AND rate_EUR_applied IS NOT NULL
# MAGIC ORDER BY sale_date_parsed LIMIT 5

# COMMAND ----------

# DBTITLE 1,bbl_paiements - Currency Conversion
# MAGIC %sql
# MAGIC WITH fx_monthly_raw AS (
# MAGIC   SELECT r.currency_code, r.year, r.rate_type, m.month_num AS month,
# MAGIC     CASE m.month_num
# MAGIC       WHEN 1 THEN r.january WHEN 2 THEN r.february WHEN 3 THEN r.march
# MAGIC       WHEN 4 THEN r.april WHEN 5 THEN r.may WHEN 6 THEN r.june
# MAGIC       WHEN 7 THEN r.july WHEN 8 THEN r.august WHEN 9 THEN r.september
# MAGIC       WHEN 10 THEN r.october WHEN 11 THEN r.november WHEN 12 THEN r.december
# MAGIC     END AS ytd_monthly_rate
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__d__silver.rdh_currency_exchange_rates r
# MAGIC   CROSS JOIN (SELECT EXPLODE(SEQUENCE(1, 12)) AS month_num) m
# MAGIC   WHERE r.rate_type IN ('Moyennes Euro', 'Moyennes USD')
# MAGIC ),
# MAGIC fx_monthly AS (
# MAGIC   SELECT currency_code, year, rate_type, month,
# MAGIC     COALESCE(ytd_monthly_rate, LAG(ytd_monthly_rate, 1) OVER (PARTITION BY currency_code, rate_type ORDER BY year, month)) AS ytd_monthly_rate
# MAGIC   FROM fx_monthly_raw
# MAGIC ),
# MAGIC parsed AS (
# MAGIC   SELECT *,
# MAGIC     CASE
# MAGIC       WHEN DATE_COMPTABLE RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}' THEN TO_DATE(DATE_COMPTABLE, 'yyyy-MM-dd')
# MAGIC       WHEN DATE_COMPTABLE RLIKE '^[0-9]{8}' THEN TO_DATE(DATE_COMPTABLE, 'yyyyMMdd')
# MAGIC       WHEN DATE_COMPTABLE RLIKE '^[0-9]{2}/[0-9]{2}/[0-9]{4}' THEN TO_DATE(DATE_COMPTABLE, 'dd/MM/yyyy')
# MAGIC       ELSE NULL
# MAGIC     END AS sale_date_parsed
# MAGIC   FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.bbl_paiements
# MAGIC ),
# MAGIC converted AS (
# MAGIC   SELECT
# MAGIC     t.CD_TICKET,
# MAGIC     t.DT_TICKETVTE,
# MAGIC     t.CD_PAIEMENT,
# MAGIC     t.COUNTRY_CODE,
# MAGIC     t.DATE_COMPTABLE,
# MAGIC     t.sale_date_parsed,
# MAGIC     -- MT_PAIEMENT_TTC
# MAGIC     t.MT_PAIEMENT_TTC,
# MAGIC     CAST(t.MT_PAIEMENT_TTC / fx_eur.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_PAIEMENT_TTC_EUR,
# MAGIC     CAST(t.MT_PAIEMENT_TTC / fx_usd.ytd_monthly_rate AS DECIMAL(25,6)) AS MT_PAIEMENT_TTC_USD,
# MAGIC     -- rates
# MAGIC     fx_eur.ytd_monthly_rate AS rate_EUR_applied,
# MAGIC     fx_usd.ytd_monthly_rate AS rate_USD_applied,
# MAGIC     ROW_NUMBER() OVER (PARTITION BY MONTH(t.sale_date_parsed), t.COUNTRY_CODE ORDER BY t.sale_date_parsed) AS rn_dedup
# MAGIC   FROM parsed t
# MAGIC   LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency cc
# MAGIC     ON t.COUNTRY_CODE = cc.Country_Code
# MAGIC   LEFT JOIN fx_monthly fx_eur
# MAGIC     ON cc.Currency_Code = fx_eur.currency_code AND YEAR(t.sale_date_parsed) = fx_eur.year
# MAGIC     AND MONTH(t.sale_date_parsed) = fx_eur.month AND fx_eur.rate_type = 'Moyennes Euro' AND fx_eur.ytd_monthly_rate IS NOT NULL
# MAGIC   LEFT JOIN fx_monthly fx_usd
# MAGIC     ON cc.Currency_Code = fx_usd.currency_code AND YEAR(t.sale_date_parsed) = fx_usd.year
# MAGIC     AND MONTH(t.sale_date_parsed) = fx_usd.month AND fx_usd.rate_type = 'Moyennes USD' AND fx_usd.ytd_monthly_rate IS NOT NULL
# MAGIC )
# MAGIC SELECT * EXCEPT (rn_dedup)
# MAGIC FROM converted
# MAGIC WHERE rn_dedup = 1 AND rate_EUR_applied IS NOT NULL
# MAGIC ORDER BY sale_date_parsed LIMIT 5