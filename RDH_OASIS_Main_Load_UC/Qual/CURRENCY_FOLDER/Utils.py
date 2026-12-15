# Databricks notebook source
# MAGIC %sql
# MAGIC -- drop table xxxxxnew_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_curr_release;
# MAGIC -- CREATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_curr_release
# MAGIC -- AS
# MAGIC -- SELECT *
# MAGIC -- FROM new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- drop table xxxnew_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_curr_release;
# MAGIC -- select count(*) from new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_curr_release;
# MAGIC
# MAGIC -- ALTER TABLE new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_curr_release
# MAGIC -- ADD COLUMNS (
# MAGIC --     realsalesprice_usd DECIMAL(18,4),
# MAGIC --     realsalesprice_eur DECIMAL(18,4),
# MAGIC --     amounttaxes_eur DECIMAL(18,4),
# MAGIC --     amounttaxes_usd DECIMAL(18,4)
# MAGIC -- );

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DESCRIBE new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_curr_release;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.currency_table where month='2025-09'

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions_curr_release limit 10

# COMMAND ----------

# MAGIC %sql
# MAGIC drop table new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_curr_release

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT reference, poicodesap, datesale, COUNT(*) AS cnt
# MAGIC FROM temp_transactions_org
# MAGIC GROUP BY reference, poicodesap, datesale
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# DBTITLE 1,orignal gold code
# MAGIC %sql
# MAGIC DROP VIEW IF EXISTS temp_transactions_org;
# MAGIC CREATE TEMPORARY VIEW temp_transactions_org
# MAGIC AS 
# MAGIC select tr.date_comptable, 
# MAGIC   tr_h.datesale,
# MAGIC   to_date(tr_h.datesale,'YYYY-MM-DD') as sales_date,
# MAGIC   tr.reference, 
# MAGIC   sum(quantity) as quantity, 
# MAGIC   sum(amounttaxes) as amounttaxes, 
# MAGIC   sum(realsalesprice) as realsalesprice, 
# MAGIC   poi.poicodesap
# MAGIC   ,ROW_NUMBER() OVER (PARTITION BY tr.reference,poi.poicodesap,tr_h.datesale
# MAGIC   -- ,tr.quantity,tr.realsalesprice
# MAGIC    ORDER BY datesale) AS rn
# MAGIC from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions tr 
# MAGIC left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader tr_h on tr.transactionid = tr_h.transactionid
# MAGIC left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.poireferentiel poi on tr_h.poicodentt = poi.poicodentt 
# MAGIC   where tr.date_comptable>='20250101'  
# MAGIC group by tr.date_comptable ,tr_h.datesale, to_date(tr_h.datesale,'YYYY-MM-DD'), tr.reference , poi.poicodesap 
# MAGIC
# MAGIC
# MAGIC -- DROP VIEW IF EXISTS temp_transactions_org_2;
# MAGIC -- CREATE TEMPORARY VIEW temp_transactions_org_2
# MAGIC -- AS 
# MAGIC -- select tr.date_comptable, 
# MAGIC --   tr.datesale,
# MAGIC --   to_date(tr.datesale,'YYYY-MM-DD') as sales_date,
# MAGIC --   tr.reference, 
# MAGIC --   sum(quantity) as quantity, 
# MAGIC --   sum(amounttaxes) as amounttaxes, 
# MAGIC --   sum(realsalesprice) as realsalesprice, 
# MAGIC --   tr.poicodesap 
# MAGIC --    FROM temp_transactions_org tr where rn=1;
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
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from temp_transactions_org
# MAGIC
# MAGIC -- 107030845 with actual tables.
# MAGIC -- 107030845

# COMMAND ----------

# DBTITLE 1,gold_trx_currency
# MAGIC
# MAGIC %sql
# MAGIC DROP VIEW IF EXISTS temp_transactions;
# MAGIC CREATE TEMPORARY VIEW temp_transactions
# MAGIC AS 
# MAGIC select tr.date_comptable, 
# MAGIC   tr_h.datesale,
# MAGIC   to_date(tr_h.datesale,'YYYY-MM-DD') as sales_date,
# MAGIC   tr.reference, 
# MAGIC   sum(quantity) as quantity, 
# MAGIC   sum(amounttaxes) as amounttaxes, 
# MAGIC   sum(realsalesprice) as realsalesprice 
# MAGIC   -- poi.poicodesap
# MAGIC   -- ,sum(tr.realsalesprice_eur) as realsalesprice_eur,
# MAGIC   -- sum(tr.realsalesprice_usd) as realsalesprice_usd,
# MAGIC   -- sum(tr.amounttaxes_eur) as amounttaxes_eur,
# MAGIC   -- sum(tr.amounttaxes_usd) as amounttaxes_usd 
# MAGIC from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions_curr_release tr 
# MAGIC left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader_curr_release tr_h on tr.transactionid = tr_h.transactionid 
# MAGIC -- left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.poireferentiel poi on tr_h.poicodentt = poi.poicodentt 
# MAGIC   -- where tr.date_comptable>='20250101'  --old 2024 data is corrupted, so inlude only 2025 and above
# MAGIC group by tr.date_comptable 
# MAGIC ,tr_h.datesale, to_date(tr_h.datesale,'YYYY-MM-DD')
# MAGIC , tr.reference 
# MAGIC -- , poi.poicodesap;
# MAGIC
# MAGIC
# MAGIC
# MAGIC -- MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_curr_release_2 as trg
# MAGIC -- USING temp_transactions as src
# MAGIC -- ON 
# MAGIC --   trg.reference = src.reference
# MAGIC --   AND trg.poicodesap = src.poicodesap
# MAGIC --   -- AND trg.date_comptable = src.date_comptable
# MAGIC --   AND trg.datesale = src.datesale
# MAGIC
# MAGIC -- WHEN MATCHED THEN
# MAGIC --   UPDATE SET
# MAGIC --     trg.quantity = src.quantity,
# MAGIC --     trg.amounttaxes = src.amounttaxes,
# MAGIC --     trg.realsalesprice = src.realsalesprice
# MAGIC --     -- ,trg.realsalesprice_eur = src.realsalesprice_eur,
# MAGIC --     -- trg.realsalesprice_usd = src.realsalesprice_usd,
# MAGIC --     -- trg.amounttaxes_eur = src.amounttaxes_eur,
# MAGIC --     -- trg.amounttaxes_usd = src.amounttaxes_usd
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
# MAGIC --     -- ,realsalesprice_eur,
# MAGIC --     -- realsalesprice_usd,
# MAGIC --     -- amounttaxes_eur,
# MAGIC --     -- amounttaxes_usd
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
# MAGIC --     -- ,src.realsalesprice_eur,
# MAGIC --     -- src.realsalesprice_usd,
# MAGIC --     -- src.amounttaxes_eur,
# MAGIC --     -- src.amounttaxes_usd
# MAGIC --   );
# MAGIC
# MAGIC
# MAGIC -- 3532370
# MAGIC -- 95773204
# MAGIC -- 95772869
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from temp_transactions

# COMMAND ----------

# MAGIC
# MAGIC %sql
# MAGIC WITH deduped_source AS (
# MAGIC   SELECT *, ROW_NUMBER() OVER (PARTITION BY reference,poicodesap,datesale,quantity,realsalesprice ORDER BY datesale) AS rn
# MAGIC   FROM temp_transactions_org
# MAGIC )
# MAGIC SELECT * FROM deduped_source 
# MAGIC where 
# MAGIC reference='002337' and poicodesap='MA111S2313' and datesale= to_timestamp('2025-10-04T16:59:30.000+00:00')
# MAGIC -- and 
# MAGIC -- rn=2 
# MAGIC group by all
# MAGIC -- 
# MAGIC -- and
# MAGIC -- rn=2
# MAGIC  

# COMMAND ----------

# MAGIC %sql
# MAGIC WITH deduped_source_2 AS (
# MAGIC   SELECT *, ROW_NUMBER() OVER (PARTITION BY reference,poicodesap,datesale ORDER BY datesale) AS rn
# MAGIC   FROM temp_transactions
# MAGIC )
# MAGIC SELECT * FROM deduped_source_2 where rn = 2

# COMMAND ----------

# MAGIC %sql
# MAGIC -- DROP TABLE xxxxnew_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_curr_release_2
# MAGIC -- CREATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_curr_release_2
# MAGIC -- AS
# MAGIC -- SELECT *
# MAGIC -- FROM new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions;

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from temp_transactions_cur
# MAGIC union all
# MAGIC select count(*) from new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.poireferentiel where referance='004211'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC     reference
# MAGIC   ,poicodesap
# MAGIC   ,datesale
# MAGIC   
# MAGIC   ,COUNT(*) AS cnt
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions
# MAGIC GROUP BY 1,2,3
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions  
# MAGIC -- where reference='004211'
# MAGIC -- and 	poicodesap='CM111S2426'
# MAGIC -- and datesale=TIMESTAMP('2025-05-12T15:34:38.000+00:00');
# MAGIC where reference = '004211'  and poicodesap='CM111S2426' and datesale=timestamp('2025-05-12T14:56:50.000+00:00')

# COMMAND ----------

# DBTITLE 1,debug
# MAGIC %sql
# MAGIC
# MAGIC SELECT reference, poicodesap, datesale, COUNT(*) AS cnt
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions 
# MAGIC -- where reference = '004211'  and poicodesap='CM111S2426' and datesale=timestamp('2025-05-12T14:56:50.000+00:00')
# MAGIC GROUP BY reference, poicodesap, datesale
# MAGIC HAVING COUNT(*) > 1;

# COMMAND ----------

# DBTITLE 1,debug
# MAGIC %sql
# MAGIC with data as(SELECT 
# MAGIC     reference,
# MAGIC     poicodesap,
# MAGIC     datesale,
# MAGIC     COUNT(*) AS row_count
# MAGIC FROM temp_transactions
# MAGIC -- WHERE poicodesap = 'CM111S2213'
# MAGIC --   AND reference = '004212'
# MAGIC --   AND  to_date(datesale,'YYYY-MM-DD') = '2025-06-13' 
# MAGIC   -- AND COUNT(*) > 1
# MAGIC GROUP BY reference, poicodesap, datesale
# MAGIC ORDER BY row_count DESC)
# MAGIC select * from data;

# COMMAND ----------

# DBTITLE 1,debug
# MAGIC %sql
# MAGIC SELECT 
# MAGIC
# MAGIC     reference,
# MAGIC     poicodesap,
# MAGIC     datesale,
# MAGIC     COUNT(*) AS dup_count,
# MAGIC     COLLECT_SET(datesale) AS comptable_values
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions
# MAGIC -- where poicodesap='KH111S0073'
# MAGIC GROUP BY reference, poicodesap, datesale
# MAGIC HAVING COUNT(*) > 1;
# MAGIC -- ORDER BY dup_count DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions where reference='004211'

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_curr_release where reference='004211'

# COMMAND ----------

# DBTITLE 1,Gold Transactions View
# MAGIC %sql
# MAGIC --  DROP VIEW IF EXISTS new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_view_curr_release;
# MAGIC -- CREATE VIEW new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_view_curr_release
# MAGIC -- AS 
# MAGIC -- select tr.date_comptable,
# MAGIC --   tr_h.datesale, 
# MAGIC --   to_date(tr_h.datesale,'YYYY-MM-DD') as sales_date,
# MAGIC --   tr.transactionid, 
# MAGIC --   tr.reference, 
# MAGIC --   sum(quantity) as quantity, 
# MAGIC --   sum(amounttaxes) as amounttaxes, 
# MAGIC --   sum(realsalesprice) as realsalesprice, 
# MAGIC --   sum(tr.realsalesprice_eur) as realsalesprice_eur,
# MAGIC --   sum(tr.realsalesprice_usd) as realsalesprice_usd,
# MAGIC --   sum(tr.amounttaxes_eur) as amounttaxes_eur,
# MAGIC --   sum(tr.amounttaxes_usd) as amounttaxes_usd,
# MAGIC --   poi.poicodesap 
# MAGIC -- from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions_curr_release tr 
# MAGIC -- left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader_curr_release tr_h on tr.transactionid = tr_h.transactionid
# MAGIC -- left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.poireferentiel poi on tr_h.poicodentt = poi.poicodentt 
# MAGIC -- where tr.date_comptable>='20250101'
# MAGIC -- group by tr.date_comptable , tr_h.datesale, to_date(tr_h.datesale,'YYYY-MM-DD'), tr.reference , poi.poicodesap, tr.transactionid;
# MAGIC

# COMMAND ----------

# DBTITLE 1,facts for currency and actual tables
# MAGIC %sql
# MAGIC SELECT 
# MAGIC   'silver.transactions_curr_release' AS table_name,
# MAGIC   COUNT(*) AS row_count
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions_curr_release
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 
# MAGIC   'silver.transactions' AS table_name,
# MAGIC   COUNT(*) AS row_count
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 
# MAGIC   'silver.transactionheader_curr_release' AS table_name,
# MAGIC   COUNT(*) AS row_count
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader_curr_release
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 
# MAGIC   'silver.transactionheade' AS table_name,
# MAGIC   COUNT(*) AS row_count
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader
# MAGIC
# MAGIC UNION ALL
# MAGIC SELECT 
# MAGIC   'silver.promotionsale_curr_release' AS table_name,
# MAGIC   COUNT(*) AS row_count
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.promotionsale_curr_release
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 
# MAGIC   'silver.promotionsale' AS table_name,
# MAGIC   COUNT(*) AS row_count
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.promotionsale
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 
# MAGIC   'silver.transactionpayment_curr_release' AS table_name,
# MAGIC   COUNT(*) AS row_count
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionpayment_curr_release
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 
# MAGIC   'silver.transactionpayment' AS table_name,
# MAGIC   COUNT(*) AS row_count
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionpayment

# COMMAND ----------

# MAGIC %sql
# MAGIC --  drop table xxxnew_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_curr_release;
# MAGIC CREATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_curr_release
# MAGIC USING DELTA
# MAGIC AS
# MAGIC SELECT *
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions;