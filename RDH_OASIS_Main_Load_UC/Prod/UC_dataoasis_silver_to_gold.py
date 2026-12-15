# Databricks notebook source
# DBTITLE 1,Truncate gold layer
# MAGIC %sql
# MAGIC -- Gold layer full refresh using INSERT OVERWRITE (atomic operation, no need for TRUNCATE)
# MAGIC -- This approach is faster than TRUNCATE + MERGE and avoids empty-table windows for Power BI DirectQuery

# COMMAND ----------

# DBTITLE 1,Load Gold Article
# MAGIC %sql
# MAGIC     
# MAGIC INSERT OVERWRITE new_mobilities_and_marketing.ba_retaildatahub__p__gold.article
# MAGIC SELECT
# MAGIC   reference,
# MAGIC   barcode,
# MAGIC   subfamilycode,
# MAGIC   subfamily,
# MAGIC   
# MAGIC   -- Keep source value exactly as received
# MAGIC   articlelabel AS original_articlelabel,
# MAGIC
# MAGIC     -- Standardized display label
# MAGIC   INITCAP(
# MAGIC       TRIM(
# MAGIC           REGEXP_REPLACE(
# MAGIC               LOWER(articlelabel),
# MAGIC                 '\\s+',
# MAGIC                 ' '
# MAGIC             )
# MAGIC         )
# MAGIC     ) AS articlelabel,
# MAGIC   consignment,
# MAGIC   poicodesap,
# MAGIC   islocal
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__p__silver.article
# MAGIC WHERE date_comptable >= '20250101';
# MAGIC

# COMMAND ----------

# DBTITLE 1,Load gold Cashier
# MAGIC %sql
# MAGIC     
# MAGIC INSERT OVERWRITE new_mobilities_and_marketing.ba_retaildatahub__p__gold.cashier
# MAGIC SELECT
# MAGIC   cashierid,
# MAGIC   cashiername,
# MAGIC   poicodesap
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__p__silver.cashier
# MAGIC WHERE date_comptable >= '20250101';

# COMMAND ----------

# DBTITLE 1,Load gold poireferential
# MAGIC %sql
# MAGIC     
# MAGIC INSERT OVERWRITE new_mobilities_and_marketing.ba_retaildatahub__p__gold.poireferentiel
# MAGIC SELECT
# MAGIC   poicodentt,
# MAGIC   poicodesap,
# MAGIC   dealer
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__p__silver.poireferentiel
# MAGIC WHERE date_comptable >= '20250101';

# COMMAND ----------

# DBTITLE 1,Gold Transactions
# MAGIC %sql
# MAGIC     
# MAGIC INSERT OVERWRITE new_mobilities_and_marketing.ba_retaildatahub__p__gold.transactions
# MAGIC SELECT
# MAGIC   tr.reference,
# MAGIC   SUM(tr.quantity) AS quantity,
# MAGIC   SUM(tr.amounttaxes) AS amounttaxes,
# MAGIC   SUM(tr.realsalesprice) AS realsalesprice,
# MAGIC   poi.poicodesap,
# MAGIC   tr.date_comptable,
# MAGIC   tr_h.datesale,
# MAGIC   TO_DATE(tr_h.datesale, 'yyyy-MM-dd') AS sales_date,
# MAGIC   tr_h.poicodentt
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__p__silver.transactions tr
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__p__silver.transactionheader tr_h 
# MAGIC   ON tr.transactionid = tr_h.transactionid
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__p__silver.poireferentiel poi 
# MAGIC   ON tr_h.poicodentt = poi.poicodentt
# MAGIC WHERE tr.date_comptable >= '20250101'  --old 2024 data is corrupted, so include only 2025 and above
# MAGIC GROUP BY tr.date_comptable, tr_h.datesale, TO_DATE(tr_h.datesale, 'yyyy-MM-dd'), tr.reference,tr_h.poicodentt,poi.poicodesap;
# MAGIC

# COMMAND ----------

# DBTITLE 1,Gold Transactions View
# MAGIC %sql
# MAGIC     
# MAGIC -- Materialized as a table instead of a VIEW for Power BI DirectQuery performance
# MAGIC -- The VIEW was re-executing the 3-table join on every Power BI query
# MAGIC CREATE TABLE IF NOT EXISTS new_mobilities_and_marketing.ba_retaildatahub__p__gold.transactions_view_mat (
# MAGIC   date_comptable INT,
# MAGIC   datesale TIMESTAMP,
# MAGIC   sales_date DATE,
# MAGIC   transactionid STRING,
# MAGIC   reference VARCHAR(30),
# MAGIC   quantity DECIMAL(38,2),
# MAGIC   amounttaxes DECIMAL(15,4),
# MAGIC   realsalesprice DECIMAL(15,4),
# MAGIC   poicodesap VARCHAR(10),
# MAGIC   poicodentt VARCHAR(10)
# MAGIC )
# MAGIC USING DELTA;
# MAGIC
# MAGIC INSERT OVERWRITE new_mobilities_and_marketing.ba_retaildatahub__p__gold.transactions_view_mat
# MAGIC SELECT
# MAGIC   tr.date_comptable,
# MAGIC   tr_h.datesale,
# MAGIC   TO_DATE(tr_h.datesale, 'yyyy-MM-dd') AS sales_date,
# MAGIC   tr.transactionid,
# MAGIC   tr.reference,
# MAGIC   SUM(tr.quantity) AS quantity,
# MAGIC   SUM(tr.amounttaxes) AS amounttaxes,
# MAGIC   SUM(tr.realsalesprice) AS realsalesprice,
# MAGIC   poi.poicodesap,
# MAGIC   tr_h.poicodentt  
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__p__silver.transactions tr
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__p__silver.transactionheader tr_h 
# MAGIC   ON tr.transactionid = tr_h.transactionid
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__p__silver.poireferentiel poi 
# MAGIC   ON tr_h.poicodentt = poi.poicodentt
# MAGIC WHERE tr.date_comptable >= '20250101'
# MAGIC GROUP BY tr.date_comptable, tr_h.datesale, TO_DATE(tr_h.datesale, 'yyyy-MM-dd'), tr.reference, poi.poicodesap,tr_h.poicodentt,tr.transactionid;
# MAGIC
# MAGIC -- Re-create the view pointing to the materialized table (backward-compatible for existing Power BI reports)
# MAGIC CREATE OR REPLACE VIEW new_mobilities_and_marketing.ba_retaildatahub__p__gold.transactions_view
# MAGIC AS SELECT * FROM new_mobilities_and_marketing.ba_retaildatahub__p__gold.transactions_view_mat;
# MAGIC
# MAGIC GRANT SELECT ON VIEW new_mobilities_and_marketing.ba_retaildatahub__p__gold.transactions_view
# MAGIC TO `schema__app__ba_retaildatahub__users__schema__app__ba_retaildatahub__users__p_ba_retaildatahub__p__gold_func_custom`;

# COMMAND ----------

# DBTITLE 1,Update Gold Calendar
# MAGIC %sql
# MAGIC --Update Current Month column 
# MAGIC UPDATE new_mobilities_and_marketing.ba_retaildatahub__p__gold.calendar SET currentmonth = LEFT(datecomptable,6);
# MAGIC
# MAGIC UPDATE new_mobilities_and_marketing.ba_retaildatahub__p__gold.calendar SET  currentmonth ='Current Month'
# MAGIC WHERE calendar.currentmonth = date_format(GETDATE(), 'yyyyMM');
# MAGIC --Update Current day column 
# MAGIC Update new_mobilities_and_marketing.ba_retaildatahub__p__gold.calendar set currentday = calendar.date;
# MAGIC
# MAGIC Update new_mobilities_and_marketing.ba_retaildatahub__p__gold.calendar set  currentday ='AUJOURDHUI'
# MAGIC where datecomptable = date_format(GETDATE(), 'yyyyMMdd');
# MAGIC
# MAGIC Update new_mobilities_and_marketing.ba_retaildatahub__p__gold.calendar set  currentday ='HIER'
# MAGIC where datecomptable = date_format(GETDATE()- INTERVAL 1 DAY, 'yyyyMMdd'); 
# MAGIC
# MAGIC Update new_mobilities_and_marketing.ba_retaildatahub__p__gold.calendar set  currentday ='AVANT-HIER'
# MAGIC where datecomptable = date_format(GETDATE()- INTERVAL 2 DAY, 'yyyyMMdd');

# COMMAND ----------

# DBTITLE 1,OPTIMIZE and ZORDER gold tables
# MAGIC     
# MAGIC %sql
# MAGIC -- OPTIMIZE compacts small files; ZORDER co-locates data by frequently filtered columns
# MAGIC -- This dramatically improves Power BI DirectQuery read performance
# MAGIC
# MAGIC OPTIMIZE new_mobilities_and_marketing.ba_retaildatahub__p__gold.article
# MAGIC ZORDER BY (poicodesap, reference);
# MAGIC
# MAGIC OPTIMIZE new_mobilities_and_marketing.ba_retaildatahub__p__gold.cashier
# MAGIC ZORDER BY (poicodesap);
# MAGIC
# MAGIC OPTIMIZE new_mobilities_and_marketing.ba_retaildatahub__p__gold.poireferentiel
# MAGIC ZORDER BY (poicodesap);
# MAGIC
# MAGIC OPTIMIZE new_mobilities_and_marketing.ba_retaildatahub__p__gold.transactions
# MAGIC ZORDER BY (poicodesap, datesale, reference);
# MAGIC
# MAGIC OPTIMIZE new_mobilities_and_marketing.ba_retaildatahub__p__gold.transactions_view_mat
# MAGIC ZORDER BY (poicodesap, datesale, reference);

# COMMAND ----------

# DBTITLE 1,Compute table statistics
# MAGIC %sql
# MAGIC     
# MAGIC -- Compute table statistics for the query optimizer (improves join and filter planning)
# MAGIC ANALYZE TABLE new_mobilities_and_marketing.ba_retaildatahub__p__gold.article COMPUTE STATISTICS FOR ALL COLUMNS;
# MAGIC ANALYZE TABLE new_mobilities_and_marketing.ba_retaildatahub__p__gold.cashier COMPUTE STATISTICS FOR ALL COLUMNS;
# MAGIC ANALYZE TABLE new_mobilities_and_marketing.ba_retaildatahub__p__gold.poireferentiel COMPUTE STATISTICS FOR ALL COLUMNS;
# MAGIC ANALYZE TABLE new_mobilities_and_marketing.ba_retaildatahub__p__gold.transactions COMPUTE STATISTICS FOR ALL COLUMNS;
# MAGIC ANALYZE TABLE new_mobilities_and_marketing.ba_retaildatahub__p__gold.transactions_view_mat COMPUTE STATISTICS FOR ALL COLUMNS;
# MAGIC ANALYZE TABLE new_mobilities_and_marketing.ba_retaildatahub__p__gold.calendar COMPUTE STATISTICS FOR ALL COLUMNS;
