# Databricks notebook source
# DBTITLE 1,currency tables
# MAGIC %sql
# MAGIC -- #1. create the currency table with its data
# MAGIC -- CREATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency (
# MAGIC --   Country_Name string,
# MAGIC --   Currency_Code string,
# MAGIC --   Currency_Name string,
# MAGIC --   Currency_Symbol string,
# MAGIC --   Country_Code string
# MAGIC -- );
# MAGIC
# MAGIC -- --#2.Insert the data into the country_currency table
# MAGIC
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Angola', 'AOA', 'Angolan Kwanza', 'Kz', 'AO');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Cambodia', 'KHR', 'Cambodian Riel', '៛', 'KH');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Cameroon', 'CFA', 'Central African CFA Franc', 'CFA', 'CM');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Caraibes', 'XCD', 'East Caribbean Dollar', '$', MQ);
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Congo', 'CDF', 'Congolese Franc', 'FC', 'CG');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Democratic Republic of Congo', 'CDF', 'Congolese Franc', 'FC', 'CD');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Dominican Republic', 'DOP', 'Dominican Peso', 'RD$', 'DO');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Equatorial Gui.', 'GNF', 'Guinean Franc', 'Fr', 'GQ');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Eswatini', 'SZL', 'Swazi Lilangeni', 'L', 'SZ');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Fiji', 'FJD', 'Fijian Dollar', '$', 'FJ');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Gabon', 'CFA', 'Central African CFA Franc', 'CFA', 'GA');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Guinea Conakry', 'GNF', 'Guinean Franc', 'Fr', 'GN');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Ivory Coast', 'XOF', 'West African CFA Franc', 'CFA', 'CI');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Jamaica', 'JMD', 'Jamaican Dollar', 'J$', 'JM');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Kenya', 'KES', 'Kenyan Shilling', 'KSh', 'KE');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Lebanon', 'LBP', 'Lebanese Pound', 'LB£', 'LB');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Madagascar', 'MGA', 'Malagasy Ariary', 'MGA', 'MG');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Malawi', 'MWK', 'Malawian Kwacha', 'MK', 'MW');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Mauritius', 'MUR', 'Mauritian Rupee', '₨', 'MU');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Mayotte', 'MGA', 'Malagasy Ariary', 'MGA', 'YT');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Morocco', 'MAD', 'Moroccan Dirham', 'MAD', 'MA');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Mozambique', 'MZN', 'Mozambican Metical', 'MT', 'MZ');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('N. Caledonia', 'XPF', 'CFP Franc', 'XPF', 'NC');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Namibia', 'NAD', 'Namibian Dollar', 'N$', 'NA');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Nigeria', 'NGN', 'Nigerian Naira', '₦', 'NG');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Puerto Rico', 'USD', 'US Dollar', '$', 'PR');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Réunion', 'EUR', 'Euro', '€', 'RE');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Senegal', 'XOF', 'West African CFA Franc', 'CFA', 'SN');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('South Africa', 'ZAR', 'South African Rand', 'R', 'ZA');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Tanzania', 'TZS', 'Tanzanian Shilling', 'Sh', 'TZ');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Togo', 'XOF', 'West African CFA Franc', 'CFA', 'TG');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Tunisia', 'TND', 'Tunisian Dinar', 'DT', 'TN');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Uganda', 'UGX', 'Ugandan Shilling', 'Sh', 'UG');
# MAGIC -- INSERT INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency VALUES ('Zambia', 'ZMW', 'Zambian Kwacha', 'ZK', 'ZM');
# MAGIC -- -- #spark.sql("select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency_n").count()
# MAGIC -- select count(*) from new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency;

# COMMAND ----------

# DBTITLE 1,drop tables
# MAGIC %sql
# MAGIC -- drop table xxxnew_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency;
# MAGIC -- select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency
# MAGIC
# MAGIC -- drop table new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader_curr_release;
# MAGIC
# MAGIC -- drop table new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions_curr_release;
# MAGIC
# MAGIC -- drop table new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionpayment_curr_release;
# MAGIC
# MAGIC -- drop table new_mobilities_and_marketing.ba_retaildatahub__a__silver.promotionsale_curr_release;
# MAGIC
# MAGIC -- drop table new_mobilities_and_marketing.ba_retaildatahub__a__gold.transactions_curr_release;

# COMMAND ----------

# DBTITLE 1,It required only for clone table copy tables.
# MAGIC %sql
# MAGIC CREATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader_curr_release
# MAGIC USING DELTA
# MAGIC AS
# MAGIC SELECT *
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader;
# MAGIC
# MAGIC
# MAGIC CREATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions_curr_release
# MAGIC USING DELTA
# MAGIC AS
# MAGIC SELECT *
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions;
# MAGIC
# MAGIC -- CREATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionpayment_curr_release
# MAGIC --USING DELTA
# MAGIC --AS
# MAGIC --SELECT *
# MAGIC --FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionpayment limit 10;
# MAGIC
# MAGIC CREATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__silver.promotionsale_curr_release
# MAGIC USING DELTA
# MAGIC AS
# MAGIC SELECT *
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.promotionsale;
# MAGIC
# MAGIC
# MAGIC CREATE TABLE  new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionpayment_curr_release
# MAGIC SELECT paymentid,
# MAGIC        transactionid,
# MAGIC        country_code,
# MAGIC        meanspaymentid,
# MAGIC        meanspaymentname,
# MAGIC        datepayment,
# MAGIC        amount,
# MAGIC        date_creation,
# MAGIC        date_comptable,
# MAGIC        date_modification
# MAGIC FROM (
# MAGIC     SELECT t.*,
# MAGIC            ROW_NUMBER() OVER (
# MAGIC                PARTITION BY paymentid, transactionid, country_code
# MAGIC                ORDER BY date_modification DESC
# MAGIC            ) AS rn
# MAGIC     FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionpayment t
# MAGIC ) dedup
# MAGIC WHERE rn = 1;

# COMMAND ----------

# DBTITLE 1,Alter-silver-TransactionHeader
# MAGIC %sql
# MAGIC -- --Add the columns (without defaults)
# MAGIC ALTER TABLE new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader_curr_release
# MAGIC ADD COLUMNS (
# MAGIC     totalamount_eur DECIMAL(18,4),
# MAGIC     totalamount_usd DECIMAL(18,4),
# MAGIC     taxablebase_eur DECIMAL(18,4),
# MAGIC     taxablebase_usd DECIMAL(18,4),
# MAGIC     totaltax_eur DECIMAL(18,4),
# MAGIC     totaltax_usd DECIMAL(18,4),
# MAGIC     subtotal_eur DECIMAL(18,4),
# MAGIC     subtotal_usd DECIMAL(18,4),
# MAGIC     discountamount_eur DECIMAL(18,4),
# MAGIC     discountamount_usd DECIMAL(18,4),
# MAGIC     currency_code STRING
# MAGIC );
# MAGIC

# COMMAND ----------

# DBTITLE 1,Final-Alter-transactions
# MAGIC %sql
# MAGIC
# MAGIC
# MAGIC ALTER TABLE new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions_curr_release
# MAGIC ADD COLUMNS (
# MAGIC     saleprice_eur DECIMAL(18,4),
# MAGIC     saleprice_usd DECIMAL(18,4),
# MAGIC     taxablebase_eur DECIMAL(18,4),
# MAGIC     taxablebase_usd DECIMAL(18,4),
# MAGIC     discount_eur DECIMAL(18,4),
# MAGIC     discount_usd DECIMAL(18,4),
# MAGIC     amountdiscount_eur DECIMAL(18,4),
# MAGIC     amountdiscount_usd DECIMAL(18,4),
# MAGIC     purchansingcostitem_eur DECIMAL(18,4),
# MAGIC     purchansingcostitem_usd DECIMAL(18,4),
# MAGIC     weightedaveragecost_eur DECIMAL(18,4),
# MAGIC     weightedaveragecost_usd DECIMAL(18,4),
# MAGIC     tax_eur DECIMAL(18,4),
# MAGIC     tax_usd DECIMAL(18,4),
# MAGIC     amounttaxes_eur DECIMAL(18,4),
# MAGIC     amounttaxes_usd DECIMAL(18,4),
# MAGIC     salesamount_eur DECIMAL(18,4),
# MAGIC     salesamount_usd DECIMAL(18,4),
# MAGIC     realsalesprice_eur DECIMAL(18,4),
# MAGIC     realsalesprice_usd DECIMAL(18,4),
# MAGIC     currency_code STRING
# MAGIC );
# MAGIC

# COMMAND ----------

# DBTITLE 1,Final-Alter-transactionpayment
# MAGIC %sql 
# MAGIC
# MAGIC ALTER TABLE  new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionpayment_curr_release
# MAGIC ADD COLUMNS (
# MAGIC     amount_eur DECIMAL(18,4),
# MAGIC     amount_usd DECIMAL(18,4),
# MAGIC     currency_code STRING
# MAGIC );
# MAGIC

# COMMAND ----------

# DBTITLE 1,Final-Alter-promotionsale
# MAGIC %sql
# MAGIC -- -- -- --Final-Alter-promotionsale
# MAGIC ALTER TABLE new_mobilities_and_marketing.ba_retaildatahub__a__silver.promotionsale_curr_release
# MAGIC ADD COLUMNS (
# MAGIC     totaldiscountedamount_eur DECIMAL(18,4),
# MAGIC     totaldiscountedamount_usd DECIMAL(18,4),
# MAGIC     unitarypricetax_eur DECIMAL(18,4),
# MAGIC     unitarypricetax_usd DECIMAL(18,4),
# MAGIC     currency_code STRING
# MAGIC  );

# COMMAND ----------

# DBTITLE 1,only from transactionPayment
# MAGIC %sql 
# MAGIC --  -- -- only from transactionPayment
# MAGIC -- CREATE TABLE  new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionpayment_curr_release
# MAGIC -- SELECT paymentid,
# MAGIC --        transactionid,
# MAGIC --        country_code,
# MAGIC --        meanspaymentid,
# MAGIC --        meanspaymentname,
# MAGIC --        datepayment,
# MAGIC --        amount,
# MAGIC --        date_comptable,
# MAGIC --        date_modification
# MAGIC -- FROM (
# MAGIC --     SELECT t.*,
# MAGIC --            ROW_NUMBER() OVER (
# MAGIC --                PARTITION BY paymentid, transactionid, country_code
# MAGIC --                ORDER BY date_modification DESC
# MAGIC --            ) AS rn
# MAGIC --     FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionpayment t
# MAGIC -- ) dedup
# MAGIC -- WHERE rn = 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select count(*) from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader_curr_release where 
# MAGIC --     totalamount_eur is null or
# MAGIC --     totalamount_usd is null or 
# MAGIC --     taxablebase_eur is null or 
# MAGIC --     taxablebase_usd is null or 
# MAGIC --     totaltax_eur is null or 
# MAGIC --     totaltax_usd is null or 
# MAGIC --     subtotal_eur is null or 
# MAGIC --     subtotal_usd is null or 
# MAGIC --     discountamount_eur is null or 
# MAGIC --     discountamount_usd is null ;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select count(*) from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions_curr_release where 
# MAGIC --     saleprice_eur is null or 
# MAGIC --     saleprice_usd is null or 
# MAGIC --     taxablebase_eur is null or 
# MAGIC --     taxablebase_usd is null or 
# MAGIC --     discount_eur is null or 
# MAGIC --     discount_usd is null or 
# MAGIC --     amountdiscount_eur is null or 
# MAGIC --     amountdiscount_usd is null or 
# MAGIC --     purchansingcostitem_eur is null or 
# MAGIC --     purchansingcostitem_usd is null or 
# MAGIC --     weightedaveragecost_eur is null or 
# MAGIC --     weightedaveragecost_usd is null or 
# MAGIC --     tax_eur is null or 
# MAGIC --     tax_usd is null or 
# MAGIC --     amounttaxes_eur is null or 
# MAGIC --     amounttaxes_usd is null or 
# MAGIC --     salesamount_eur is null or 
# MAGIC --     salesamount_usd is null or 
# MAGIC --     realsalesprice_eur is null or 
# MAGIC --     realsalesprice_usd is null ;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select  count(*) from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionpayment_curr_release
# MAGIC -- where
# MAGIC --     amount_eur is null or
# MAGIC --     amount_usd is null;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select count(*) from new_mobilities_and_marketing.ba_retaildatahub__a__silver.promotionsale_curr_release
# MAGIC -- where 
# MAGIC --     totaldiscountedamount_eur is null or 
# MAGIC --     totaldiscountedamount_usd is null or 
# MAGIC --     unitarypricetax_eur is null or
# MAGIC --     unitarypricetax_usd is null ;

# COMMAND ----------

from pyspark.sql import SparkSession
spark = SparkSession.builder.getOrCreate()


schema1 = "new_mobilities_and_marketing.ba_retaildatahub__a__silver"
table1 = "promotionsale"

schema2 = "new_mobilities_and_marketing.ba_retaildatahub__a__bronze"
table2 = "promotionsale"


# df1 = spark.table(f"{schema1}.{table1}")
# df2 = spark.table(f"{schema2}.{table2}")
# cols1 = [(field.name, field.dataType.simpleString()) for field in df1.schema.fields]
# cols2 = [(field.name, field.dataType.simpleString()) for field in df2.schema.fields]
# schema_df1 = spark.createDataFrame(cols1, ["column_name", f"{table1}_datatype"])
# schema_df2 = spark.createDataFrame(cols2, ["column_name", f"{table2}_datatype"])

df1 = spark.sql(f"DESCRIBE {schema1}.{table1}")
df2 = spark.sql(f"DESCRIBE {schema2}.{table2}")

# === CLEAN AND RENAME COLUMNS ===
schema_df1 = (
    df1.selectExpr("col_name as column_name", "data_type as {}_datatype".format(table1))
    .filter("column_name != '' AND column_name IS NOT NULL")
)

schema_df2 = (
    df2.selectExpr("col_name as column_name", "data_type as {}_datatype".format(table2))
    .filter("column_name != '' AND column_name IS NOT NULL")
)


comparison_df = (
    schema_df1.join(schema_df2, on="column_name", how="full")
    .orderBy("column_name")
)


comparison_df.show(truncate=False)

# COMMAND ----------

# MAGIC %sql
# MAGIC describe extended new_mobilities_and_marketing.ba_retaildatahub__a__bronze.promotionsale

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader_curr_release

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader_curr_release t right join new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions_curr_release h on t.transactionid=h.transactionid where h.transactionid='00239VA01B250246501'
# MAGIC
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions_curr_release

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.currency_table where month='2025-10'
# MAGIC
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency

# COMMAND ----------

