# Databricks notebook source
# MAGIC %sql
# MAGIC use catalog new_mobilities_and_marketing;
# MAGIC create schema if not exists ba_retaildatahub__a__bronze;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__a__bronze.article
# MAGIC (
# MAGIC   reference VARCHAR(30),
# MAGIC   barcode VARCHAR(25),
# MAGIC   subfamilycode VARCHAR(25),
# MAGIC   subfamily VARCHAR(150),
# MAGIC   articlelabel VARCHAR(100),
# MAGIC   consignment VARCHAR(5),
# MAGIC   poicodesap VARCHAR(10),
# MAGIC   islocal VARCHAR(5),
# MAGIC   country_code VARCHAR(10),
# MAGIC   date_comptable VARCHAR(8)
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__a__bronze.cashier
# MAGIC (
# MAGIC   cashierid VARCHAR(50),
# MAGIC   cashiername VARCHAR(60),
# MAGIC   poicodesap VARCHAR(10),
# MAGIC   country_code VARCHAR(10),
# MAGIC   date_comptable VARCHAR(8)
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__a__bronze.poireferentiel
# MAGIC (
# MAGIC   poicodentt VARCHAR(10),
# MAGIC   poicodesap VARCHAR(10),
# MAGIC   country_code VARCHAR(10),
# MAGIC   date_comptable VARCHAR(8)
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__a__bronze.promotionsale
# MAGIC (
# MAGIC   promotionsaleid VARCHAR(10),
# MAGIC   transactionid VARCHAR(20),
# MAGIC   transactionlinenumber VARCHAR(3),
# MAGIC   reference VARCHAR(30),
# MAGIC   promotionname VARCHAR(256),
# MAGIC   totaldiscountedamount FLOAT,
# MAGIC   unitarypricetax FLOAT,
# MAGIC   numberproductsimpactes FLOAT,
# MAGIC   country_code VARCHAR(10),
# MAGIC   date_comptable VARCHAR(8)
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__a__bronze.transactions
# MAGIC (
# MAGIC   transactionid VARCHAR(20),
# MAGIC   transactionlinenumber VARCHAR(3),
# MAGIC   reference VARCHAR(30),
# MAGIC   quantity VARCHAR(50),
# MAGIC   --quantity NUMERIC(38,2), 
# MAGIC   saleprice FLOAT,
# MAGIC   taxablebase FLOAT,
# MAGIC   discount FLOAT , 
# MAGIC   amountdiscount FLOAT,
# MAGIC   purchansingcostitem FLOAT,
# MAGIC   weightedaveragecost FLOAT,
# MAGIC   tax FLOAT , 
# MAGIC   amounttaxes FLOAT,
# MAGIC   salesamount FLOAT,
# MAGIC   realsalesprice FLOAT,
# MAGIC   loyalty VARCHAR(50),
# MAGIC   loyaltybenefitamount FLOAT,
# MAGIC   loyaltycustomerid VARCHAR(10),
# MAGIC   manualdiscountapplied VARCHAR(5),
# MAGIC   promotionapplied VARCHAR(5),
# MAGIC   country_code VARCHAR(10),
# MAGIC   date_comptable VARCHAR(8)
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__a__bronze.transactionheader
# MAGIC (
# MAGIC   transactionid VARCHAR(20),
# MAGIC   cashierid VARCHAR(50),
# MAGIC   poicodentt VARCHAR(50),
# MAGIC   posid VARCHAR(10),
# MAGIC   --datesale TIMESTAMP,
# MAGIC   datesale VARCHAR(50),
# MAGIC   taxablebase FLOAT,
# MAGIC   totaltax FLOAT,
# MAGIC   subtotal FLOAT,
# MAGIC   discountamount FLOAT,
# MAGIC   totalamount FLOAT,
# MAGIC   ispaid VARCHAR(5),
# MAGIC   origintransactionid VARCHAR(20),
# MAGIC   typetransaction CHAR(1),
# MAGIC   country_code VARCHAR(10),
# MAGIC   date_comptable VARCHAR(8)
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__a__bronze.transactionpayment
# MAGIC (
# MAGIC   paymentid VARCHAR(20),
# MAGIC   transactionid VARCHAR(20),
# MAGIC   meanspaymentid VARCHAR(20),
# MAGIC   meanspaymentname VARCHAR(100),
# MAGIC   --datepayment DATE,
# MAGIC   datepayment VARCHAR(50),
# MAGIC   amount FLOAT,
# MAGIC   country_code VARCHAR(10),
# MAGIC   date_comptable VARCHAR(8)
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__bronze.stationdata
# MAGIC (
# MAGIC   sapcode STRING,
# MAGIC   affiliate STRING,
# MAGIC   territorymanager STRING,
# MAGIC   zone STRING,
# MAGIC   subzone STRING,
# MAGIC   managementmode STRING,
# MAGIC   site STRING,
# MAGIC   sitemail STRING,
# MAGIC   latitude STRING,
# MAGIC   longitude STRING,
# MAGIC   created_at STRING,
# MAGIC   modified_at STRING
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_stationdata
# MAGIC (
# MAGIC   sapcode STRING,
# MAGIC   affiliate STRING,
# MAGIC   territorymanager STRING,
# MAGIC   zone STRING,
# MAGIC   subzone STRING,
# MAGIC   managementmode STRING,
# MAGIC   site STRING,
# MAGIC   sitemail STRING,
# MAGIC   latitude STRING,
# MAGIC   longitude STRING,
# MAGIC   created_at STRING,
# MAGIC   modified_at STRING
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__a__bronze.segmentation
# MAGIC (
# MAGIC   categorycode STRING,
# MAGIC   categoryenglishlabel STRING,
# MAGIC   categoryfrenchlabel STRING,
# MAGIC   familycode STRING,
# MAGIC   familyenglishlabel STRING,
# MAGIC   familyfrenchlabel STRING,
# MAGIC   subfamilycode STRING,
# MAGIC   subfamilyenglishlabel STRING,
# MAGIC   subfamilyfrenchlabel STRING
# MAGIC );

# COMMAND ----------

# DBTITLE 1,Alter article poicodesap to STRING
# MAGIC %sql
# MAGIC -- This change is as per the business requirement process the article file without the poicodesap length constraint
# MAGIC ALTER TABLE ba_retaildatahub__a__bronze.article ALTER COLUMN poicodesap TYPE STRING;