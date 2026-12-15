# Databricks notebook source
# MAGIC %sql
# MAGIC use catalog new_mobilities_and_marketing;
# MAGIC create schema if not exists ba_retaildatahub__p__silver;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__p__silver.article
# MAGIC (
# MAGIC   reference VARCHAR(30) NOT NULL,
# MAGIC   barcode VARCHAR(25),
# MAGIC   subfamilycode VARCHAR(25),
# MAGIC   subfamily VARCHAR(150),
# MAGIC   articlelabel VARCHAR(100),
# MAGIC   consignment BOOLEAN,
# MAGIC   poicodesap VARCHAR(10),
# MAGIC   islocal BOOLEAN,
# MAGIC   country_code VARCHAR(10),
# MAGIC   date_comptable int,
# MAGIC   date_creation TIMESTAMP,
# MAGIC   date_modification TIMESTAMP
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__p__silver.cashier
# MAGIC (
# MAGIC   cashierid VARCHAR(20) NOT NULL,
# MAGIC   cashiername VARCHAR(60),
# MAGIC   poicodesap VARCHAR(10),
# MAGIC   country_code VARCHAR(10),
# MAGIC   date_comptable int,
# MAGIC   date_creation TIMESTAMP,
# MAGIC   date_modification TIMESTAMP
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__p__silver.poireferentiel
# MAGIC (
# MAGIC   poicodentt VARCHAR(10) NOT NULL,
# MAGIC   poicodesap VARCHAR(10),
# MAGIC   country_code VARCHAR(10),
# MAGIC   date_comptable int,
# MAGIC   date_creation TIMESTAMP,
# MAGIC   date_modification TIMESTAMP
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__p__silver.promotionsale
# MAGIC (
# MAGIC   promotionsaleid VARCHAR(10) NOT NULL,
# MAGIC   transactionid VARCHAR(20),
# MAGIC   transactionlinenumber VARCHAR(3),
# MAGIC   reference VARCHAR(30),
# MAGIC   promotionname VARCHAR(256),
# MAGIC   totaldiscountedamount NUMERIC(15,4),
# MAGIC   unitarypricetax NUMERIC(15,4),
# MAGIC   numberproductsimpactes NUMERIC(24,0),
# MAGIC   country_code VARCHAR(10),
# MAGIC   date_comptable int,
# MAGIC   date_creation TIMESTAMP,
# MAGIC   date_modification TIMESTAMP
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__p__silver.transactions
# MAGIC (
# MAGIC   transactionid VARCHAR(20) NOT NULL,
# MAGIC   transactionlinenumber VARCHAR(3),
# MAGIC   reference VARCHAR(30),
# MAGIC   quantity NUMERIC(38,2),
# MAGIC   saleprice NUMERIC(15,4),
# MAGIC   taxablebase NUMERIC(15,4),
# MAGIC   discount NUMERIC(24),
# MAGIC   amountdiscount NUMERIC(15,4),
# MAGIC   purchansingcostitem NUMERIC(15,4),
# MAGIC   weightedaveragecost NUMERIC(15,4),
# MAGIC   tax NUMERIC(24),
# MAGIC   amounttaxes NUMERIC(15,4),
# MAGIC   salesamount NUMERIC(15,4),
# MAGIC   realsalesprice NUMERIC(15,4),
# MAGIC   loyalty VARCHAR(50),
# MAGIC   loyaltybenefitamount NUMERIC(15,4),
# MAGIC   loyaltycustomerid VARCHAR(10),
# MAGIC   manualdiscountapplied BOOLEAN,
# MAGIC   promotionapplied BOOLEAN,
# MAGIC   country_code VARCHAR(10),
# MAGIC   date_comptable int,
# MAGIC   date_creation TIMESTAMP,
# MAGIC   date_modification TIMESTAMP
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__p__silver.transactionheader
# MAGIC (
# MAGIC   transactionid VARCHAR(20) NOT NULL,
# MAGIC   cashierid VARCHAR(20),
# MAGIC   poicodentt VARCHAR(20),
# MAGIC   posid VARCHAR(10),
# MAGIC   datesale TIMESTAMP,
# MAGIC   taxablebase NUMERIC(15,4),
# MAGIC   totaltax NUMERIC(15,4),
# MAGIC   subtotal NUMERIC(15,4),
# MAGIC   discountamount NUMERIC(15,4),
# MAGIC   totalamount NUMERIC(15,4),
# MAGIC   ispaid BOOLEAN,
# MAGIC   origintransactionid VARCHAR(20),
# MAGIC   typetransaction CHAR(1),
# MAGIC   country_code VARCHAR(10),
# MAGIC   date_comptable int,
# MAGIC   date_creation TIMESTAMP,
# MAGIC   date_modification TIMESTAMP
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__p__silver.transactionpayment
# MAGIC (
# MAGIC   paymentid VARCHAR(20) NOT NULL,
# MAGIC   transactionid VARCHAR(20),
# MAGIC   meanspaymentid VARCHAR(20),
# MAGIC   meanspaymentname VARCHAR(100),
# MAGIC   datepayment TIMESTAMP,
# MAGIC   amount NUMERIC(15,4),
# MAGIC   country_code VARCHAR(10),
# MAGIC   date_comptable int,
# MAGIC   date_creation TIMESTAMP,
# MAGIC   date_modification TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__p__silver.segmentation
# MAGIC (
# MAGIC   categorycode VARCHAR(1),
# MAGIC   categoryenglishlabel VARCHAR(20),
# MAGIC   categoryfrenchlabel VARCHAR(30),
# MAGIC   familycode VARCHAR(3),
# MAGIC   familyenglishlabel VARCHAR(30),
# MAGIC   familyfrenchlabel VARCHAR(30),
# MAGIC   subfamilycode VARCHAR(5),
# MAGIC   subfamilyenglishlabel VARCHAR(50),
# MAGIC   subfamilyfrenchlabel VARCHAR(50),
# MAGIC   date_creation TIMESTAMP,
# MAGIC   date_modification TIMESTAMP
# MAGIC );

# COMMAND ----------

# MAGIC %sql 
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__p__silver.stationdata
# MAGIC (
# MAGIC   sapcode VARCHAR(20) NOT NULL,
# MAGIC   affiliate VARCHAR(50),
# MAGIC   zone VARCHAR(4),
# MAGIC   territorymanager VARCHAR(50),
# MAGIC   subzone VARCHAR(3),
# MAGIC   managementmode VARCHAR(50),
# MAGIC   site VARCHAR(200),
# MAGIC   latitude VARCHAR(20),
# MAGIC   longitude VARCHAR(20),
# MAGIC   date_creation TIMESTAMP,
# MAGIC   date_modification TIMESTAMP
# MAGIC )
