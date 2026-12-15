# Databricks notebook source
# MAGIC %sql
# MAGIC use catalog new_mobilities_and_marketing;
# MAGIC create schema if not exists ba_retaildatahub__a__gold;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__a__gold.article
# MAGIC (
# MAGIC   reference VARCHAR(30) NOT NULL,
# MAGIC   barcode VARCHAR(25),
# MAGIC   subfamilycode VARCHAR(25),
# MAGIC   subfamily VARCHAR(150),
# MAGIC   original_articlelabel VARCHAR(100),
# MAGIC   articlelabel VARCHAR(100),
# MAGIC   consignment BOOLEAN,
# MAGIC   poicodesap VARCHAR(10),
# MAGIC   islocal BOOLEAN
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__a__gold.cashier
# MAGIC (
# MAGIC   cashierid VARCHAR(20) NOT NULL,
# MAGIC   cashiername VARCHAR(60),
# MAGIC   poicodesap VARCHAR(10)
# MAGIC );
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__a__gold.poireferentiel
# MAGIC (
# MAGIC   poicodentt VARCHAR(10) NOT NULL,
# MAGIC   poicodesap VARCHAR(10)
# MAGIC );
# MAGIC
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__a__gold.transactions
# MAGIC (
# MAGIC   reference VARCHAR(30),
# MAGIC   quantity NUMERIC(38,2),
# MAGIC   amounttaxes NUMERIC(15,4),
# MAGIC   realsalesprice NUMERIC(15,4),
# MAGIC   poicodesap VARCHAR(10),
# MAGIC   date_comptable int,
# MAGIC   datesale TIMESTAMP,
# MAGIC   sales_date DATE
# MAGIC );
# MAGIC
# MAGIC
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__a__gold.segmentation_produit
# MAGIC (
# MAGIC   categorycode VARCHAR(1),
# MAGIC   categoryenglishlabel VARCHAR(20),
# MAGIC   categoryfrenchlabel VARCHAR(30),
# MAGIC   familycode VARCHAR(3),
# MAGIC   familyenglishlabel VARCHAR(30),
# MAGIC   familyfrenchlabel VARCHAR(30),
# MAGIC   subfamilycode VARCHAR(5),
# MAGIC   subfamilyenglishlabel VARCHAR(50),
# MAGIC   subfamilyfrenchlabel VARCHAR(50)
# MAGIC );
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__a__gold.calendar
# MAGIC (
# MAGIC   datecomptable int,
# MAGIC   currentday VARCHAR(50),
# MAGIC   currentmonth VARCHAR(50)
# MAGIC );

# COMMAND ----------

# MAGIC %sql 
# MAGIC CREATE OR REPLACE TABLE ba_retaildatahub__a__gold.stationdata
# MAGIC (
# MAGIC   sapcode VARCHAR(20) NOT NULL,
# MAGIC   affiliate VARCHAR(50),
# MAGIC   zone VARCHAR(4),
# MAGIC   territorymanager VARCHAR(50),
# MAGIC   subzone VARCHAR(3),
# MAGIC   managementmode VARCHAR(50),
# MAGIC   site VARCHAR(200),
# MAGIC   sitemail VARCHAR(200),
# MAGIC   latitude VARCHAR(20),
# MAGIC   longitude VARCHAR(20)
# MAGIC );
# MAGIC