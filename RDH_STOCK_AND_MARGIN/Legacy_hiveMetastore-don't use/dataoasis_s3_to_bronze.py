# Databricks notebook source
# MAGIC %md
# MAGIC Import librairies

# COMMAND ----------

import pandas as pd
import datetime as dt
import time
import json
import boto3
import os
from pyspark.sql.functions import col, lit, to_timestamp, when
from pathlib import Path
from pyspark.sql import functions as F



# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, DateType, TimestampType, FloatType

# Create a Spark session
spark = SparkSession.builder.appName("csvSchema").getOrCreate()

# Function to create StructType for a given table structure
def create_struct_type(column_definitions):
    struct_fields = [StructField(name, data_type(), nullable) for name, data_type, nullable in column_definitions]
    return StructType(struct_fields)

# Define column definitions for each table
article_columns = [
    ("reference", StringType, False),
    ("barcode", StringType, True),
    ("subfamilycode",StringType,True),
    ("subfamily", StringType, True),
    ("articlelabel", StringType, True),
    ("consignment", StringType, True),
    ("islocal", StringType, True),
    ("poicodesap", StringType, True),
    ("country_code", StringType, True),
    ("date_comptable", IntegerType, True)
]

cashier_columns = [
    ("cashierid", StringType, False),
    ("cashiername", StringType, True),
    ("poicodesap", StringType, True),
    ("country_code", StringType, True),
    ("date_comptable", IntegerType, True)
]

poireferentiel_columns = [
    ("poicodentt", StringType, False),
    ("poicodesap", StringType, True),
    ("country_code", StringType, True),
    ("date_comptable", IntegerType, True)
]

promotionsale_columns = [
    ("promotionsaleid", StringType, False),
    ("transactionid", StringType, True),
    ("transactionlinenumber", StringType, True),
    ("promotionname", StringType, True),
    ("reference", StringType, True),
    ("totaldiscountedamount", FloatType, True),
    ("unitarypricetax", FloatType, True),
    ("numberproductsimpactes", FloatType, True),
    ("country_code", StringType, True),
    ("date_comptable", IntegerType, True)
]

transactions_columns = [
    ("transactionid", StringType, False),
    ("transactionlinenumber", StringType, False),
    ("reference", StringType, True),
    ("quantity", FloatType, True),
    ("saleprice", FloatType, True),
    ("taxablebase", FloatType, True),
    ("discount", FloatType, True),
    ("amountdiscount", FloatType, True),
    ("purchansingcostitem", FloatType, True),
    ("weightedaveragecost", FloatType, True),
    ("tax", FloatType, True),
    ("amounttaxes", FloatType, True),
    ("salesamount", FloatType, True),
    ("realsalesprice", FloatType, True),
    ("loyalty", StringType, True),
    ("loyaltybenefitamount", FloatType, True),
    ("loyaltycustomerid", StringType, True),
    ("manualdiscountapplied", StringType, True),
    ("promotionapplied", StringType, True),
    ("country_code", StringType, True),
    ("date_comptable", StringType, True)
]

transactionheader_columns = [
    ("transactionid", StringType, False),
    ("datesale", StringType, True),
    ("taxablebase", FloatType, True),
    ("totaltax", FloatType, True),
    ("subtotal", FloatType, True),
    ("discountamount", FloatType, True),
    ("totalamount", FloatType, True),
    ("ispaid", StringType, True),
    ("poicodentt", StringType, True),
    ("posid", StringType, True),
    ("cashierid", StringType, True),
    ("origintransactionid", StringType, True),
    ("typetransaction", StringType, True),
    ("country_code", StringType, True),
    ("date_comptable", StringType, True)    
]

transactionpayment_columns = [
    ("paymentid", StringType, False),
    ("transactionid", StringType, False),
    ("meanspaymentid", StringType, True),
    ("meanspaymentname", StringType, True),
    ("datepayment", StringType, True),
    ("amount", FloatType, True),
    ("country_code", StringType, True),
    ("date_comptable", StringType, True)
]

# Create StructTypes for each table
article_schema = create_struct_type(article_columns)
cashier_schema = create_struct_type(cashier_columns)
poireferentiel_schema = create_struct_type(poireferentiel_columns)
promotionsale_schema = create_struct_type(promotionsale_columns)
transactions_schema = create_struct_type(transactions_columns)
transactionheader_schema = create_struct_type(transactionheader_columns)
transactionpayment_schema = create_struct_type(transactionpayment_columns)


# COMMAND ----------

def f_mount_point(_mount_name : str, _mount_repository : str) -> str : 

    status = _mount_name + " already exists"

    if not any(mount.mountPoint == _mount_name for mount in dbutils.fs.mounts()):
        dbutils.fs.mount(
            _mount_repository,
            _mount_name,
            "sse-s3")
        status = _mount_name + " mounted"
    
    return print(status)


def get_meta_data(file_path):
    import os
    # Extract filename without extension
    file_name = os.path.splitext(os.path.basename(file_path))[0]
    # Split filename by underscore
    parts = file_name.split('_')
    # Extract table, country, and date_comptable directly
    table = parts[0].lower()
    country = parts[1]
    date_comptable = parts[2]
    
    # Check if there's an additional suffix (_01, _02, etc.)
    if len(parts) > 3 and parts[3].isdigit():
        # The suffix is present, so we ignore it and just extract the table, country, and date_comptable
        return table, country, date_comptable
    else:
        # No suffix, return the usual values
        return table, country, date_comptable


# COMMAND ----------

# MAGIC %md
# MAGIC Get environment variables

# COMMAND ----------

s3_bucket_name = os.getenv('s3_bucket')
path = os.getenv('path')

# COMMAND ----------

# MAGIC %md
# MAGIC Mount S3 bucket

# COMMAND ----------

mount = "/mnt/s3-apps"
f_mount_point(mount, f"s3a://{s3_bucket_name}")

# COMMAND ----------

# MAGIC %md
# MAGIC Truncate Bronze tables

# COMMAND ----------

# MAGIC %sql
# MAGIC TRUNCATE TABLE hive_metastore.bronze.cashier;
# MAGIC TRUNCATE TABLE hive_metastore.bronze.poireferentiel;
# MAGIC TRUNCATE TABLE hive_metastore.bronze.promotionsale;
# MAGIC TRUNCATE TABLE hive_metastore.bronze.article;
# MAGIC TRUNCATE TABLE hive_metastore.bronze.transactionpayment;
# MAGIC TRUNCATE TABLE hive_metastore.bronze.transactions;
# MAGIC TRUNCATE TABLE hive_metastore.bronze.transactionheader;

# COMMAND ----------

# MAGIC %md
# MAGIC Get File path 

# COMMAND ----------

country_folders = dbutils.fs.ls(mount + f'{path}/OASIS/NTT/')
countries = [file.name for file in country_folders]

files = [file.path for country in countries
         for file in dbutils.fs.ls(mount + f'{path}/OASIS/NTT/{country}/IN')]


# COMMAND ----------

print(len(files))

# COMMAND ----------

# MAGIC %md
# MAGIC Read files and insert data to table, and archive consumed files

# COMMAND ----------


# DF schemas 
schema_table = {'article':article_schema,'cashier':cashier_schema,'poireferentiel':poireferentiel_schema,'promotionsale':promotionsale_schema,'transactionheader':transactionheader_schema, 'transactionpayment':transactionpayment_schema,'transactions':transactions_schema}

#To drop duplicates based on PK columns of DWH
pk_columns = {'article':['reference','country_code'],'cashier':['cashierid','poicodesap']}

def move_files(destination, file):
    file_destination = destination + os.path.basename(file)
    dbutils.fs.mv(file,file_destination)

# Begin processing files    
for file in files:
    print(f"Processing file : {file} ")
    table, country, date_comptable = get_meta_data(file)

    df = spark.read.csv(file,schema = schema_table[table], header=True, sep='|')

    # Add new columns 'country' and 'date_comptable' 
    df = df.withColumn("country_code", lit(country)).withColumn("date_comptable", lit(date_comptable))

    # Remove duplicates
    if table in['article','cashier']:
        print("Droping duplicates...")
        df = df.dropDuplicates(pk_columns[table])
    else:
        pass

    #display(df)
    try:
        if table == "poireferentiel":
            filtered_rows = df.filter(F.length(F.col('poicodesap')) == 10)
            display(filtered_rows)
            reject_rows =  df.filter((F.length(F.col('poicodesap')) > 10) | (F.length(F.col('poicodesap')) < 10) | (F.col('poicodesap').isNull()))
            # Use saveAsTable for filtered_rows
            filtered_rows.write.format("delta") \
            .mode("append") \
            .option("mergeSchema", "true") \
            .saveAsTable(f"bronze.{table}")

            # Use saveAsTable for reject_rows
            #display(reject_rows)
            reject_rows.write.format("delta") \
            .mode("append") \
            .option("mergeSchema", "true") \
            .saveAsTable("bronze.poireferentiel_reject")
        else:            
            # Use saveAsTable 
            (df.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(f"bronze.{table}"))
    except Exception as Error:
        print(Error)
        reject_path = mount + f'{path}/OASIS/NTT/{country}/reject/'
        move_files(reject_path, file)
        print(f"{file} is moved to rejects")
    else:
        archive_path = mount + f'{path}/OASIS/NTT/{country}/old/'
        move_files(archive_path, file)
        print(f"{file} is ingested in bronze.{table}")
    
