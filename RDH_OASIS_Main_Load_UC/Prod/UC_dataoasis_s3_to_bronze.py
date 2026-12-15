# Databricks notebook source
# MAGIC %md
# MAGIC ## Import librairies

# COMMAND ----------

# DBTITLE 1,Import Necessary Libraries and Define Functions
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

# DBTITLE 1,Define Spark Schemas for Various Tables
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
    ("quantity", StringType, True),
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

# DBTITLE 1,Define Base and Full Paths for S3 Directory
# Define the base path
base_path='s3://odp-aws-dls3-eu-central-1-p-apps/rdh/private/'
# Define the full path to the base directory
full_path = f'{base_path}/OASIS/NTT/'

#dbutils.fs.ls(f'{base_path}/OASIS/NTT/')


# COMMAND ----------

# DBTITLE 1,Extract Table, Country, and Date from File Path
def get_meta_data(full_file_path):
    # Extract the file name from the full file path and remove the extension
    file_name = os.path.splitext(os.path.basename(full_file_path))[0]
    
    # Split the file name by underscore to extract components
    parts = file_name.split('_')
    # Extract table, country, and date_comptable directly from the split parts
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

# Example file path to test the function
#temp_file_name = "s3://odp-aws-dls3-eu-central-1-p-apps/rdh/private/OASIS/NTT/KE/old/PoiReferentiel_KE_20250506.csv"
# Extract metadata from the file path
#table, country, date_comptable = get_meta_data(temp_file_name)

# COMMAND ----------

# MAGIC %md
# MAGIC ##Execution of the process

# COMMAND ----------

# List all country folders in the base directory
country_folders = dbutils.fs.ls(full_path)

# Remove the folder with the name 'ES/'
country_folders = [folder for folder in country_folders if folder.name != 'ES/']

display(country_folders)

# COMMAND ----------

# DBTITLE 1,List and Print File Paths from Country Subdirectories
# List all country folders in the base directory
country_folders = dbutils.fs.ls(full_path)

# Remove the folder with the name 'ES/'
country_folders = [folder for folder in country_folders if folder.name != 'ES/']

#display(country_folders)

# Extract the names of the country folders
countries = [file.name for file in country_folders]

# List all files in the 'IN' subdirectory of each country folder
files = [file.path for country in countries
         for file in dbutils.fs.ls(f'{full_path}{country}/IN/')]
         
#files = sorted(files)
# Print the list of file paths
#print(files)

# COMMAND ----------

# DBTITLE 1,Load the file data from s3 to bronze tables
from pyspark.sql import functions as F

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
        if table in ( "poireferentiel"):
            filtered_rows = df.filter(F.length(F.col('poicodesap')) == 10)
            display(filtered_rows)
            reject_rows =  df.filter((F.length(F.col('poicodesap')) > 10) | (F.length(F.col('poicodesap')) < 10) | (F.col('poicodesap').isNull()))
            # Use saveAsTable for filtered_rows
            filtered_rows.write.format("delta") \
            .mode("append") \
            .option("mergeSchema", "true") \
            .saveAsTable(f"new_mobilities_and_marketing.ba_retaildatahub__p__bronze.{table}")

            # Use saveAsTable for reject_rows
            #display(reject_rows)
            reject_rows.write.format("delta") \
            .mode("append") \
            .option("mergeSchema", "true") \
            .saveAsTable("new_mobilities_and_marketing.ba_retaildatahub__p__bronze.poireferentiel_reject")
        
        elif table in ("cashier"):
            filtered_rows = df.filter(F.length(F.col('poicodesap')) == 10)
            #display(filtered_rows)
            reject_rows =  df.filter((F.length(F.col('poicodesap')) > 10) | (F.length(F.col('poicodesap')) < 10) | (F.col('poicodesap').isNull()))
            # Use saveAsTable for filtered_rows
            filtered_rows.write.format("delta") \
            .mode("append") \
            .option("mergeSchema", "true") \
            .saveAsTable(f"new_mobilities_and_marketing.ba_retaildatahub__p__bronze.{table}")

            # Use saveAsTable for reject_rows
            #display(reject_rows)
            reject_rows.write.format("delta") \
            .mode("append") \
            .option("mergeSchema", "true") \
            .saveAsTable("new_mobilities_and_marketing.ba_retaildatahub__p__bronze.cashier_reject")
        else:            
            # Use saveAsTable 
            (df.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(f"new_mobilities_and_marketing.ba_retaildatahub__p__bronze.{table}"))
    except Exception as Error:
        print(Error)
        reject_path = f'{full_path}{country}/reject/'
        move_files(reject_path, file)
        print(f"{file} is moved to rejects")
    else:
        archive_path = f'{full_path}{country}/old/'
        move_files(archive_path, file)
        print(f"{file} is ingested in new_mobilities_and_marketing.ba_retaildatahub__p__bronze.{table}")
