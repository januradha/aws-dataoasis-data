# Databricks notebook source
import pandas as pd
import datetime as dt
import time
import json
import boto3
import os
from pyspark.sql.functions import col, lit, length, ltrim, rtrim, trim, regexp_replace,lower
from pathlib import Path

# COMMAND ----------

# MAGIC %run ./SDA_sharepoint_utils.py

# COMMAND ----------

# DBTITLE 1,read from SFTP files

import pandas as pd
import csv, io

site_url = "https://totalworkplace.sharepoint.com/sites/SuiviSIS"

# --- SharePoint credentials ---
SCOPE_NAME = "suivisis-secrets"
tenant_id    = dbutils.secrets.get(scope=SCOPE_NAME, key="tenant_id")
client_id    = dbutils.secrets.get(scope=SCOPE_NAME, key="client_id")
client_secret = dbutils.secrets.get(scope=SCOPE_NAME, key="client_secret")

# --- Connect to SharePoint and fetch SuiviSISData list ---

graph_client = SharePointGraphClient(site_url, tenant_id, client_id, client_secret)  # Verify credentials and permissions, ensure correct API URL and token scope.
items = graph_client.get_list_items("SuiviSISData")
pdf = pd.DataFrame(items)
print(f"Fetched {len(pdf)} records from SharePoint")

# --- Write CSV to S3 ---
base_path='s3://odp-aws-dls3-eu-central-1-p-apps/rdh/private/'
output_path = f"{base_path}/OASIS/referential/inputs/SuiviSIS.csv"

csv_buffer = io.StringIO()
pdf.to_csv(csv_buffer, index=False, quoting=csv.QUOTE_ALL)
dbutils.fs.put(output_path, csv_buffer.getvalue(), overwrite=True)
print(f"CSV written to: {output_path}")

# --- Populate station_data --- 
station_data = []
for file in dbutils.fs.ls(output_path):
    station_data.append(file.path)
print(station_data)

# COMMAND ----------

# MAGIC %skip
# MAGIC # Define the base path
# MAGIC base_path='s3://odp-aws-dls3-eu-central-1-p-apps/rdh/private/'
# MAGIC # Define the full path to the base directory
# MAGIC file_path = f'{base_path}/OASIS/referential/inputs/SuiviSIS.csv'
# MAGIC #station_data = [file.path for file in dbutils.fs.ls(file_path) if file.name.startswith('SuiviSIS') and file.name.endswith('.csv')]
# MAGIC station_data = []
# MAGIC for file in dbutils.fs.ls(f'{file_path}'):
# MAGIC     station_data.append(file.path)
# MAGIC print(station_data)

# COMMAND ----------

# DBTITLE 1,TEST

for file in station_data:
    print(file)
df = spark.read.csv(output_path)
#display(df) 

df = spark.read.csv(file, inferSchema=True, header=True, sep=',')
#display(df)   


# COMMAND ----------

# MAGIC %sql
# MAGIC TRUNCATE TABLE new_mobilities_and_marketing.ba_retaildatahub__p__bronze.reject_stationdata;
# MAGIC TRUNCATE TABLE new_mobilities_and_marketing.ba_retaildatahub__p__bronze.stationdata;

# COMMAND ----------


for file in station_data:
    
#    df = spark.read.csv(file, header=True, sep=',')   #, quote=\"")
    df = (spark.read.option("header", "true")   
     .option("delimiter", ",")        
     .option("quote", "\"")           
     .csv(file))
    columns_to_keep = ['Title','Affiliate','Zone','TerritoryManager','SubZone','BusinessModel','SAPName','GPSLatitude','GPSLongitude','SiteMail','Created','Modified']
    columns = ['sapcode','affiliate','zone','territorymanager','subzone','managementmode','site','latitude','longitude','sitemail','created_at','modified_at']
    df = df.select(columns_to_keep)
    df = df.select([col(old).alias(new) for old, new in zip(columns_to_keep, columns)])
    #df.unpersist()  # Clear any previous cache if needed

    df = df.withColumn('sapcode', trim(col('sapcode'))) #trim required to handle whitepsaces if any
    df = df.withColumn('sapcode', regexp_replace(col('sapcode'), '\u00A0', '')) # unicode character to handle NBSP characters if any
    
    # #below grouping to check if there are duplicates in sapcode and reject them
    # group_df = df.groupby('sapcode').count()
    # result_df = (group_df.filter(col("count")>1)).select(col("sapcode").alias("group_sapcode"), col("count"))
    # dups_df = df.join(result_df, df["sapcode"]==result_df["group_sapcode"], 'inner')
    # dups_df = dups_df.select(columns)
    
    affiliates_to_filter = ['Burkina-Faso','Egypt','Ghana','Zimbabwe','New Guinea','China-TMH','China-TSR','China-TSI','France','Jordan','Fr.Polynesia','Pakistan','Saudi Arabia' ,'Botswana','Ethiopia','Rwanda','India','Bresil','Central Africa Rep','Philipinnes','Mali']
    
    filtered_affiliates = [x.lower() for x in affiliates_to_filter]


    #get the list of sapcodes which does not meet the business rule
    reject_df = df.filter(((length(trim(df["sapcode"])) != 10) 
    | (df["sapcode"].isNull())  
    | (~df["sapcode"].rlike("^[A-Za-z]{2}[A-Za-z0-9]{8}$")) )
    & (~lower(col("affiliate")).isin(filtered_affiliates)))
    display(reject_df)
    
    # saving rejected stationdata rows into reject table
    reject_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(f"new_mobilities_and_marketing.ba_retaildatahub__p__bronze.reject_stationdata")
    
    #get the list of valid stationdata information which meets the business rules 
    proper_data_df = df.filter(
    ((length(trim(df["sapcode"])) == 10) & (df["sapcode"].isNotNull())) 
    & (~lower(col("affiliate")).isin(filtered_affiliates)))

    #removing trim
    proper_data_df = proper_data_df.withColumn('sapcode', trim(col('sapcode')))
    
    #Valid stationdata which excludes duplicated sapcodes if any
    #proper_data_df = proper_data_df.join(dups_df , proper_data_df["sapcode"] == dups_df["sapcode"], 'anti')
    
    proper_data_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(f"new_mobilities_and_marketing.ba_retaildatahub__p__bronze.stationdata")    
    