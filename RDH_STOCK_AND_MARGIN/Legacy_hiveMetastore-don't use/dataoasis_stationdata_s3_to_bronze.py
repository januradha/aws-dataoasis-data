# Databricks notebook source
import pandas as pd
import datetime as dt
import time
import json
import boto3
import os
from pyspark.sql.functions import col, lit, length, ltrim, rtrim, trim, regexp_replace
from pathlib import Path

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

s3_bucket_name = "awsd-data-oasis-testbucket"
mount = "/mnt/s3-apps"
f_mount_point(mount, f"s3a://{s3_bucket_name}/")

# COMMAND ----------

file_path = dbutils.fs.ls(mount + '/rdh/private/OASIS/referential/inputs/')  
station_data = [file.path for file in file_path]

# COMMAND ----------

# MAGIC %sql
# MAGIC TRUNCATE TABLE bronze.reject_stationdata;
# MAGIC TRUNCATE TABLE bronze.stationdata;

# COMMAND ----------


for file in station_data:
    
#    df = spark.read.csv(file, header=True, sep=',')   #, quote=\"")
    df = (spark.read.option("header", "true")   
     .option("delimiter", ",")        
     .option("quote", "\"")           
     .csv(file))
    columns_to_keep = ['Title','Affiliate','Zone','TerritoryManager','SubZone','BusinessModel','SAPName','GPSLatitude','GPSLongitude']
    columns = ['sapcode','affiliate','zone','territorymanager','subzone','managementmode','site','latitude','longitude']
    df = df.select(columns_to_keep)
    df = df.select([col(old).alias(new) for old, new in zip(columns_to_keep, columns)])
    #df.unpersist()  # Clear any previous cache if needed

    df = df.withColumn('sapcode', trim(col('sapcode'))) #trim required to handle whitepsaces if any
    df = df.withColumn('sapcode', regexp_replace(col('sapcode'), '\u00A0', '')) # unicode character to handle NBSP characters if any
    
    #below grouping to check if there are duplicates in sapcode and reject them
    group_df = df.groupby('sapcode').count()
    result_df = (group_df.filter(col("count")>1)).select(col("sapcode").alias("group_sapcode"), col("count"))
    dups_df = df.join(result_df, df["sapcode"]==result_df["group_sapcode"], 'inner')
    dups_df = dups_df.select(columns)
    
    #get the list of sapcodes which does not meet the business rule
    reject_df = df.filter((length(df["sapcode"]) != 10)
    & (df["affiliate"] != 'China-TSR' )
    & (df["affiliate"] != 'Botswana' )
    & (df["affiliate"] != 'Brazil' )    
    & (df["affiliate"] != 'Egypt' )
    & (df["affiliate"] != 'Fr.Polynesia' )
    & (df["affiliate"] != 'Jordan' )
    & (df["affiliate"] != 'Pakistan' )
    & (df["affiliate"] != 'Philippines' )
    & (df["affiliate"] != 'Zimbabwe' )   
    )
    #Final reject list to remove duplicated sapcodes along with above mentioned rules
    final_reject_df = reject_df.union(dups_df).dropDuplicates()
    
    # saving rejected stationdata rows into reject table
    final_reject_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(f"bronze.reject_stationdata")
    
    #get the list of valid stationdata information which meets the business rules 
    proper_data_df = df.filter(
    (length(df["sapcode"]) == 10)
    & (df["affiliate"] != 'China-TSR' )
    & (df["affiliate"] != 'Botswana' )
    & (df["affiliate"] != 'Brazil' )    
    & (df["affiliate"] != 'Egypt' )
    & (df["affiliate"] != 'Fr.Polynesia' )
    & (df["affiliate"] != 'Jordan' )
    & (df["affiliate"] != 'Pakistan' )
    & (df["affiliate"] != 'Philippines' )
    & (df["affiliate"] != 'Zimbabwe' )    
    )
    #Valid stationdata which excludes duplicated sapcodes if any
    proper_data_df = proper_data_df.join(dups_df , proper_data_df["sapcode"] == dups_df["sapcode"], 'anti')
    
    proper_data_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(f"bronze.stationdata")    
    
    '''
    archive_path = mount + f'/NTT/{country}/old/'
    destination_file_path = archive_path + os.path.basename(file)
    dbutils.fs.mv(file,destination_file_path)
    '''

   # print(f"{file} is ingested in bronze.stationdata")
    
