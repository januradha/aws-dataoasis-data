# Databricks notebook source
import pandas as pd
import datetime as dt
import time
import json
import boto3
import os
from pyspark.sql.functions import col, lit
from pathlib import Path
from pyspark.sql.types import StructType,StructField, StringType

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

# COMMAND ----------

s3_bucket_name = os.getenv('s3_bucket')
mount = "/mnt/s3-apps"
f_mount_point(mount, f"s3a://{s3_bucket_name}/")

# COMMAND ----------

schema = StructType([ \
    StructField("categorycode",StringType(),True), \
    StructField("categoryenglishlabel",StringType(),True), \
    StructField("categoryfrenchlabel",StringType(),True), \
    StructField("familycode", StringType(), True), \
    StructField("familyenglishlabel", StringType(), True), \
    StructField("familyfrenchlabel", StringType(), True), \
    StructField("subfamilycode", StringType(), True), \
    StructField("subfamilyenglishlabel", StringType(), True), \
    StructField("subfamilyfrenchlabel", StringType(), True) \
  ])

# COMMAND ----------

adhoc_folder = dbutils.fs.ls(mount + '/rdh/private/OASIS/adhoc/')
adhoc_files = [file.path for file in adhoc_folder]

# COMMAND ----------

adhoc_files

# COMMAND ----------

# MAGIC %sql
# MAGIC TRUNCATE TABLE bronze.segmentation

# COMMAND ----------


for file in adhoc_files:
    df = spark.read.csv(file,schema= schema, header=True, sep=',')

    # Use saveAsTable 
    (df.write.format("delta")
     .mode("append")
     .option("mergeSchema", "true")
     .saveAsTable(f"bronze.segmentation"))
            

# COMMAND ----------

df.show()
