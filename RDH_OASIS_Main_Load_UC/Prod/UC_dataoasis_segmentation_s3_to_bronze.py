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

# Define the base path
base_path='s3://odp-aws-dls3-eu-central-1-p-apps/rdh/private/'
# Define the full path to the base directory
adhoc_files = []
for file in dbutils.fs.ls(f'{base_path}/OASIS/adhoc/IN/'):
    adhoc_files.append(file.path)

#adhoc_files = [file.path for file in dbutils.fs.ls(f'{base_path}/OASIS/adhoc/IN/') if file.name.startswith('product_segmentation')]
print(adhoc_files)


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

# MAGIC %sql
# MAGIC TRUNCATE TABLE new_mobilities_and_marketing.ba_retaildatahub__p__bronze.segmentation

# COMMAND ----------


for file in adhoc_files:
    df = spark.read.csv(file,schema= schema, header=True, sep=',')
    df_valid=df.filter(col("subfamilycode").isNotNull())
    # Use saveAsTable 
    (df_valid.write.format("delta")
     .mode("append")
     .option("mergeSchema", "true")
     .saveAsTable(f"new_mobilities_and_marketing.ba_retaildatahub__p__bronze.segmentation"))


# COMMAND ----------

# DBTITLE 1,Archive files from IN to OLD and capture audit logs

# DBTITLE 1,Archive files from IN to OLD and capture audit logs
import datetime as dt

archive_base = 's3://odp-aws-dls3-eu-central-1-p-apps/rdh/private/OASIS/adhoc/OLD/'
audit_logs = []

for src_path in adhoc_files:
    file_name = src_path.rstrip('/').split('/')[-1]
    dest_path = f"{archive_base}{file_name}"
    log_entry = {
        "timestamp": dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "source_path": src_path,
        "destination_path": dest_path,
        "file_name": file_name,
        "operation": "ARCHIVE",
        "status": "",
        "file_size_bytes": 0,
        "error_message": ""
    }
    try:
        # Get file size before move
        file_info = dbutils.fs.ls(src_path)
        log_entry["file_size_bytes"] = file_info[0].size if file_info else 0

        # Copy to OLD, then remove from IN
        dbutils.fs.cp(src_path, dest_path, recurse=False)
        dbutils.fs.rm(src_path, recurse=False)
        log_entry["status"] = "SUCCESS"
        print(f"Archived: {file_name} -> {dest_path}")
    except Exception as e:
        log_entry["status"] = "FAILED"
        log_entry["error_message"] = str(e)
        print(f"FAILED to archive {file_name}: {e}")
    audit_logs.append(log_entry)

# Display audit summary
audit_schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("source_path", StringType(), True),
    StructField("destination_path", StringType(), True),
    StructField("file_name", StringType(), True),
    StructField("operation", StringType(), True),
    StructField("status", StringType(), True),
    StructField("file_size_bytes", StringType(), True),
    StructField("error_message", StringType(), True)
])
audit_df = spark.createDataFrame(audit_logs, schema=audit_schema)
display(audit_df)
