# Databricks notebook source
import pandas as pd
import datetime as dt
import time
import json
import boto3
import os
import re
from pyspark.sql.functions import col, lit, to_timestamp, when
from pathlib import Path
from pyspark.sql import functions as F

# COMMAND ----------

# Define the base path
base_path='s3://odp-aws-dls3-eu-central-1-p-apps/rdh/private/OASIS/'
# Define the full path to the base directory
full_path = f'{base_path}/NTT_APPROPRIATION/'

dbutils.fs.ls(f'{base_path}/NTT_APPROPRIATION/')


# COMMAND ----------

import os

def get_meta_data(full_file_path):
    # Extract file name without extension
    file_name = os.path.splitext(os.path.basename(full_file_path))[0]
    print(f"Filename: {file_name}")

    # Split based on underscore
    parts = file_name.split('_')
    
    # If filename is like MQ_20250702102017.csv
    if len(parts) == 2:
        country = parts[0]
        raw_datetime = parts[1]

        # Get only the date part (first 8 digits: YYYYMMDD)
        date_comptable = raw_datetime[:8]

        # List of countries that use common table
        common_country_list = ["ES"]

        # Determine the table name
        if country in common_country_list:
            table = "appropriation_common_table"
        else:
            table = f"appropriation_{country.lower()}_table"

        return table, country, date_comptable
    else:
        raise ValueError(f"Unexpected file name format: {file_name}")


# COMMAND ----------


# Get all subdirectories (country folders like BF, CI, etc.)
subfolders = dbutils.fs.ls(full_path)
subfolders = [folder.path for folder in subfolders if folder.isDir()]

# Collect all CSV files from the `/IN/` folder inside each country
files = []
for folder in subfolders:
    input_folder = folder + "IN/"
    try:
        files_in_folder = dbutils.fs.ls(input_folder)
        for file in files_in_folder:
            if file.isFile() and file.name.endswith(".csv"):
                files.append(file.path)
    except Exception as e:
        print(f"Could not access folder: {input_folder} — {str(e)}")


# COMMAND ----------

from pyspark.sql.functions import lit
from delta.tables import DeltaTable
import os
import re

# Function to sanitize column names for Delta compatibility
def sanitize_column_name(name):
    return re.sub(r'[ ,;{}()\n\t=\/]', '_', name.strip())

# Function to check if Delta table exists
def table_exists(table_name):
    try:
        spark.table(table_name)
        return True
    except:
        return False

# Function to move files
def move_files(destination, file):
    file_destination = os.path.join(destination, os.path.basename(file))
    dbutils.fs.mv(file, file_destination)
    print(f"Moved file {file} to {file_destination}")

# Process files
for file in files:
    print(f"Processing file: {file}")

    try:
        table, country, date_comptable = get_meta_data(file)
        full_table_name = f"new_mobilities_and_marketing.ba_retaildatahub__p__appropriation_bronze.{table}"

        # Read CSV and sanitize column names
        df = spark.read.option("header", "true").csv(file)
        df = df.toDF(*[sanitize_column_name(c) for c in df.columns])

        # Add additional columns
        df = df.withColumn("country_code", lit(country)) \
               .withColumn("date_comptable", lit(date_comptable))

        if not table_exists(full_table_name):
            # Create new table
            df.write.format("delta") \
                .mode("overwrite") \
                .saveAsTable(full_table_name)
            print(f"Created table {full_table_name} with initial data.")
        else:
            # Append with schema merge (adds new columns if they don't exist)
            df.write.format("delta") \
                .mode("append") \
                .option("mergeSchema", "true") \
                .saveAsTable(full_table_name)
            print(f"Appended data to existing table {full_table_name}.")

    except Exception as error:
        print(f"Error processing {file}: {error}")
        reject_path = f"{full_path}{country}/reject/"
        move_files(reject_path, file)
    else:
        archive_path = f"{full_path}{country}/old/"
        move_files(archive_path, file)
