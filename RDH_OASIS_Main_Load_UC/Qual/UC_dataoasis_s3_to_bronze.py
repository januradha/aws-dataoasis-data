# Databricks notebook source
# MAGIC %md
# MAGIC ## Import librairies

# COMMAND ----------

# DBTITLE 1,Import Necessary Libraries and Define Functions
import pandas as pd
import datetime as dt
import re
import time
import json
import boto3
import os
from pyspark.sql.functions import col, lit, to_timestamp, when
from pathlib import Path
from pyspark.sql import functions as F

# COMMAND ----------

# MAGIC %run ./widget_utils.py

# COMMAND ----------

# DBTITLE 1,Wiget parameter combine
bronze_schema = catalog_name + "." + rdh_bronze_schema_name
bronze_schema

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

def move_files(destination, file):
    file_destination = destination + os.path.basename(file)
    dbutils.fs.mv(file,file_destination)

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
    ("dealer", StringType, True),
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
# base_path='s3://odp-aws-dls3-eu-central-1-a-apps/rdh/private/'
# # Define the full path to the base directory
# full_path = f'{base_path}/OASIS/NTT/'

full_path = apps_bucket + lot1_destination_folder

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


print("#########")
print(files)
display(spark.createDataFrame([(f,) for f in files], schema=['file_path']))

# Only pick stock and margin files
# exclude_files = ['stockvaluation', 'fuelstockvariance', 'marginreport', 'inventorystock', 'stockadjustments']

filtered_files = [
    f for f in files
    if not any(exclude.lower() in f.lower() for exclude in exclude_files)
]

files = filtered_files
# Print the list of file paths
print(files)

# COMMAND ----------

# DBTITLE 1,Load the file data from s3 to bronze tables
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# DF schemas 
schema_table = {'article':article_schema,'cashier':cashier_schema,'poireferentiel':poireferentiel_schema,'promotionsale':promotionsale_schema,'transactionheader':transactionheader_schema, 'transactionpayment':transactionpayment_schema,'transactions':transactions_schema}

#To drop duplicates based on PK columns of DWH
pk_columns = {'article':['reference','country_code'],'cashier':['cashierid','poicodesap']}

# Files to skip - not part of OASIS NTT processing
# skip_tables = {'stockvaluation', 'fuelstockvariance', 'marginreport', 'inventorystock', 'stockadjustments'}
skip_tables = EXCLUDE_TABLES

# Collect rejection information for email notification
rejection_report = []

def move_files(destination, file):
    file_destination = destination + os.path.basename(file)
    dbutils.fs.mv(file,file_destination)

def collect_rejection_info(reject_df, country, file, table):
    """Collect rejection details (affiliate, filename, invalid poicodesap) for notification."""
    reject_count = reject_df.count()
    if reject_count > 0:
        invalid_codes = [str(row.poicodesap) for row in reject_df.select('poicodesap').distinct().collect()]
        rejection_report.append({
            'affiliate': country,
            'filename': os.path.basename(file),
            'table': table,
            'rejected_count': reject_count,
            'invalid_poicodesap': invalid_codes
        })
    return reject_count

# Begin processing files    
for file in files:
    # Skip non-CSV entries (e.g. subdirectories)
    if not file.lower().endswith('.csv'):
        print(f"Skipping non-CSV entry: {file}")
        continue

    print(f"Processing file : {file} ")
    table, country, date_comptable = get_meta_data(file)

    # Skip files that are not part of OASIS NTT processing
    if table in skip_tables:
        print(f"Skipping file : {file} (table '{table}' is not in scope)")
        continue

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

            # 1. Separate valid and rejected records
            filtered_rows = df.filter(
                F.length(F.col("poicodesap")) == 10
            )

            reject_rows = df.filter(
                (F.length(F.col("poicodesap")) > 10) |
                (F.length(F.col("poicodesap")) < 10) |
                F.col("poicodesap").isNull()
            )

            # Track rejected records for email notification
            collect_rejection_info(
                reject_rows,
                country,
                file,
                table
            )

            # 2. Number dealers within each poicodesap
            dealer_number_window = Window \
                .partitionBy("poicodesap") \
                .orderBy("poicodentt")

            filtered_rows = (
                filtered_rows

                # Assign sequential number to each poicodentt
                .withColumn(
                    "dealer_number",
                    F.dense_rank().over(
                        dealer_number_window
                    )
                )

                # Assign Dealer 1, Dealer 2, etc.
                .withColumn(
                    "dealer",
                    F.concat(
                        F.lit("Dealer "),
                        F.col("dealer_number")
                    )
                )   
                # Remove temporary calculation column
                .drop(
                    "dealer_number"
                )
            )
            # 3. Load valid records into Bronze
            filtered_rows.write.format("delta") \
                .mode("append") \
                .option("mergeSchema", "true") \
                .saveAsTable(
                    f"{bronze_schema}.{table}"
                )

            # 4. Load rejected records
            reject_rows.write.format("delta") \
                .mode("append") \
                .option("mergeSchema", "true") \
                .saveAsTable(
                    f"{bronze_schema}.poireferentiel_reject"
                )
                    
        elif table in ("cashier"):
            filtered_rows = df.filter(F.length(F.col('poicodesap')) == 10)
            #display(filtered_rows)
            reject_rows =  df.filter((F.length(F.col('poicodesap')) > 10) | (F.length(F.col('poicodesap')) < 10) | (F.col('poicodesap').isNull()))
            
            # Track rejected records for email notification
            collect_rejection_info(reject_rows, country, file, table)

            # Use saveAsTable for filtered_rows
            filtered_rows.write.format("delta") \
            .mode("append") \
            .option("mergeSchema", "true") \
            .saveAsTable(f"{bronze_schema}.{table}")

            # Use saveAsTable for reject_rows
            #display(reject_rows)
            reject_rows.write.format("delta") \
            .mode("append") \
            .option("mergeSchema", "true") \
            .saveAsTable(f"{bronze_schema}.cashier_reject")
        else:            
            # Use saveAsTable 
            (df.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .saveAsTable(f"{bronze_schema}.{table}"))
    except Exception as Error:
        print(Error)
        reject_path = f'{full_path}{country}/reject/'
        move_files(reject_path, file)
        print(f"{file} is moved to rejects")
        # Track file-level errors for notification
        rejection_report.append({
            'affiliate': country,
            'filename': os.path.basename(file),
            'table': table,
            'rejected_count': 'N/A (file error)',
            'invalid_poicodesap': [str(Error)]
        })
    else:
        archive_path = f'{full_path}{country}/old/'
        move_files(archive_path, file)
        print(f"{file} is ingested in {bronze_schema}.{table}")

print(f"\nTotal files with rejections: {len(rejection_report)}")

# COMMAND ----------

# DBTITLE 1,Send email notification for rejected files
from datetime import datetime

def send_rejection_email(rejection_report, recipients, sender, aws_region='eu-central-1'):
    """Send an HTML email via AWS SES listing all rejected files with affiliate, filename, and invalid poicodesap."""
    if not rejection_report:
        print("No rejections found. Skipping email notification.")
        return

    ses_client = boto3.client('ses', region_name=aws_region)

    # Get notebook identity for the email
    notebook_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    notebook_name = notebook_path.split('/')[-1]

    subject = f"[{notebook_name}] OASIS NTT - Rejected Files Report ({datetime.now().strftime('%Y-%m-%d %H:%M')})"

    # Build HTML table rows for each rejection
    rows_html = ""
    for entry in rejection_report:
        poicodesap_list = ", ".join(entry['invalid_poicodesap'][:50])
        if len(entry['invalid_poicodesap']) > 50:
            poicodesap_list += f" ... (+{len(entry['invalid_poicodesap']) - 50} more)"
        rows_html += f"""
        <tr>
            <td style="border:1px solid #ddd;padding:8px;">{entry['affiliate']}</td>
            <td style="border:1px solid #ddd;padding:8px;">{entry['filename']}</td>
            <td style="border:1px solid #ddd;padding:8px;">{entry['table']}</td>
            <td style="border:1px solid #ddd;padding:8px;">{entry['rejected_count']}</td>
            <td style="border:1px solid #ddd;padding:8px;">{poicodesap_list}</td>
        </tr>"""

    html_body = f"""
    <html>
    <body>
        <h2>OASIS NTT - Rejected Files Report</h2>
        <p>Sent by notebook: <b>{notebook_path}</b></p>
        <p>The following files had rejected records during the S3 to Bronze ingestion on <b>{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}</b>:</p>
        <table style="border-collapse:collapse;width:100%;font-family:Arial,sans-serif;">
            <thead>
                <tr style="background-color:#f2f2f2;">
                    <th style="border:1px solid #ddd;padding:8px;text-align:left;">Affiliate</th>
                    <th style="border:1px solid #ddd;padding:8px;text-align:left;">Filename</th>
                    <th style="border:1px solid #ddd;padding:8px;text-align:left;">Table</th>
                    <th style="border:1px solid #ddd;padding:8px;text-align:left;">Rejected Count</th>
                    <th style="border:1px solid #ddd;padding:8px;text-align:left;">Invalid poicodesap</th>
                </tr>
            </thead>
            <tbody>
                {rows_html}
            </tbody>
        </table>
        <p style="color:#888;font-size:12px;">This is an automated notification from the OASIS NTT ingestion pipeline.</p>
    </body>
    </html>
    """

    try:
        response = ses_client.send_email(
            Source=f'{notebook_name} <{sender}>',
            Destination={'ToAddresses': recipients},
            Message={
                'Subject': {'Data': subject, 'Charset': 'UTF-8'},
                'Body': {'Html': {'Data': html_body, 'Charset': 'UTF-8'}}
            }
        )
        print(f"Rejection email sent successfully. Message ID: {response['MessageId']}")
    except Exception as e:
        print(f"Failed to send rejection email: {e}")
                     

# Send the rejection notification email
send_rejection_email(rejection_report, RECIPIENT_EMAILS, SENDER_EMAIL)

# COMMAND ----------

# DBTITLE 1,Backfill NULL poicodesap records from article_reject to article
# # Step 1: Fetch records from article_reject where poicodesap is NULL
# backfill_df = spark.sql("""
#     SELECT * 
#     FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.article_reject 
#     WHERE poicodesap IS NULL
# """)

# print(f"Records to backfill: {backfill_df.count()}")
# display(backfill_df)

# # Step 2: Insert those records into the article table
# backfill_df.write.format("delta") \
#     .mode("append") \
#     .option("mergeSchema", "true") \
#     .saveAsTable("new_mobilities_and_marketing.ba_retaildatahub__a__bronze.article")

# COMMAND ----------

# DBTITLE 1,Copy a_bronze article to d_bronze article
# # Step 1: Copy all records from a_bronze article into d_bronze article
# article_df = spark.table("new_mobilities_and_marketing.ba_retaildatahub__a__bronze.article")

# print(f"Records to copy: {article_df.count()}")

# article_df.write.format("delta") \
#     .mode("append") \
#     .option("mergeSchema", "true") \
#     .saveAsTable("new_mobilities_and_marketing.ba_retaildatahub__d__bronze.article")

# COMMAND ----------

# DBTITLE 1,Backfill article_reject into d_bronze article
# # Step 2: Backfill all records from article_reject into d_bronze article
# backfill_df = spark.table("new_mobilities_and_marketing.ba_retaildatahub__a__bronze.article_reject")

# print(f"Records to backfill: {backfill_df.count()}")
# display(backfill_df)

# backfill_df.write.format("delta") \
#     .mode("append") \
#     .option("mergeSchema", "true") \
#     .saveAsTable("new_mobilities_and_marketing.ba_retaildatahub__d__bronze.article")

# COMMAND ----------

# %sql
# select distinct poicodesap from new_mobilities_and_marketing.ba_retaildatahub__d__bronze.article