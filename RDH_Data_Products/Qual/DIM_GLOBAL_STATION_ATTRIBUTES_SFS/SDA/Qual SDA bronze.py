# Databricks notebook source
# DBTITLE 1,import
import pandas as pd
import datetime as dt
import time
import json
import boto3
import os
from pyspark.sql.functions import col, lit, length, ltrim, rtrim, trim, regexp_replace,lower, substring, upper
from pathlib import Path

# COMMAND ----------

# DBTITLE 1,read file from apps

# Define the base path
base_path='s3://odp-aws-dls3-eu-central-1-a-apps/rdh/private/'
# Define the full path to the base directory
file_path = f'{base_path}/OASIS/referential/inputs/SuiviSIS.csv'
#station_data = [file.path for file in dbutils.fs.ls(file_path) if file.name.startswith('SuiviSIS') and file.name.endswith('.csv')]
file_path = "s3://awsp-dataoasis-data-bucket/BBL/SuiviSIS.csv"
station_data = []
for file in dbutils.fs.ls(f'{file_path}'):
    station_data.append(file.path)
print(station_data)

# COMMAND ----------

# Install if needed
%pip install Office365-REST-Python-Client
dbutils.library.restartPython()

# COMMAND ----------

from office365.sharepoint.client_context import ClientContext
from office365.runtime.auth.client_credential import ClientCredential

# SharePoint details
site_url = "https://totalworkplace.sharepoint.com/:l:/r/sites/SuiviSIS/Lists/SuiviSISData?e=zzO1IQ"

# Store these in Databricks secrets instead of hardcoding
client_id = dbutils.secrets.get("sm-dataoasis-preprod-sharepoint-suivisis-credentiels", "client_id")
client_secret = dbutils.secrets.get("sm-dataoasis-preprod-sharepoint-suivisis-credentiels", "client_secret")

credentials = ClientCredential(client_id, client_secret)

ctx = ClientContext(site_url).with_credentials(credentials)

print("Connected successfully")

# COMMAND ----------

file_path = "s3://awss-dataoasis-data-bucket/global_dim_dataproduct/SuiviSISData.csv"
station_data = []
for file in dbutils.fs.ls(f'{file_path}'):
    station_data.append(file.path)
print(station_data)

# COMMAND ----------

# DBTITLE 1,connect to sharepoint
import requests
import msal
import csv
import io

# --- Configuration ---
sharepoint_site = "totalworkplace.sharepoint.com"
site_path = "/sites/SuiviSIS"
list_name = "SuiviSISData"

# --- Retrieve credentials from Databricks secrets ---
# Update scope/key names to match your secret configuration
# tenant_id = dbutils.secrets.get(scope="sharepoint", key="tenant_id")
client_id = dbutils.secrets.get(scope="sharepoint", key="client_id")
client_secret = dbutils.secrets.get(scope="sharepoint", key="client_secret")

# --- Authenticate using MSAL (client credentials flow) ---
authority = f"https://login.microsoftonline.com/{tenant_id}"
scopes = ["https://graph.microsoft.com/.default"]

app = msal.ConfidentialClientApplication(
    client_id,
    authority=authority,
    client_credential=client_secret
)

token_response = app.acquire_token_for_client(scopes=scopes)
if "access_token" not in token_response:
    raise Exception(f"Authentication failed: {token_response.get('error_description')}")

access_token = token_response["access_token"]
headers = {"Authorization": f"Bearer {access_token}", "Content-Type": "application/json"}

# --- Get SharePoint Site ID ---
site_url = f"https://graph.microsoft.com/v1.0/sites/{sharepoint_site}:{site_path}"
site_response = requests.get(site_url, headers=headers)
site_response.raise_for_status()
site_id = site_response.json()["id"]
print(f"Site ID: {site_id}")

# --- Get all list items (handles pagination) ---
list_url = f"https://graph.microsoft.com/v1.0/sites/{site_id}/lists/{list_name}/items?$expand=fields&$top=5000"
all_items = []

while list_url:
    response = requests.get(list_url, headers=headers)
    response.raise_for_status()
    data = response.json()
    all_items.extend([item["fields"] for item in data.get("value", [])])
    list_url = data.get("@odata.nextLink", None)

print(f"Total items retrieved from SharePoint: {len(all_items)}")

# --- Convert to CSV and write to S3 path ---
if all_items:
    # Get all unique column names
    all_columns = list(dict.fromkeys(col for item in all_items for col in item.keys()))
    
    # Write CSV to buffer
    csv_buffer = io.StringIO()
    writer = csv.DictWriter(csv_buffer, fieldnames=all_columns, quoting=csv.QUOTE_ALL)
    writer.writeheader()
    writer.writerows(all_items)
    
    # Write to S3 using dbutils
    output_path = f"{base_path}/OASIS/referential/inputs/SuiviSIS.csv"
    dbutils.fs.put(output_path, csv_buffer.getvalue(), overwrite=True)
    print(f"CSV written to: {output_path}")
else:
    print("No items retrieved from SharePoint list.")

# COMMAND ----------

# Read file data into df
base_path = 's3://odp-aws-dls3-eu-central-1-a-apps/rdh/private/'
file_path = f'{base_path}/OASIS/referential/inputs/SuiviSIS.csv'
station_data = [file.path for file in dbutils.fs.ls(file_path)]

# COMMAND ----------

# DBTITLE 1,Check null CountryCode in source


from pyspark.sql.functions import col

df = (

    spark.read
    .option("header", "true")
    .option("delimiter", ",")
    .option("quote", '"')
    .csv(station_data)
)

# Check for null CountryCode in source file
null_countrycode_df = df.filter(col("CountryCode").isNull())
null_count = null_countrycode_df.count()
print(f"Records with NULL CountryCode: {null_count}")
if null_count > 0:
    display(null_countrycode_df)

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata;  
# MAGIC DROP TABLE new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda; 
# MAGIC

# COMMAND ----------

# DBTITLE 1,truncate source bronzes
# MAGIC
# MAGIC %sql
# MAGIC TRUNCATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata;  
# MAGIC TRUNCATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda; 
# MAGIC

# COMMAND ----------

# DBTITLE 1,Load into bronze
from pyspark.sql.functions import col, trim, upper, length, substring, regexp_replace

for file in station_data:

    # Read CSV file
    df = (
        spark.read
        .option("header", "true")
        .option("delimiter", ",")
        .option("quote", "\"")
        .csv(file)
    )

    display(df)

    # Rename columns with invalid characters for Delta
    df = df.withColumnRenamed("Created By", "Created_By")
    df = df.withColumnRenamed("Modified By", "Modified_By")

    # Rename Title column to sapcode
    df = df.withColumnRenamed("Title", "sapcode")

    # Clean sapcode
    df = df.withColumn("sapcode", regexp_replace(col("sapcode"), "[\\r\\n]", ""))
    df = df.withColumn("sapcode", trim(col("sapcode")))
    df = df.withColumn("sapcode", regexp_replace(col("sapcode"), "\u00A0", ""))

    print(f"Total records from file: {df.count()}")

    # Deduplicate by sapcode
    df = df.dropDuplicates(["sapcode"])

    print(f"After deduplication: {df.count()}")

    # --------------------------------------------------
    # REJECT RULES
    # --------------------------------------------------
    # 1. sapcode is NULL
    # 2. sapcode length > 10
    # 3. Non China-TSR & Non Saudi Arabia:
    #       - sapcode length != 10
    #       - invalid pattern (first 2 alpha + next 8 alphanumeric)
    # 4. China-TSR:
    #       - sapcode length > 10
    # 5. Saudi Arabia:
    #       - sapcode length != 10
    #       (no alpha prefix requirement)
    # --------------------------------------------------

    reject_df = df.filter(
        col("sapcode").isNull() |
        (length(trim(col("sapcode"))) > 10) |
        (
            (upper(trim(col("Affiliate"))) != "CHINA-TSR") &
            (upper(trim(col("Affiliate"))) != "SAUDI ARABIA") &
            (
                (length(trim(col("sapcode"))) != 10) |
                (~col("sapcode").rlike("^[A-Za-z]{2}[A-Za-z0-9]{8}$"))
            )
        ) |
        (
            (upper(trim(col("Affiliate"))) == "CHINA-TSR") &
            (length(trim(col("sapcode"))) > 10)
        ) |
        (
            (upper(trim(col("Affiliate"))) == "SAUDI ARABIA") &
            (length(trim(col("sapcode"))) != 10)
        )
    )

    display(reject_df)

    print(f"Rejected rows: {reject_df.count()}")

    # Save rejected rows (overwrite to prevent duplicates on re-run)
    reject_df.write.format("delta") \
        .mode("overwrite") \
        .option("mergeSchema", "true") \
        .saveAsTable(
            "new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata"
        )

    # --------------------------------------------------
    # VALID DATA RULES
    # --------------------------------------------------
    # Non China-TSR & Non Saudi Arabia:
    #   - sapcode is not NULL
    #   - exactly 10 chars
    #   - valid pattern (first 2 alpha + next 8 alphanumeric)
    #
    # China-TSR:
    #   - sapcode is not NULL
    #   - sapcode <= 10 chars
    #
    # Saudi Arabia:
    #   - sapcode is not NULL
    #   - exactly 10 chars (no alpha prefix requirement)
    # --------------------------------------------------

    proper_data_df = df.filter(
        (
            # CHINA-TSR exception
            (upper(trim(col("Affiliate"))) == "CHINA-TSR") &
            col("sapcode").isNotNull() &
            (length(trim(col("sapcode"))) <= 10)
        )
        |
        (
            # Saudi Arabia exception (no alpha prefix requirement)
            (upper(trim(col("Affiliate"))) == "SAUDI ARABIA") &
            col("sapcode").isNotNull() &
            (length(trim(col("sapcode"))) == 10)
        )
        |
        (
            # Other affiliates
            (upper(trim(col("Affiliate"))) != "CHINA-TSR") &
            (upper(trim(col("Affiliate"))) != "SAUDI ARABIA") &
            col("sapcode").isNotNull() &
            (length(trim(col("sapcode"))) == 10) &
            col("sapcode").rlike("^[A-Za-z]{2}[A-Za-z0-9]{8}$")
        )
    )

    # Final trim
    proper_data_df = proper_data_df.withColumn(
        "sapcode",
        trim(col("sapcode"))
    )

    display(proper_data_df)

    print(f"Valid rows: {proper_data_df.count()}")

    # Save valid rows (overwrite to prevent duplicates on re-run)
    proper_data_df.write.format("delta") \
        .mode("overwrite") \
        .option("mergeSchema", "true") \
        .saveAsTable(
            "new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda"
        )

# COMMAND ----------

# DBTITLE 1,checking specific columns needed for dim target
# MAGIC %sql
# MAGIC SELECT
# MAGIC     sapcode,
# MAGIC     Zone,
# MAGIC     SubZone,
# MAGIC     CountryCode,
# MAGIC     AXIS as StationLocationType,
# MAGIC     TerritoryManager as BusinessLeader,
# MAGIC     ShopActivity as StoreType,
# MAGIC     ShopConceptPartnerName as Corner,
# MAGIC     ShopConceptContractType AS ConceptsShopContract,
# MAGIC     ShopSize,
# MAGIC     RestaurantOrFoodConcept AS ConceptsFoodContract,
# MAGIC     ConceptsShopContract AS ShopConceptPartnerContractType,
# MAGIC     WashBrand as CarWashBrand,
# MAGIC     WashConcept as CarWashConcept,
# MAGIC     WashAccessories as ConceptWashAccessories,
# MAGIC     ServicesConcept,
# MAGIC     Created as created_at --,
# MAGIC     --modified_at
# MAGIC FROM
# MAGIC     new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda

# COMMAND ----------

# MAGIC %sql
# MAGIC select sapcode,count(sapcode) FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda
# MAGIC group by sapcode having count(sapcode) > 1;

# COMMAND ----------

# DBTITLE 1,Rejected records breakdown
# MAGIC %sql
# MAGIC -- ========== REJECTED RECORDS SUMMARY ==========
# MAGIC SELECT 'Total Rejected' AS metric, COUNT(*) AS cnt
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata
# MAGIC UNION ALL
# MAGIC SELECT 'NULL sapcode', COUNT(*)
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata
# MAGIC WHERE sapcode IS NULL
# MAGIC UNION ALL
# MAGIC SELECT 'sapcode length > 10', COUNT(*)
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata
# MAGIC WHERE LENGTH(TRIM(sapcode)) > 10
# MAGIC UNION ALL
# MAGIC SELECT 'Non China-TSR: sapcode != 10 chars', COUNT(*)
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata
# MAGIC WHERE UPPER(TRIM(Affiliate)) != 'CHINA-TSR' AND LENGTH(TRIM(sapcode)) != 10
# MAGIC UNION ALL
# MAGIC SELECT 'Non China-TSR: invalid pattern', COUNT(*)
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata
# MAGIC WHERE UPPER(TRIM(Affiliate)) != 'CHINA-TSR' AND NOT sapcode RLIKE '^[A-Za-z]{2}[A-Za-z0-9]{8}$'
# MAGIC UNION ALL
# MAGIC -- Only count CountryCode mismatch for records that PASS length=10 AND valid pattern
# MAGIC SELECT 'Non China-TSR: CountryCode mismatch (pattern valid)', COUNT(*)
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata
# MAGIC WHERE UPPER(TRIM(Affiliate)) != 'CHINA-TSR'
# MAGIC   AND LENGTH(TRIM(sapcode)) = 10
# MAGIC   AND sapcode RLIKE '^[A-Za-z]{2}[A-Za-z0-9]{8}$'
# MAGIC   AND UPPER(SUBSTRING(TRIM(sapcode), 1, 2)) != UPPER(TRIM(CountryCode))

# COMMAND ----------

# DBTITLE 1,Rejected records sample
# MAGIC %sql
# MAGIC -- ========== REJECTED RECORDS WITH REJECTION REASONS ==========
# MAGIC SELECT sapcode, Affiliate, CountryCode, Zone, SubZone,
# MAGIC        LENGTH(TRIM(sapcode)) AS sapcode_len,
# MAGIC        CONCAT_WS(' | ',
# MAGIC            CASE WHEN sapcode IS NULL THEN 'NULL sapcode' END,
# MAGIC            CASE WHEN LENGTH(TRIM(sapcode)) > 10 THEN 'sapcode length > 10' END,
# MAGIC            CASE WHEN UPPER(TRIM(Affiliate)) != 'CHINA-TSR' AND LENGTH(TRIM(sapcode)) != 10 THEN 'sapcode != 10 chars' END,
# MAGIC            CASE WHEN UPPER(TRIM(Affiliate)) != 'CHINA-TSR' AND NOT sapcode RLIKE '^[A-Za-z]{2}[A-Za-z0-9]{8}$' THEN 'invalid pattern' END,
# MAGIC            CASE WHEN UPPER(TRIM(Affiliate)) != 'CHINA-TSR' AND UPPER(SUBSTRING(TRIM(sapcode), 1, 2)) != UPPER(TRIM(CountryCode)) THEN 'CountryCode mismatch' END,
# MAGIC            CASE WHEN UPPER(TRIM(Affiliate)) = 'CHINA-TSR' AND LENGTH(TRIM(sapcode)) > 10 THEN 'China-TSR sapcode > 10' END
# MAGIC        ) AS rejection_reason
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata

# COMMAND ----------

# DBTITLE 1,Valid records summary
# MAGIC %sql
# MAGIC -- ========== VALID RECORDS SUMMARY ==========
# MAGIC SELECT 'Total Valid' AS metric, COUNT(*) AS cnt
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda
# MAGIC UNION ALL
# MAGIC SELECT 'China-TSR valid', COUNT(*)
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda
# MAGIC WHERE UPPER(TRIM(Affiliate)) = 'CHINA-TSR'
# MAGIC UNION ALL
# MAGIC SELECT 'Non China-TSR valid', COUNT(*)
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda
# MAGIC WHERE UPPER(TRIM(Affiliate)) != 'CHINA-TSR'

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda where sapcode="MQ111SDG04"