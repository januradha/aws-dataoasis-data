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

# MAGIC %run ./SDA_sharepoint_utils.py

# COMMAND ----------


import pandas as pd
import csv, io

# --- SharePoint credentials ---
SCOPE_NAME = "suivisis-secrets"
tenant_id    = dbutils.secrets.get(scope=SCOPE_NAME, key="tenant_id")
client_id    = dbutils.secrets.get(scope=SCOPE_NAME, key="client_id")
client_secret = dbutils.secrets.get(scope=SCOPE_NAME, key="client_secret")

# --- Connect to SharePoint and fetch SuiviSISData list ---
site_url = "https://totalworkplace.sharepoint.com/sites/SuiviSIS"
graph_client = SharePointGraphClient(site_url, tenant_id, client_id, client_secret)
items = graph_client.get_list_items("SuiviSISData")
pdf = pd.DataFrame(items)
print(f"Fetched {len(pdf)} records from SharePoint")

# --- Write CSV to S3 ---
base_path = 's3://odp-aws-dls3-eu-central-1-a-apps/rdh/private/'
output_path = f"{base_path}OASIS/referential/inputs/SuiviSIS.csv"
csv_buffer = io.StringIO()
pdf.to_csv(csv_buffer, index=False, quoting=csv.QUOTE_ALL)
dbutils.fs.put(output_path, csv_buffer.getvalue(), overwrite=True)
print(f"CSV written to: {output_path}")

# --- Populate station_data --- 
station_data = []
for file in dbutils.fs.ls(output_path):
    station_data.append(file.path)
#print(station_data)

# COMMAND ----------

print(station_data)

# COMMAND ----------

# DBTITLE 1,Check null CountryCode in source
from pyspark.sql.functions import col

# df = (

#     spark.read
#     .option("header", "true")
#     .option("delimiter", ",")
#     .option("quote", '"')
#     .csv(station_data)
# )

# display(df)

for file in station_data:
    
#    df = spark.read.csv(file, header=True, sep=',')   #, quote=\"")
    df = (spark.read.option("header", "true")   
     .option("delimiter", ",")        
     .option("quote", "\"")
     .option("escape", '"')
     .option("multiLine", "true")   # Handles embedded line breaks              
     .csv(file))
    columns_to_keep = ['Title','Affiliate','Zone','TerritoryManager','SubZone','BusinessModel','SAPName','GPSLatitude','GPSLongitude','SiteMail','Created','Modified']
    columns = ['sapcode','affiliate','zone','territorymanager','subzone','managementmode','site','latitude','longitude','sitemail','created_at','modified_at']
    df = df.select(columns_to_keep)
    df = df.select([col(old).alias(new) for old, new in zip(columns_to_keep, columns)])
    #df.unpersist()  # Clear any previous cache if needed

#display(df)

# Check for null CountryCode in source file
null_countrycode_df = df.filter(col("CountryCode").isNull())
null_count = null_countrycode_df.count()
print(f"Records with NULL CountryCode: {null_count}")
if null_count > 0:
    display(null_countrycode_df)

# COMMAND ----------

for file in station_data:
    
#    df = spark.read.csv(file, header=True, sep=',')   #, quote=\"")
    df = (spark.read.option("header", "true")   
     .option("delimiter", ",")        
     .option("quote", "\"")
     .option("escape", '"')
     .option("multiLine", "true")   # Handles embedded line breaks              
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
    #display(reject_df)
    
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

    #display(proper_data_df)

    print(f"Valid rows: {proper_data_df.count()}")

    # saving rejected stationdata rows into reject table
    reject_df.write.format("delta") \
        .mode("overwrite") \
        .option("mergeSchema", "true") \
        .saveAsTable(
            "new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata"
        )
    
    #get the list of valid stationdata information which meets the business rules 
    proper_data_df = df.filter(
    ((length(trim(df["sapcode"])) == 10) & (df["sapcode"].isNotNull())) 
    & (~lower(col("affiliate")).isin(filtered_affiliates)))

    #removing trim
    proper_data_df = proper_data_df.withColumn('sapcode', trim(col('sapcode')))
    
    #Valid stationdata which excludes duplicated sapcodes if any
    #proper_data_df = proper_data_df.join(dups_df , proper_data_df["sapcode"] == dups_df["sapcode"], 'anti')
    
    #display(proper_data_df)
    # Save valid rows (overwrite to prevent duplicates on re-run)
    proper_data_df.write.format("delta") \
        .mode("overwrite") \
        .option("mergeSchema", "true") \
        .saveAsTable(
            "new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda"
        )

# COMMAND ----------

# MAGIC %skip
# MAGIC %sql
# MAGIC DROP TABLE new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata;  
# MAGIC DROP TABLE new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda; 
# MAGIC

# COMMAND ----------

# DBTITLE 1,truncate source bronzes
# MAGIC %skip
# MAGIC %sql
# MAGIC TRUNCATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata;  
# MAGIC TRUNCATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda; 
# MAGIC

# COMMAND ----------

# DBTITLE 1,Load into bronze
# MAGIC %skip
# MAGIC from pyspark.sql.functions import col, trim, upper, length, substring, regexp_replace
# MAGIC
# MAGIC for file in station_data:
# MAGIC
# MAGIC     # Read CSV file
# MAGIC     df = (
# MAGIC         spark.read
# MAGIC         .option("header", "true")
# MAGIC         .option("delimiter", ",")
# MAGIC         .option("quote", "\"")
# MAGIC         .csv(file)
# MAGIC     )
# MAGIC
# MAGIC     display(df)
# MAGIC
# MAGIC     # Rename columns with invalid characters for Delta
# MAGIC     df = df.withColumnRenamed("Created By", "Created_By")
# MAGIC     df = df.withColumnRenamed("Modified By", "Modified_By")
# MAGIC
# MAGIC     # Rename Title column to sapcode
# MAGIC     df = df.withColumnRenamed("Title", "sapcode")
# MAGIC
# MAGIC     # Clean sapcode
# MAGIC     df = df.withColumn("sapcode", regexp_replace(col("sapcode"), "[\\r\\n]", ""))
# MAGIC     df = df.withColumn("sapcode", trim(col("sapcode")))
# MAGIC     df = df.withColumn("sapcode", regexp_replace(col("sapcode"), "\u00A0", ""))
# MAGIC
# MAGIC     print(f"Total records from file: {df.count()}")
# MAGIC
# MAGIC     # Deduplicate by sapcode
# MAGIC     df = df.dropDuplicates(["sapcode"])
# MAGIC
# MAGIC     print(f"After deduplication: {df.count()}")
# MAGIC
# MAGIC     display(df)
# MAGIC     # --------------------------------------------------
# MAGIC     # REJECT RULES
# MAGIC     # --------------------------------------------------
# MAGIC     # 1. sapcode is NULL
# MAGIC     # 2. sapcode length > 10
# MAGIC     # 3. Non China-TSR & Non Saudi Arabia:
# MAGIC     #       - sapcode length != 10
# MAGIC     #       - invalid pattern (first 2 alpha + next 8 alphanumeric)
# MAGIC     # 4. China-TSR:
# MAGIC     #       - sapcode length > 10
# MAGIC     # 5. Saudi Arabia:
# MAGIC     #       - sapcode length != 10
# MAGIC     #       (no alpha prefix requirement)
# MAGIC     # --------------------------------------------------
# MAGIC
# MAGIC     reject_df = df.filter(
# MAGIC         col("sapcode").isNull() |
# MAGIC         (length(trim(col("sapcode"))) > 10) |
# MAGIC         (
# MAGIC             (upper(trim(col("Affiliate"))) != "CHINA-TSR") &
# MAGIC             (upper(trim(col("Affiliate"))) != "SAUDI ARABIA") &
# MAGIC             (
# MAGIC                 (length(trim(col("sapcode"))) != 10) |
# MAGIC                 (~col("sapcode").rlike("^[A-Za-z]{2}[A-Za-z0-9]{8}$"))
# MAGIC             )
# MAGIC         ) |
# MAGIC         (
# MAGIC             (upper(trim(col("Affiliate"))) == "CHINA-TSR") &
# MAGIC             (length(trim(col("sapcode"))) > 10)
# MAGIC         ) |
# MAGIC         (
# MAGIC             (upper(trim(col("Affiliate"))) == "SAUDI ARABIA") &
# MAGIC             (length(trim(col("sapcode"))) != 10)
# MAGIC         )
# MAGIC     )
# MAGIC
# MAGIC     display(reject_df)
# MAGIC
# MAGIC     print(f"Rejected rows: {reject_df.count()}")
# MAGIC
# MAGIC     # Save rejected rows (overwrite to prevent duplicates on re-run)
# MAGIC     reject_df.write.format("delta") \
# MAGIC         .mode("overwrite") \
# MAGIC         .option("mergeSchema", "true") \
# MAGIC         .saveAsTable(
# MAGIC             "new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata"
# MAGIC         )
# MAGIC
# MAGIC     # --------------------------------------------------
# MAGIC     # VALID DATA RULES
# MAGIC     # --------------------------------------------------
# MAGIC     # Non China-TSR & Non Saudi Arabia:
# MAGIC     #   - sapcode is not NULL
# MAGIC     #   - exactly 10 chars
# MAGIC     #   - valid pattern (first 2 alpha + next 8 alphanumeric)
# MAGIC     #
# MAGIC     # China-TSR:
# MAGIC     #   - sapcode is not NULL
# MAGIC     #   - sapcode <= 10 chars
# MAGIC     #
# MAGIC     # Saudi Arabia:
# MAGIC     #   - sapcode is not NULL
# MAGIC     #   - exactly 10 chars (no alpha prefix requirement)
# MAGIC     # --------------------------------------------------
# MAGIC
# MAGIC     proper_data_df = df.filter(
# MAGIC         (
# MAGIC             # CHINA-TSR exception
# MAGIC             (upper(trim(col("Affiliate"))) == "CHINA-TSR") &
# MAGIC             col("sapcode").isNotNull() &
# MAGIC             (length(trim(col("sapcode"))) <= 10)
# MAGIC         )
# MAGIC         |
# MAGIC         (
# MAGIC             # Saudi Arabia exception (no alpha prefix requirement)
# MAGIC             (upper(trim(col("Affiliate"))) == "SAUDI ARABIA") &
# MAGIC             col("sapcode").isNotNull() &
# MAGIC             (length(trim(col("sapcode"))) == 10)
# MAGIC         )
# MAGIC         |
# MAGIC         (
# MAGIC             # Other affiliates
# MAGIC             (upper(trim(col("Affiliate"))) != "CHINA-TSR") &
# MAGIC             (upper(trim(col("Affiliate"))) != "SAUDI ARABIA") &
# MAGIC             col("sapcode").isNotNull() &
# MAGIC             (length(trim(col("sapcode"))) == 10) &
# MAGIC             col("sapcode").rlike("^[A-Za-z]{2}[A-Za-z0-9]{8}$")
# MAGIC         )
# MAGIC     )
# MAGIC
# MAGIC     # Final trim
# MAGIC     proper_data_df = proper_data_df.withColumn(
# MAGIC         "sapcode",
# MAGIC         trim(col("sapcode"))
# MAGIC     )
# MAGIC
# MAGIC     display(proper_data_df)
# MAGIC
# MAGIC     print(f"Valid rows: {proper_data_df.count()}")
# MAGIC
# MAGIC     # Save valid rows (overwrite to prevent duplicates on re-run)
# MAGIC     proper_data_df.write.format("delta") \
# MAGIC         .mode("overwrite") \
# MAGIC         .option("mergeSchema", "true") \
# MAGIC         .saveAsTable(
# MAGIC             "new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda"
# MAGIC         )

# COMMAND ----------

# MAGIC %sql
# MAGIC #DESCRIBE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda;

# COMMAND ----------

# DBTITLE 1,checking specific columns needed for dim target
# %sql
# SELECT
#     sapcode,
#     Zone,
#     SubZone,
#     CountryCode,
#     Affiliate,
#     SiteName,
#     Address,
#     ZipCode,
#     Town,
#     RegionOrProvince,
#     TerritoryManager as `Territory manager`,
#     GPSLatitude,
#     GPSLongitude,
#     SiteTel,
#     SiteMail,
#     DealerCode,
#     DealerName,
#     IsActiveSite,
#     IntermediateStatus,
#     Brand,
#     Segment,
#     BusinessModel,
#     Standalone,
#     ParkingPlaces,
#     MultiEnergies,
#     ContractMode,
#     TargetSIS,
#     TargetOASIS,
#     TargetFCCSolution,
#     OASISFAMILY,
#     EstimatedDateOfOASISInstallation,
#     OASISRevisedTargetDate,
#     OASISInstallationDate,
#     InstalledSolutionOnSite,
#     Status,
#     SolutionInstallationDate,
#     SolutionProvider,
#     SolutionRelease,
#     OPT,
#     Marque,
#     POSHPQuantity,
#     OasisPOSMobileQuantity,
#     LicenseFullWebBOS,
#     LicenseLocalAccount,
#     LicenseQSRFull,
#     LicenseCarServicesQSRlite,
#     CurrentHHTQuantity,
#     FutureHHTQuantity,
#     SystemOwner,
#     ConfigurationStatus,
#     IsAllPumpsConnectedToFCC,
#     Reason,
#     AutomaticTankGauging,
#     ATGProvider,
#     ATGModel,
#     ATGConnected,
#     ATGInstallationDate,
#     FuelCardProvider,
#     EPTHardware,
#     EPTModel,
#     EPTConnected,
#     EPTNumber,
#     PaymentLocation,
#     HOSInstalled,
#     HOSProvider,
#     WSMProvider,
#     InterfaceList,
#     TELECOM,
#     STARTBOXStatus,
#     EstimatedDateOfStartBoxInstallation,
#     RevisedDateOfStartBoxInstallation,
#     DateOfStartBoxInstallation,
#     RemediationWorksCompleted,
#     EstimatedDateOfRemediationWorks,
#     RevisedDateOfRemediationWorks,
#     DateOfRemediationWorks,
#     StationLocation as StationLocationType,
#     ShopActivity as StoreType,
#     ShopConcept,
#     ShopConceptPartnerName as Corner,
#     ShopConceptContractType as ConceptsShopContract,
#     ShopSize,
#     FreshProducts,
#     ShopConceptChangeDate,
#     InitialShopOpeningDate,
#     DoesTheAffiliateGetFeesFromThisShop,
#     FoodServicesActivity,
#     FoodServiceConceptNumber,
#     FoodServiceConcept,
#     FoodServiceConceptContractType as ConceptsFoodContract,
#     FoodServicePartnerName,
#     FoodServiceLocation,
#     DoesTheAffiliateGetFeesFromThisFoodService,
#     SurfaceConceptsFood,
#     HotBeverageActivity,
#     HotBeverageConcept,
#     HotBeverageConceptPartnerName,
#     CarServicesActivity,
#     CarServiceConcept,
#     CarServicesPartnerName,
#     DoesTheAffiliateGetFeesFromThisCarService,
#     CarwashActivity,
#     CarWashConcept as ConceptsWash,
#     CarWashBrand,
#     WashPartnerList,
#     JetwashNumber,
#     JetwashBrand,
#     JetwashSupplier,
#     RolloverNumber,
#     RolloverBrand,
#     RolloverSupplier,
#     HandWashNumber,
#     WashAccessories as ConceptWashAccessories,
#     DoesTheAffiliateGetFeesFromThisWash,
#     ServicesActivity,
#     ServicesConcept as ConceptsOtherServices,
#     Year1,
#     PotentialDevleopment1,
#     EstimatedCapex1,
#     CapexIncludedInBUOfDeclaredYear1,
#     EstimatedGMVCPerYear1,
#     openingDate1,
#     Year2,
#     PotentialDevleopment2,
#     EstimatedCapex2,
#     CapexIncludedInBUOfDeclaredYear2,
#     EstimatedGMVCPerYear2,
#     OpeningDate2,
#     Year3,
#     PotentialDevleopment3,
#     EstimatedCapex3,
#     CapexIncludedInBUOfDeclaredYear3,
#     EstimatedGMVCPerYear3,
#     OpeningDate3,
#     TAIR,
#     TAIRDate,
#     ID,
#     LoadRange,
#     Created,
#     Modified,
#     Created_By,
#     Modified_By
# FROM
#     new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda

# COMMAND ----------

# %sql
# select sapcode,count(sapcode) FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda
# group by sapcode having count(sapcode) > 1;

# COMMAND ----------

# DBTITLE 1,Rejected records breakdown
# %sql
# -- ========== REJECTED RECORDS SUMMARY ==========
# SELECT 'Total Rejected' AS metric, COUNT(*) AS cnt
# FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata
# UNION ALL
# SELECT 'NULL sapcode', COUNT(*)
# FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata
# WHERE sapcode IS NULL
# UNION ALL
# SELECT 'sapcode length > 10', COUNT(*)
# FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata
# WHERE LENGTH(TRIM(sapcode)) > 10
# UNION ALL
# SELECT 'Non China-TSR: sapcode != 10 chars', COUNT(*)
# FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata
# WHERE UPPER(TRIM(Affiliate)) != 'CHINA-TSR' AND LENGTH(TRIM(sapcode)) != 10
# UNION ALL
# SELECT 'Non China-TSR: invalid pattern', COUNT(*)
# FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata
# WHERE UPPER(TRIM(Affiliate)) != 'CHINA-TSR' AND NOT sapcode RLIKE '^[A-Za-z]{2}[A-Za-z0-9]{8}$'
# UNION ALL
# -- Only count CountryCode mismatch for records that PASS length=10 AND valid pattern
# SELECT 'Non China-TSR: CountryCode mismatch (pattern valid)', COUNT(*)
# FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata
# WHERE UPPER(TRIM(Affiliate)) != 'CHINA-TSR'
#   AND LENGTH(TRIM(sapcode)) = 10
#   AND sapcode RLIKE '^[A-Za-z]{2}[A-Za-z0-9]{8}$'
#   AND UPPER(SUBSTRING(TRIM(sapcode), 1, 2)) != UPPER(TRIM(CountryCode))

# COMMAND ----------

# DBTITLE 1,Rejected records sample
# %sql
# -- ========== REJECTED RECORDS WITH REJECTION REASONS ==========
# SELECT sapcode, Affiliate, CountryCode, Zone, SubZone,
#        LENGTH(TRIM(sapcode)) AS sapcode_len,
#        CONCAT_WS(' | ',
#            CASE WHEN sapcode IS NULL THEN 'NULL sapcode' END,
#            CASE WHEN LENGTH(TRIM(sapcode)) > 10 THEN 'sapcode length > 10' END,
#            CASE WHEN UPPER(TRIM(Affiliate)) != 'CHINA-TSR' AND LENGTH(TRIM(sapcode)) != 10 THEN 'sapcode != 10 chars' END,
#            CASE WHEN UPPER(TRIM(Affiliate)) != 'CHINA-TSR' AND NOT sapcode RLIKE '^[A-Za-z]{2}[A-Za-z0-9]{8}$' THEN 'invalid pattern' END,
#            CASE WHEN UPPER(TRIM(Affiliate)) != 'CHINA-TSR' AND UPPER(SUBSTRING(TRIM(sapcode), 1, 2)) != UPPER(TRIM(CountryCode)) THEN 'CountryCode mismatch' END,
#            CASE WHEN UPPER(TRIM(Affiliate)) = 'CHINA-TSR' AND LENGTH(TRIM(sapcode)) > 10 THEN 'China-TSR sapcode > 10' END
#        ) AS rejection_reason
# FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.reject_global_stationdata

# COMMAND ----------

# DBTITLE 1,Valid records summary
# %sql
# -- ========== VALID RECORDS SUMMARY ==========
# SELECT 'Total Valid' AS metric, COUNT(*) AS cnt
# FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda
# UNION ALL
# SELECT 'China-TSR valid', COUNT(*)
# FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda
# WHERE UPPER(TRIM(Affiliate)) = 'CHINA-TSR'
# UNION ALL
# SELECT 'Non China-TSR valid', COUNT(*)
# FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda
# WHERE UPPER(TRIM(Affiliate)) != 'CHINA-TSR'