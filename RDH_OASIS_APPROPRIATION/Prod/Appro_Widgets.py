# Databricks notebook source
# ============================================================
# Appro_Widgets - Centralized widget definitions
# Usage: %run ./Appro_Widgets (in notebooks in same folder)
# ============================================================

# --- Common ---
dbutils.widgets.text("filter_month", "202606", "Filter Month (YYYYMM)")

# --- S3 Raw to S3 Apps ---
dbutils.widgets.text("raw_bucket", "odp-aws-dls3-eu-central-1-p-sources", "S3 Raw Bucket")
dbutils.widgets.text("raw_source_prefix", "OASIS/RAW/Global/Receipt/IN/NTT_APPROPRIATION/", "S3 Raw Source Prefix")
dbutils.widgets.text("raw_archive_folder", "OASIS/RAW/Global/Receipt/OLD/NTT_APPROPRIATION", "S3 Raw Archive Folder")

# --- S3 Apps to Bronze ---
dbutils.widgets.text("s3_base_path", "s3://odp-aws-dls3-eu-central-1-p-apps/rdh/private/OASIS/NTT_APPROPRIATION/", "S3 Apps Base Path")

# --- Bronze ---
dbutils.widgets.text("source_schema", "new_mobilities_and_marketing.ba_retaildatahub__p__appropriation_bronze", "Source Schema (_p_ Bronze)")
dbutils.widgets.text("target_bronze_schema", "new_mobilities_and_marketing.ba_retaildatahub__p__bronze", "Target Bronze Schema")
dbutils.widgets.text("target_bronze_table", "new_mobilities_and_marketing.ba_retaildatahub__p__bronze.appropriation_consolidated", "Target Bronze Table")

# --- Silver ---
dbutils.widgets.text("source_table", "new_mobilities_and_marketing.ba_retaildatahub__p__bronze.appropriation_consolidated", "Source Bronze Table")
dbutils.widgets.text("target_silver_schema", "new_mobilities_and_marketing.ba_retaildatahub__p__silver", "Target Silver Schema")
dbutils.widgets.text("target_table_with_sap", "Appropriation_Silver", "Silver Table (SAP Not Null)")
dbutils.widgets.text("target_table_without_sap", "Appropriation_Silver_Null_Sap", "Silver Table (SAP Null)")

# --- Gold ---
dbutils.widgets.text("target_gold_table", "new_mobilities_and_marketing.ba_retaildatahub__p__gold.Appropriation_Gold", "Target Gold Table")
dbutils.widgets.text("target_gold_table_null_sap", "new_mobilities_and_marketing.ba_retaildatahub__p__gold.Appropriation_Gold_Null_Sap", "Gold Table (SAP Null)")

# --- SFTP to S3 (Qual Output to Source Bucket) ---
dbutils.widgets.text("s3_destination", "s3://odp-aws-dls3-eu-central-1-p-sources/OASIS/RAW/Global/Receipt/IN/NTT_APPROPRIATION/", "S3 Destination Path")
dbutils.widgets.text("sftp_source_dir", "/DASHBOARD/Prod_output/", "SFTP Source Directory")
dbutils.widgets.text("sftp_archive_dir", "/DASHBOARD/Prod_archive/", "SFTP Archive Directory")
dbutils.widgets.text("cutoff_date", "20250101000000", "Cutoff Date (YYYYMMDDHHmmss)")
dbutils.widgets.text("max_retries", "3", "Max Retries")

print("All Appropriation widgets loaded successfully")