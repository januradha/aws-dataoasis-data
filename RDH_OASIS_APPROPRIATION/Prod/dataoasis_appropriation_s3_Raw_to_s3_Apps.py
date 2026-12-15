# Databricks notebook source
# DBTITLE 1,Load Widgets
# MAGIC %run ./Appro_Widgets

# COMMAND ----------

# DBTITLE 1,S3 Raw to S3 Apps File Mover
import logging

# --------------------------------------------------
# Logging
# --------------------------------------------------
logger = logging.getLogger("s3_file_mover")
logger.setLevel(logging.INFO)
if not logger.handlers:
    logger.addHandler(logging.StreamHandler())

# --------------------------------------------------
# CONFIG (from Widgets)
# --------------------------------------------------
raw_bucket = dbutils.widgets.get("raw_bucket")
raw_source_prefix = dbutils.widgets.get("raw_source_prefix")
raw_archive_folder = dbutils.widgets.get("raw_archive_folder")

source_path = f"s3a://{raw_bucket}/{raw_source_prefix}"
destination_path = dbutils.widgets.get("s3_base_path").rstrip("/")
archive_path = f"s3a://{raw_bucket}/{raw_archive_folder}"

logger.info("Starting S3 file movement job")
logger.info(f"Source      : {source_path}")
logger.info(f"Destination : {destination_path}")
logger.info(f"Archive     : {archive_path}")

# --------------------------------------------------
# Process files
# --------------------------------------------------
files_processed = 0

try:
    for file_info in dbutils.fs.ls(source_path):
        filename = file_info.name

        # Only CSV files
        if not filename.lower().endswith(".csv"):
            continue

        source_file = file_info.path  # full s3:// URI

        # Extract country code (KE from KE_20250911033042.csv)
        country = filename.split("_")[0]

        dest_file    = f"{destination_path}/{country}/IN/{filename}"
        archive_file = f"{archive_path}/{filename}"

        # Copy to APPS bucket
        dbutils.fs.cp(source_file, dest_file)
        logger.info(f"Copied    → {dest_file}")

        # Copy to archive in RAW bucket
        dbutils.fs.cp(source_file, archive_file)

        # Delete original from source
        dbutils.fs.rm(source_file)
        logger.info(f"Archived  → {archive_file}")
        logger.info(f"Deleted   : {source_file}")

        files_processed += 1

except Exception as e:
    logger.error("ERROR while processing files", exc_info=True)
    raise

logger.info(f"Job complete. Files processed: {files_processed}")
