# Databricks notebook source
# MAGIC %pip install paramiko

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import time
import logging
import os
import boto3

# =========================
# LOGGER
# =========================
logger = logging.getLogger("raw_to_app_job")
logger.setLevel(logging.INFO)
if not logger.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s'))
    logger.addHandler(handler)

logger.propagate = False

# =========================
# BUCKET PATH
# =========================
raw_bucket = "s3://odp-aws-dls3-eu-central-1-p-sources"
source_prefix = "/OASIS/RAW/Global/Receipt/IN/NTT/"

apps_bucket = "s3://odp-aws-dls3-eu-central-1-p-apps"
destination_folder = "/rdh/private/OASIS/NTT/"

archive_folder = "/OASIS/RAW/Global/Receipt/OLD/NTT/"

RAW_BUCKET_SOURCE_PATH = raw_bucket + source_prefix
APP_BUCKET_S3_DESTINATION_FOLDER = apps_bucket + destination_folder
RAW_BUCKET_ARCHIVE_DIR = raw_bucket + archive_folder

logger.info(f"RAW_BUCKET_SOURCE_PATH : {RAW_BUCKET_SOURCE_PATH}")
logger.info(f"APP_BUCKET_S3_DESTINATION_FOLDER : {APP_BUCKET_S3_DESTINATION_FOLDER}")
logger.info(f"RAW_BUCKET_ARCHIVE_DIR : {RAW_BUCKET_ARCHIVE_DIR}")

logger.info("\n")

# Workspace temp dir (accessible by both Python I/O and dbutils.fs.cp on shared clusters)
WORKSPACE_TMP = "/Workspace/Shared/RDH_OASIS_Main_Load_UC/_tmp"

# Only pick stock and margin files
EXCLUDE_TABLES = ['stockvaluation', 'fuelstockvariance', 'marginreport', 'inventorystock', 'stockadjustments']

# Create temp dir if it doesn't exist
os.makedirs(WORKSPACE_TMP, exist_ok=True)
# =========================
# CONFIG
# =========================
CHUNK_SIZE = 32768  # 32KB chunks for transfer
MAX_RETRIES = 3
BATCH_SIZE = 20  # Reconnect every N files proactively

# =========================
# EXTRACT COUNTRY FROM FILENAME
# =========================
def get_country_from_filename(file_name):
    """Extract country code from filename pattern: Type_COUNTRY_date.csv
    Example: Article_AO_20260512.csv -> AO
             Article_AO_20260408_01.csv -> AO
    Country is always the second part (index 1) after splitting by '_'.
    """
    parts = file_name.split('_')
    if len(parts) >= 3:
        return parts[1]
    return "UNKNOWN"


def is_exclude_file(file_name):
    """Check if file belongs to an exclude table.
    Extracts the table type from the first part of the filename (before first '_')
    and checks against EXCLUDE_TABLES (case-insensitive).
    Example: Stockvaluation_AO_20260512.csv -> Stockvaluation -> exclude
    """
    parts = file_name.split('_')
    if len(parts) >= 1:
        table_type = parts[0].lower()
        return table_type not in EXCLUDE_TABLES
    return False


def list_files_recursive(path):
    """Recursively list all files under a path, traversing subdirectories.
    Returns a list of FileInfo objects for actual files only.
    Structure expected: NTT/{country}/IN/{files}
    """
    all_files = []
    try:
        items = dbutils.fs.ls(path)
    except Exception as e:
        logger.info(f"Cannot list path '{path}': {e}")
        return all_files

    for item in items:
        if item.name.endswith('/'):
            # It's a directory - recurse into it
            all_files.extend(list_files_recursive(item.path))
        else:
            # It's a file
            all_files.append(item)

    return all_files


# =========================
# PROCESS AND ARCHIVE LOGIC
# =========================

def process_files(source_file_path, APP_BUCKET_S3_DESTINATION_FOLDER, file_name):
    # copy to apps
    country = get_country_from_filename(file_name)
    destination = f"{APP_BUCKET_S3_DESTINATION_FOLDER}{country}/IN/{file_name}"
    logger.info(f"Copying {source_file_path} to {destination}\n")
    dbutils.fs.cp(source_file_path, destination, recurse=True)

def archive_files(source_file_path, RAW_BUCKET_ARCHIVE_DIR, file_name):
    # archive to old folder
    archive = f"{RAW_BUCKET_ARCHIVE_DIR}{file_name}"
    logger.info(f"Archiving {source_file_path} to {archive}\n")
    dbutils.fs.cp(source_file_path, archive, recurse=True)
 

def delete_files(source_file_path):
    # delete original
    logger.info(f"Deleting {source_file_path}\n")
    dbutils.fs.rm(source_file_path, recurse=True)


# =========================
# MAIN LOGIC
# =========================

def copy_raw_to_app_s3():

    logger.info(f"\n=== MODE: LIVE ===")
    logger.info(f"Copying {RAW_BUCKET_SOURCE_PATH} to {APP_BUCKET_S3_DESTINATION_FOLDER} and archive to {RAW_BUCKET_ARCHIVE_DIR}\n")
    logger.info(f"Exclude tables: {EXCLUDE_TABLES}\n")

    files_to_process = []
    files_skipped = []

    # Recursively find all files under source path (traverses country/IN subdirectories)
    logger.info(f"Scanning source path recursively: {RAW_BUCKET_SOURCE_PATH}\n")
    source_files = list_files_recursive(RAW_BUCKET_SOURCE_PATH)

    if not source_files:
        logger.info(f"No files found in source path (including subdirectories): {RAW_BUCKET_SOURCE_PATH}\n")
        logger.info("Nothing to process. Exiting gracefully.\n")
        return

    logger.info(f"Found {len(source_files)} file(s) across all subdirectories.\n")

    for idx, file in enumerate(source_files):
        file_name = str(file.name)
        logger.info(f"========== PROCESSING '{file_name}' (from: {file.path}) ==========")
        logger.info(f"[{idx+1}/{len(source_files)}] {file_name}")

        # Filter: only process files matching allowed tables
        if not is_exclude_file(file_name):
            files_skipped.append(file_name)
            logger.info(f"SKIPPING '{file_name}' - not in allowed tables")
            continue

        files_to_process.append(file_name)
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                process_files(file.path, APP_BUCKET_S3_DESTINATION_FOLDER, file_name)
                archive_files(file.path, RAW_BUCKET_ARCHIVE_DIR, file_name)
                delete_files(file.path)
                logger.info("")
                break
            except Exception as e:
                logger.warning(f"Attempt {attempt}/{MAX_RETRIES} failed for '{file_name}': {e}")
                if attempt < MAX_RETRIES:
                    time.sleep(5 * attempt)
                else:
                    logger.error(f"Failed to process '{file_name}' after {MAX_RETRIES} attempts. Skipping.")

    # Summary
    logger.info(f"\n=== SUMMARY ===")
    logger.info(f"Files processed: {len(files_to_process)}")
    logger.info(f"Files skipped:   {len(files_skipped)}")
    if files_skipped:
        logger.info(f"Skipped files:   {files_skipped}")

copy_raw_to_app_s3()
