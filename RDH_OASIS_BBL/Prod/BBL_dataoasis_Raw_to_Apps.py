# Databricks notebook source
# DBTITLE 1,Unzip, Upload, Archive

import os
import re
import zipfile
import shutil
from datetime import datetime

# ============================================================================
# CONFIGURATION
# ============================================================================

source_base = "s3a://odp-aws-dls3-eu-central-1-p-sources/BBL/RAW/Global/Receipt/IN/"
destination_base = "s3a://odp-aws-dls3-eu-central-1-p-apps/rdh/private/BBL/BBL_IN/"
archive_base = "s3a://odp-aws-dls3-eu-central-1-p-sources/BBL/RAW/Global/Receipt/OLD/"

# UC Volume for temp storage - no file size limit, works on shared clusters
VOLUME_CATALOG = "new_mobilities_and_marketing"
VOLUME_SCHEMA = "ba_retaildatahub__d__bronze"
VOLUME_NAME = "tmp_extract"

TEMP_VOLUME = f"/Volumes/{VOLUME_CATALOG}/{VOLUME_SCHEMA}/{VOLUME_NAME}"

# Create volume if not exists (idempotent)
spark.sql(f"""
    CREATE VOLUME IF NOT EXISTS {VOLUME_CATALOG}.{VOLUME_SCHEMA}.{VOLUME_NAME}
""")

# Ensure temp volume folder is clean
try:
    dbutils.fs.rm(TEMP_VOLUME + "/_tmp", recurse=True)
except:
    pass
dbutils.fs.mkdirs(TEMP_VOLUME + "/_tmp")


files = dbutils.fs.ls(source_base)

zip_files = [
    f for f in files
    if f.path.lower().endswith(".zip")
]

print("=" * 100)
print(f"ZIP FILES FOUND : {len(zip_files)}")
print("=" * 100)


success_count = 0
fail_count = 0

for f in zip_files:

    filename = os.path.basename(f.path)

    print("\n" + "=" * 100)
    print(f"PROCESSING : {filename}")
    print("=" * 100)

    local_zip = None
    extract_dir = None

    try:

        file_size_gb = round(f.size / 1024 / 1024 / 1024, 2)
        print(f"Source Path : {f.path}")
        print(f"Size (GB)   : {file_size_gb}")


        match = re.search(r"\.(\d{14})\.zip$", filename)

        if not match:
            print(f"SKIPPED - Invalid filename format : {filename}")
            continue

        timestamp = match.group(1)

        file_date = datetime.strptime(
            timestamp[:8],
            "%Y%m%d"
        )

        yyyy = file_date.strftime("%Y")
        mm = file_date.strftime("%m")
        dd = file_date.strftime("%d")

        folder_name = filename[:-4]


        destination_folder = (
            destination_base +
            folder_name +
            "/"
        )

        archive_folder = (
            archive_base +
            yyyy + "/" +
            mm + "/" +
            dd + "/"
        )

        archive_file = (
            archive_folder +
            filename
        )

        print(f"Destination Folder : {destination_folder}")
        print(f"Archive File       : {archive_file}")



        local_zip = f"{TEMP_VOLUME}/_tmp/{filename}"
        extract_dir = f"{TEMP_VOLUME}/_tmp/{folder_name}"

        # Clean previous extraction if exists
        try:
            dbutils.fs.rm(extract_dir, recurse=True)
        except:
            pass
        os.makedirs(extract_dir, exist_ok=True)

        # --------------------------------------------------------------------
        # COPY ZIP TO UC VOLUME
        # --------------------------------------------------------------------

        print("Copying ZIP to UC Volume...")

        dbutils.fs.cp(
            f.path,
            local_zip
        )

        print("ZIP copied successfully")

        # --------------------------------------------------------------------
        # EXTRACT ZIP
        # --------------------------------------------------------------------

        print("Extracting ZIP...")

        with zipfile.ZipFile(local_zip, "r") as zf:

            # For files > 5GB, skip testzip() as it reads entire file again
            if file_size_gb <= 5:
                bad_file = zf.testzip()
                if bad_file:
                    raise Exception(
                        f"Corrupted file inside ZIP : {bad_file}"
                    )

            zf.extractall(extract_dir)

        print("ZIP extraction completed")

        # Remove zip from volume to free space
        os.remove(local_zip)
        local_zip = None
        print("ZIP removed from volume to free space")



        extracted_files = []

        for root, dirs, files_in_zip in os.walk(extract_dir):

            for file_name in files_in_zip:

                full_path = os.path.join(root, file_name)

                # Skip hidden/system files
                if file_name.startswith(".") or file_name.startswith("__"):
                    continue

                extracted_files.append(full_path)

        if len(extracted_files) == 0:
            raise Exception(
                "No files found after extraction"
            )

        print(f"Files extracted : {len(extracted_files)}")



        dbutils.fs.mkdirs(destination_folder)



        print("Copying all extracted files to destination...")

        for idx, extracted_file in enumerate(extracted_files, 1):

            dest_file_name = os.path.basename(extracted_file)
            destination_file = destination_folder + dest_file_name

            # Use volume path (relative from /Volumes/...)
            volume_file_path = extracted_file  # already a /Volumes/... path

            print(f"  [{idx}/{len(extracted_files)}] {dest_file_name}")

            dbutils.fs.cp(
                volume_file_path,
                destination_file
            )

        print(f"All {len(extracted_files)} file(s) copied successfully")



        print("Archiving ZIP...")

        dbutils.fs.mkdirs(archive_folder)

        dbutils.fs.cp(
            f.path,
            archive_file
        )

        print("ZIP archived successfully")



        dbutils.fs.rm(f.path)

        print("Source ZIP deleted")



        if extract_dir:
            try:
                shutil.rmtree(extract_dir)
            except:
                dbutils.fs.rm(extract_dir, recurse=True)
            extract_dir = None

        success_count += 1
        print("SUCCESS")

    except Exception as e:

        fail_count += 1
        print(f"FAILED : {str(e)}")

        # Cleanup on failure
        try:
            if local_zip and os.path.exists(local_zip):
                os.remove(local_zip)
            if extract_dir:
                try:
                    shutil.rmtree(extract_dir)
                except:
                    dbutils.fs.rm(extract_dir, recurse=True)
        except:
            pass

        continue



try:
    dbutils.fs.rm(TEMP_VOLUME + "/_tmp", recurse=True)
except:
    pass

print("\n" + "=" * 100)
print(f"ALL FILES PROCESSED")
print(f"Success : {success_count}")
print(f"Failed  : {fail_count}")
print("=" * 100)


