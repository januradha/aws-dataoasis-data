# Databricks notebook source
import os
import re
import zipfile
from datetime import datetime


# source_base      = "s3a://odp-aws-dls3-eu-central-1-p-sources/BBL/RAW/Global/Receipt/IN/"
# destination_base = "s3a://odp-aws-dls3-eu-central-1-p-apps/rdh/private/BBL/BBL_IN/"
# archive_base     = "s3a://odp-aws-dls3-eu-central-1-p-sources/BBL/RAW/Global/Receipt/OLD/"

source_base      = "s3://odp-aws-dls3-eu-central-1-a-sources/BBL/RAW/Global/Receipt/IN/"
destination_base = "s3://odp-aws-dls3-eu-central-1-a-apps/rdh/private/BBL/IN/"
archive_base     = "s3://odp-aws-dls3-eu-central-1-a-sources/BBL/RAW/Global/Receipt/OLD/"

files = dbutils.fs.ls(source_base)
zip_files = [f.path for f in files if f.path.endswith(".zip")]

print("ZIP files found:", zip_files)

if zip_files:

    for zip_path in zip_files:

        filename = os.path.basename(zip_path)
        print(f"\n Processing ZIP: {filename}")

        # Extract timestamp
        match = re.search(r'\.(\d{14})\.zip$', filename)
        if not match:
            print(f" Skipping invalid ZIP name: {filename}")
            continue

        timestamp = match.group(1)
        dt = datetime.strptime(timestamp[:8], "%Y%m%d")
        yyyy, mm, dd = dt.strftime("%Y"), dt.strftime("%m"), dt.strftime("%d")

        archive_path = f"{archive_base}{yyyy}/{mm}/{dd}/{filename}"

        # Copy ZIP to local temp
        local_zip = f"/dbfs/tmp/{filename}"
        extract_dir = f"/dbfs/tmp/{filename.replace('.zip','')}"

        # Clean previous folder
        dbutils.fs.rm(f"file:{extract_dir}", recurse=True)
        os.makedirs(extract_dir, exist_ok=True)

        print(" Copying ZIP to DBFS...")
        dbutils.fs.cp(zip_path, f"file:{local_zip}")

        #  CHECK IF FILE IS A VALID ZIP BEFORE OPENING
        try:
            with zipfile.ZipFile(local_zip, "r") as z:
                bad = z.testzip()
                if bad:
                    print(f"Corrupted file inside ZIP: {bad}")
                    raise zipfile.BadZipFile("Corrupted internal file.")
                print(" Extracting ZIP...")
                z.extractall(extract_dir)

        except zipfile.BadZipFile:
            print(f" ERROR: {filename} is NOT a valid ZIP. Skipping it.")
            
            # Optionally archive it as BAD ZIP
            bad_zip_path = f"{archive_base}{yyyy}/{mm}/{dd}/BAD_{filename}"
            dbutils.fs.mkdirs(f"{archive_base}{yyyy}/{mm}/{dd}/")
            dbutils.fs.cp(zip_path, bad_zip_path)
            
            dbutils.fs.rm(zip_path)   # remove bad file from IN
            continue  # move to next file

        # Destination folder
        dest_folder = f"{destination_base}{filename.replace('.zip','')}/"
        print(" Uploading extracted files to:", dest_folder)

        for root, dirs, files in os.walk(extract_dir):
            for fname in files:
                local_file_path = os.path.join(root, fname)
                relative_path = os.path.relpath(local_file_path, extract_dir)
                dest_path = dest_folder + relative_path

                # create folder
                dbutils.fs.mkdirs(os.path.dirname(dest_path))
                dbutils.fs.cp(f"file:{local_file_path}", dest_path)
                print("    Uploaded:", dest_path)

        # Archive original ZIP
        dbutils.fs.mkdirs(f"{archive_base}{yyyy}/{mm}/{dd}/")
        dbutils.fs.cp(zip_path, archive_path)

        # Remove from IN
        dbutils.fs.rm(zip_path)

        # Cleanup
        os.remove(local_zip)
        dbutils.fs.rm(f"file:{extract_dir}", recurse=True)

        print(f" Completed: {filename}")

    print("\n DONE — All valid ZIPs processed.")

else:
    raise Exception(f"Source folder is empty: {source_base}")

