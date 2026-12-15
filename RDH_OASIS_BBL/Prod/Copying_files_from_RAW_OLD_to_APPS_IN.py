# Databricks notebook source
import os
import re
import zipfile

# Source S3 root
source_root = "s3a://odp-aws-dls3-eu-central-1-p-sources/BBL/RAW/Global/Receipt/OLD/2025/12/"

# Destination S3 folder
destination_root = "s3a://odp-aws-dls3-eu-central-1-p-apps/rdh/private/BBL/BBL_IN/"

# Folders to scan
day_folders = ["26", "27", "28"]

# Filter months YYYYMM
start_yyyymm = 202407
end_yyyymm   = 202506

# Strict filename pattern
# Must start with YYYYMM_BBL-FR_VTE_VENTES and end with .<timestamp>.zip
pattern = re.compile(r'^(?P<yyyymm>\d{6})_BBL-FR_VTE_VENTES\.\d{14}\.zip$')

for day in day_folders:
    source_path = f"{source_root}{day}/"
    print(f"\nScanning folder: {source_path}")

    try:
        files = dbutils.fs.ls(source_path)
    except Exception as e:
        print(f"Cannot access {source_path}: {e}")
        continue

    for f in files:
        filename = os.path.basename(f.path)

        match = pattern.match(filename)
        if not match:
            continue  # Skip files not matching the strict pattern

        yyyymm = int(match.group("yyyymm"))
        if not (start_yyyymm <= yyyymm <= end_yyyymm):
            print(f"Skipped {filename} (month out of range)")
            continue

        print(f"\nProcessing ZIP: {filename}")

        local_zip = f"/dbfs/tmp/{filename}"
        extract_dir = f"/dbfs/tmp/{filename.replace('.zip','')}"

        # Cleanup previous extraction if exists
        dbutils.fs.rm(f"file:{extract_dir}", recurse=True)
        os.makedirs(extract_dir, exist_ok=True)

        # Copy ZIP locally
        dbutils.fs.cp(f.path, f"file:{local_zip}")

        # Unzip
        try:
            with zipfile.ZipFile(local_zip, "r") as z:
                bad_file = z.testzip()
                if bad_file:
                    print(f"Corrupted file in ZIP: {bad_file}. Skipping.")
                    continue
                z.extractall(extract_dir)
        except zipfile.BadZipFile:
            print(f"{filename} is not a valid ZIP. Skipping.")
            continue

        # Destination folder for this ZIP
        dest_folder = f"{destination_root}{filename.replace('.zip','')}/"

        # Walk through extracted files and copy to destination
        for root, _, files_in_dir in os.walk(extract_dir):
            for file_in_dir in files_in_dir:
                local_file_path = os.path.join(root, file_in_dir)
                relative_path = os.path.relpath(local_file_path, extract_dir)
                dest_path = dest_folder + relative_path

                dbutils.fs.mkdirs(os.path.dirname(dest_path))
                dbutils.fs.cp(f"file:{local_file_path}", dest_path)

        # Delete original ZIP from source
        dbutils.fs.rm(f.path)

        # Cleanup local files
        os.remove(local_zip)
        dbutils.fs.rm(f"file:{extract_dir}", recurse=True)

        print(f"✔ Completed: {filename}")

print("\nALL MATCHING ZIP FILES UNZIPPED AND PLACED SUCCESSFULLY")

