# Databricks notebook source
# DBTITLE 1,Cell 1
import os
import re
import json
import requests

# ==========================================================
# CONFIG
# ==========================================================

BASE_PATH = "s3://odp-aws-dls3-eu-central-1-p-apps/rdh/private/BBL"

INPUT_PATH = f"{BASE_PATH}/BBL_IN"

# Your Databricks Workflow Job ID
JOB_ID = 20889997374284

# Your Databricks Workspace URL
DATABRICKS_INSTANCE = "https://dbc-505e6b08-72a3.cloud.databricks.com"

# PAT TOKEN (stored securely in Databricks Secrets)
TOKEN = dbutils.secrets.get(scope="rdh-secrets", key="bbl-pipeline-pat")

# ==========================================================
# CHECK IF FILES/FOLDERS EXIST
# ==========================================================

remaining_folders = []

try:

    folders = dbutils.fs.ls(INPUT_PATH)

    for folder in folders:

        # Only directories
        if not folder.isDir():
            continue

        folder_name = os.path.basename(
            folder.path.rstrip('/')
        )

        # Skip archive folders
        if folder_name.lower() in ("old", "bbl_old"):
            continue

        # Only BBL folders
        if not folder_name.startswith("BBL"):
            continue

        # Example:
        # BBL-FR_TKV_LIGNETICKET.20251215060747

        match = re.search(
            r'\.(\d{8})\d{6}',
            folder_name
        )

        if match:

            remaining_folders.append(folder_name)

except Exception as e:

    print(f"FAILED TO READ INPUT PATH: {e}")

    raise

print("=" * 80)

print(f"REMAINING FOLDERS: {remaining_folders}")

print("=" * 80)

# ==========================================================
# RE-TRIGGER SAME PIPELINE
# ==========================================================

if remaining_folders:

    print("FILES STILL EXIST")

    print("TRIGGERING SAME PIPELINE AGAIN")

    url = f"{DATABRICKS_INSTANCE}/api/2.1/jobs/run-now"

    headers = {
        "Authorization": f"Bearer {TOKEN}",
        "Content-Type": "application/json"
    }

    payload = {
        "job_id": JOB_ID
    }

    response = requests.post(
        url,
        headers=headers,
        data=json.dumps(payload)
    )

    print("=" * 80)

    print("RESPONSE STATUS :", response.status_code)

    print("RESPONSE TEXT   :", response.text)

    print("=" * 80)

    # Optional failure handling
    if response.status_code != 200:

        raise Exception(
            f"FAILED TO TRIGGER PIPELINE: {response.text}"
        )

else:

    print("NO FILES REMAINING")

    print("PIPELINE COMPLETED")

    print("=" * 80)
