# Databricks notebook source
# MAGIC %md
# MAGIC ### S3 OUTPUT PATH:
# MAGIC - COCO - OUTPUT BASE PATH : /OASIS/COCO/
# MAGIC - CODO - OUTPUT BASE PATH : /OASIS/CODO/
# MAGIC - SDA - OASIS/referential/inputs/SuiviSIS.csv
# MAGIC - Segmentation - Global - BBL/GLOBAL_SEGMENATTION/GLOBAL/
# MAGIC - Segmentation - OASIS - BBL/GLOBAL_SEGMENATTION/OASIS/
# MAGIC - Segmentation - BBL - BBL/GLOBAL_SEGMENATTION/BBL/
# MAGIC ### SHAREPOINT PATH:
# MAGIC - CODO - /General/2 - SFS Performance/3 - Project Management/2 - Cadrage interne/Attributes SFS Mapping/CODO Data Source/Base_commerce_codo_v2.csv
# MAGIC - COCO - /General/2 - SFS Performance/3 - Project Management/2 - Cadrage interne/Attributes SFS Mapping/Argedis Data Source/coco_argedis_042026/arianeSample
# MAGIC - Segmentation - /General/2 - SFS Performance/3 - Project Management/2 - Cadrage interne/Catégories SFS Mapping Fabrice & Mélisa/Categories SFS Mondiale Goldbuild.xlsm
# MAGIC

# COMMAND ----------

# DBTITLE 1,IMPORTS
import pandas as pd
import json
import csv, io
from datetime import datetime, timezone
import msal
import requests
import os
import shutil
from urllib.parse import urlparse
from io import BytesIO

# COMMAND ----------

# MAGIC %run ../../../shared/sharepoint_utils

# COMMAND ----------

# DBTITLE 1,Create Widgets for parameters

dbutils.widgets.text(
    "sharepoint_source",
    # "COCO", 
    #"SDA",
    "CODO",
    "Stations source"
)

dbutils.widgets.text(
    "sharepoint_secret_scope",
    "relatilperformance-secrets",
    # "suivisis-secrets",
    "Databricks secret scope"
)
dbutils.widgets.text(
    "site_url",
    "https://totalworkplace.sharepoint.com/sites/RetailPerformance", #"https://totalworkplace.sharepoint.com/sites/SuiviSIS",
    "SharePoint site url",
)

dbutils.widgets.text(
    "apps_base_path",
    "s3://odp-aws-dls3-eu-central-1-a-apps/rdh/private/",
    "APP BASE PATH",
)

dbutils.widgets.text(
    "output_base_path",
    # "OASIS/COCO/arianeSample/", 
    #"OASIS/referential/inputs/SuiviSIS.csv", 
    "OASIS/CODO/",
    "OUTPUT BASE PATH",
)

# dbutils.widgets.text(
#     "SDA_output_base_path",
#     ""OASIS/referential/inputs/SuiviSIS.csv""
# )

# dbutils.widgets.text(
#     "COCO_output_base_path",
#     "/rdh/private/OASIS/COCO/"
# ) #update as per coco or codo

# dbutils.widgets.text(
#     "CODO_output_base_path",
#     "/rdh/private/OASIS/CODO/"
# ) #update as per coco or codo

# dbutils.widgets.text(
#     "site_url",
#     "https://totalworkplace.sharepoint.com/sites/RetailPerformance"
# )

# dbutils.widgets.text(
#     "COCO_SHAREPOINT_FOLDER_PATH",
#     "/General/2 - SFS Performance/3 - Project Management/2 - Cadrage interne/Attributes SFS Mapping/Argedis Data Source/coco_argedis_042026/arianeSample"
# )
# dbutils.widgets.text(
#     "CODO_SHAREPOINT_FILE_NAME",
#     "/General/2 - SFS Performance/3 - Project Management/2 - Cadrage interne/Attributes SFS Mapping/CODO Data Source/Base_commerce_codo_v2.csv"
# )

dbutils.widgets.text(
    "sharepoint_folder_path",
    # "/General/2 - SFS Performance/3 - Project Management/2 - Cadrage interne/Attributes SFS Mapping/Argedis Data Source/coco_argedis_042026/arianeSample"
    "/General/2 - SFS Performance/3 - Project Management/2 - Cadrage interne/Attributes SFS Mapping/CODO Data Source/Base_commerce_codo_v2.csv"
)

dbutils.widgets.text(
    "tmp_folder", 
    "/Workspace/tmp"
)

dbutils.widgets.text(
    "sheet_name", 
    "BBL Lev6-Global Lev5"
)


# COMMAND ----------

# DBTITLE 1,Get values from widgets
##### Sharepoint Details ######

sharepoint_source = dbutils.widgets.get("sharepoint_source")
print("Sharepoint Source is :", sharepoint_source)

sharepoint_scope =  dbutils.widgets.get("sharepoint_secret_scope")
print("Secret Scope is :", sharepoint_scope)

site_url =  dbutils.widgets.get("site_url")
print("site_url is :", site_url)

sheet_name =  dbutils.widgets.get("sheet_name")
print("sheet_name is :", sheet_name)

# File Configuration
apps_base_path =  dbutils.widgets.get("apps_base_path")
output_base_path =  dbutils.widgets.get("output_base_path")

try:
    timestamp = datetime.now(
    timezone.utc
    ).strftime("%Y%m%d-%H%M%S")
    if sharepoint_source in ["SDA"]:
        print(apps_base_path)
        print(output_base_path)
        output_file_path = (
            f"{apps_base_path.rstrip('/')}/"
            f"{output_base_path.rsplit('.', 1)[0]}_{timestamp}.csv"
        )
        print("output_file_path is :", output_file_path)
    elif sharepoint_source in ["COCO"]:
        WORKSPACE_TMP = dbutils.widgets.get("tmp_folder") + "/" + sharepoint_source
        sharepoint_folder_path = dbutils.widgets.get("sharepoint_folder_path")
    elif sharepoint_source in ["CODO","BBL","GLOBAL","OASIS"]:
        WORKSPACE_TMP = dbutils.widgets.get("tmp_folder") + "/" + sharepoint_source
        sharepoint_folder_path = dbutils.widgets.get("sharepoint_folder_path")
        output_file_path = sharepoint_source + "_" + (sharepoint_folder_path.split("/")[-1].replace(".xlsx",".csv")).rsplit('.', 1)[0] + f"_{timestamp}.csv"
        print("output_file_path is :", output_file_path)
except Exception as e:
    print("Exception is :", e)

# COMMAND ----------

# DBTITLE 1,Unpack variables from configuration
#---------------SECRET ------------
if sharepoint_source == "SDA": 
    SECRET_SCOPE = sharepoint_scope

    # --- SharePoint credentials ---
    tenant_id    = dbutils.secrets.get(scope=SECRET_SCOPE, key="tenant_id")
    client_id    = dbutils.secrets.get(scope=SECRET_SCOPE, key="client_id")
    client_secret = dbutils.secrets.get(scope=SECRET_SCOPE, key="client_secret")
if sharepoint_source in ["COCO","CODO","BBL","GLOBAL","OASIS"]:
    SECRET_SCOPE = sharepoint_scope

    # --- SharePoint credentials ---
    authority_val    = dbutils.secrets.get(scope=SECRET_SCOPE, key="authority")
    scopes_val = dbutils.secrets.get(scope=SECRET_SCOPE, key="scopes")
    client_id    = dbutils.secrets.get(scope=SECRET_SCOPE, key="client_id")
    client_secret = dbutils.secrets.get(scope=SECRET_SCOPE, key="client_secret")


# COMMAND ----------

# DBTITLE 1,Authenticate to Microsoft Graph API using MSAL
def authnticate():
    # authority = f"https://login.microsoftonline.com/{TENANT_ID}"

    authority = authority_val
    scopes = [scopes_val]

    app = msal.ConfidentialClientApplication(
        # client_id=CLIENT_ID,
        # client_credential=CLIENT_SECRET,
        client_id=client_id,
        client_credential=client_secret,
        authority=authority,
    )

    token_response = app.acquire_token_for_client(scopes=scopes)

    if "access_token" not in token_response:
        raise RuntimeError(f"Failed to acquire token: {token_response.get('error_description')}")

    access_token = token_response["access_token"]
    headers = {"Authorization": f"Bearer {access_token}"}
    print("✅ Authenticated to Microsoft Graph API")
    print(headers)
    return headers

# COMMAND ----------

# DBTITLE 1,Resolve the SharePoint site and drive
def drive_connection(headers):
    parsed = urlparse(site_url)
    site_host = parsed.hostname
    site_path = parsed.path.rstrip("/")

    # Get site ID
    site_resp = requests.get(
        f"https://graph.microsoft.com/v1.0/sites/{site_host}:{site_path}",
        headers=headers,
    )
    site_resp.raise_for_status()
    site_id = site_resp.json()["id"]
    print(f"✅ Resolved site ID: {site_id}")

    # Get the default document library (drive)
    drive_resp = requests.get(
        f"https://graph.microsoft.com/v1.0/sites/{site_id}/drive",
        headers=headers,
    )
    drive_resp.raise_for_status()
    drive_id = drive_resp.json()["id"]
    print(f"✅ Resolved drive ID: {drive_id}")
    return drive_id

# COMMAND ----------

# DBTITLE 1,Recursively list all files in the SharePoint folder
def list_files_recursive(drive_id: str, folder_path: str, headers: dict) -> list:
    """
    Recursively list all files under a given folder path in a SharePoint drive.
    Returns a list of dicts with 'name', 'id', and 'relative_path'.
    """
    encoded_path = requests.utils.quote(folder_path)
    url = f"https://graph.microsoft.com/v1.0/drives/{drive_id}/root:{encoded_path}:/children"
    files = []

    while url:
        resp = requests.get(url, headers=headers)
        resp.raise_for_status()
        data = resp.json()

        for item in data.get("value", []):
            item_path = f"{folder_path}/{item['name']}"
            if "folder" in item:
                # Recurse into subfolders
                files.extend(list_files_recursive(drive_id, item_path, headers))
            elif "file" in item:
                files.append({
                    "name": item["name"],
                    "id": item["id"],
                    "relative_path": item_path.replace(folder_path, "", 1).lstrip("/"),
                    "size": item.get("size", 0),
                })

        # Handle pagination
        url = data.get("@odata.nextLink")

    return files

# The drive root IS the document library ("Documents partages"), so strip
# # the library name from the path to get a drive-relative path.
# path_parts = SHAREPOINT_FOLDER_PATH.strip("/").split("/", 1)
# folder_path_relative = "/" + path_parts[1] if len(path_parts) > 1 else "/"

# COMMAND ----------

# DBTITLE 1,Download each file and upload to S3
# =========================
# CHUNKED DOWNLOAD TO LOCAL
# =========================
def chunked_download(file_id,file_name,headers,drive_id):
    # Create folder if it does not exist
    os.makedirs(WORKSPACE_TMP, exist_ok=True)

    # Download file content from SharePoint via Graph API
    download_url = (
        f"https://graph.microsoft.com/v1.0/drives/{drive_id}/items/{file_id}/content"
    )
    file_resp = requests.get(
        download_url,
        headers=headers,
        allow_redirects=True,
        timeout=120
    )
    file_resp.raise_for_status()
    file_content = file_resp.content

    if sharepoint_source in ["CODO","COCO"]:
        # Save the file to the temporary directory
        local_file = os.path.join(WORKSPACE_TMP, file_name)

        with open(local_file, "wb") as f:
            f.write(file_content)

    elif sharepoint_source in ["BBL","GLOBAL","OASIS"]:     
        # Read the specified Excel sheet
        df = pd.read_excel(
            BytesIO(file_content),
            sheet_name=sheet_name,
            engine="openpyxl"
        )
        # Save the file to the temporary directory
        local_file = os.path.join(WORKSPACE_TMP, output_file_path)

        # Write data to CSV
        df.to_csv(
            local_file,
            index=False,
            encoding="utf-8-sig"
        )

        print(f"Excel file name '{output_file_path}' in sheet name '{sheet_name}' converted to CSV successfully.")
        print("CSV file path:", local_file)
        print("Rows:", len(df))
    
    print(f"File downloaded successfully: {local_file}")
    print(f"File size: {len(file_content)} bytes")

# =========================
# PROCESS SINGLE FILE
# =========================
def process_file(file_id, file_name, s3_path,headers,drive_id):
    print(f"Processing file: {file_name} to {s3_path}")
    chunked_download(file_id, file_name,headers,drive_id)
    # Write file to S3
    S3_DESTINATION = f"{apps_base_path}/{s3_path}"
    destination = f"{apps_base_path}{output_base_path}{file_name}"
    source = f"file:{WORKSPACE_TMP}/{file_name}"
    print("source for upload_to_s3: ", source)
    print("destination for upload_to_s3: ", destination)
    dbutils.fs.cp(source, destination)
    print(f"File {file_name} written to {destination}")  

# COMMAND ----------

# DBTITLE 1,RUN for COCO
# =========================
# MAIN JOB - COCO
# =========================
def run_sharepoint_to_s3_job(files,drive_id,headers):

    successful = 0
    failed = 0

    for file_info in files:
        file_id = file_info["id"]
        print(file_id)
        relative_path = file_info["relative_path"]
        print("relative_path : " , relative_path)
        # print("output_file_path : ", output_file_path)
        s3_key = f"{apps_base_path}{relative_path}"
        print(s3_key)
        process_file( file_id, 
                      file_name=relative_path, 
                      s3_path = s3_key,
                      headers=headers,
                      drive_id=drive_id)

        print(" \n process_file Completed \n")
    if os.path.exists(WORKSPACE_TMP):
        shutil.rmtree(WORKSPACE_TMP)
        print(f"Folder deleted: {WORKSPACE_TMP}")
    else:
        print(f"Folder does not exist: {WORKSPACE_TMP}")

# COMMAND ----------

# DBTITLE 1,RUN for CODO
# =========================
# MAIN JOB - CODO
# =========================

def run_sharepoint(drive_id,headers):
    url = (
        f"https://graph.microsoft.com/v1.0/drives/{drive_id}/root:/"
        f"{quote(sharepoint_folder_path, safe='/')}?$select=id,name,webUrl"
        )

    response = requests.get(url, headers=headers)
    response.raise_for_status()

    file_info = response.json()
    print(file_info)
    file_id = file_info["id"]
    relative_path = file_info["name"]
    print(relative_path)

    print("File ID:", file_id)
    print("Output file name:", output_file_path)
    print("SharePoint URL:", file_info.get("webUrl"))

    s3_key = f"{apps_base_path}{relative_path}"
    print(s3_key)
    process_file( file_id, 
                  file_name=output_file_path, 
                  s3_path = s3_key,
                  headers=headers,
                  drive_id=drive_id)
    print(f"Completed process_file for File name {output_file_path}")

    try:
        if os.path.exists(WORKSPACE_TMP):
            shutil.rmtree(WORKSPACE_TMP)
            print(f"Folder deleted: {WORKSPACE_TMP}")
        else:
            print(f"Folder does not exist: {WORKSPACE_TMP}")
    except:
        print("Folder does not exist: {WORKSPACE_TMP}")


# COMMAND ----------

# DBTITLE 1,RUN MIAN JOB
# =========================
# RUN
# =========================

def process_sharepoint_load(sharepoint_source):
    headers = authnticate()
    drive_id = drive_connection(headers)
    if sharepoint_source in ["COCO"] : 
        files = list_files_recursive(drive_id, sharepoint_folder_path, headers)
        print(f"✅ Found {len(files)} file(s) in '{sharepoint_folder_path}'")
        for file in files:    print(file['name'])
        run_sharepoint_to_s3_job(files,drive_id,headers)
    elif sharepoint_source in ["CODO","BBL","GLOBAL","OASIS"] :
        run_sharepoint(drive_id,headers)
    else:
        print("Please pass proper sharepoint_source")

# COMMAND ----------

# DBTITLE 1,RUN
# --- Connect to SharePoint and fetch SuiviSISData list ---
if sharepoint_source == "SDA": 
    graph_client = SharePointGraphClient(site_url, tenant_id, client_id, client_secret)
    items = graph_client.get_list_items("SuiviSISData")
    pdf = pd.DataFrame(items)
    print(f"Fetched {len(pdf)} records from SharePoint")

    # --- Write CSV to S3 ---

    csv_buffer = io.StringIO()
    pdf.to_csv(csv_buffer, index=False, quoting=csv.QUOTE_ALL)
    csv_content = csv_buffer.getvalue()
    # dbutils.fs.put('/dbfs' + output_file_path, csv_buffer.getvalue(), overwrite=True)
    # Upload directly to the S3 URI — do not prepend /dbfs
    dbutils.fs.put(
        output_file_path,
        csv_content,
        overwrite=True
    )
    print(f"CSV written to: {output_file_path}")
elif sharepoint_source in ["COCO", "CODO","BBL","GLOBAL","OASIS"] : 
   process_sharepoint_load(sharepoint_source)