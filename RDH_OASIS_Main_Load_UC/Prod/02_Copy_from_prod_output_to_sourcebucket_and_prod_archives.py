# Databricks notebook source
# DBTITLE 1,Copy_from_prod_output_to_sourcebucket_and_prod_archive
# MAGIC %pip install paramiko

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import paramiko
import os
import re
import time

# =========================
# CONFIG
# =========================
raw_bucket = "s3://odp-aws-dls3-eu-central-1-p-sources"
source_prefix = "/OASIS/RAW/Global/Receipt/IN/NTT/"

RAW_BUCKET_PATH = raw_bucket + source_prefix

SFTP_SOURCE_DIR = "/DATALAKE/prod_output/"

# Workspace temp dir (accessible by both Python I/O and dbutils.fs.cp on shared clusters)
WORKSPACE_TMP = "/Workspace/Shared/RDH_OASIS_Main_Load_UC/_tmp"

ARCHIVE_DIR = "/DATALAKE/prod_archives/"

CHUNK_SIZE = 32768  # 32KB chunks for transfer
MAX_RETRIES = 3
BATCH_SIZE = 20  # Reconnect every N files proactively

# Only pick stock and margin files
EXCLUDE_TABLES = ['stockvaluation', 'fuelstockvariance', 'marginreport', 'inventorystock', 'stockadjustments']

# Create temp dir if it doesn't exist
os.makedirs(WORKSPACE_TMP, exist_ok=True)

# =========================
# GET SECRETS
# =========================
sftp_host = dbutils.secrets.get("sftp-prod-secrets", "host")
sftp_username = dbutils.secrets.get("sftp-prod-secrets", "username")
sftp_password = dbutils.secrets.get("sftp-prod-secrets", "password")
sftp_port = int(dbutils.secrets.get("sftp-prod-secrets", "port"))

# =========================
# LOG HELPER
# =========================
def log(msg):
    print(f"{time.strftime('%H:%M:%S')} | {msg}", flush=True)

# =========================
# SFTP CONNECTION
# =========================
def connect_sftp():
    for attempt in range(1, 6):
        try:
            transport = paramiko.Transport((sftp_host, sftp_port))
            transport.set_keepalive(10)
            transport.connect(username=sftp_username, password=sftp_password)
            transport.default_window_size = paramiko.common.MAX_WINDOW_SIZE
            transport.packetizer.REKEY_BYTES = pow(2, 40)
            transport.packetizer.REKEY_PACKETS = pow(2, 40)

            sftp = paramiko.SFTPClient.from_transport(transport)
            sftp.get_channel().settimeout(300)
            log("\u2705 SFTP connected")
            return sftp, transport
        except Exception as e:
            log(f"\u26a0\ufe0f Connection attempt {attempt} failed: {e}")
            time.sleep(5 * attempt)

    raise Exception("\u274c SFTP connection failed after all attempts")

def safe_close(sftp, transport):
    try:
        sftp.close()
    except Exception:
        pass
    try:
        transport.close()
    except Exception:
        pass

# =========================
# CHUNKED DOWNLOAD TO LOCAL
# =========================
def chunked_download(sftp, remote_path, local_path):
    with sftp.open(remote_path, 'rb') as remote_file:
        remote_file.prefetch()
        with open(local_path, 'wb') as local_file:
            while True:
                chunk = remote_file.read(CHUNK_SIZE)
                if not chunk:
                    break
                local_file.write(chunk)

# =========================
# EXTRACT COUNTRY FROM FILENAME
# =========================
def get_country_from_filename(file_name):
    """Extract country code from filename pattern: Type_COUNTRY_date.csv
    Example: StockValuation_JM_20260408.csv -> JM
             StockValuation_JM_20260408_01.csv -> JM
    Country is always the second part (index 1) after splitting by '_'.
    """
    parts = file_name.split('_')
    if len(parts) >= 3:
        return parts[1]
    return "UNKNOWN"

# =========================
# S3 UPLOAD - STREAMING VIA WORKSPACE PATH
# =========================
def upload_to_s3(file_name):
    """Upload file from workspace temp to S3 using dbutils.fs.cp (streams, no size limit).
    Folder structure: destination/{country}/IN/{filename}
    """
    country = get_country_from_filename(file_name)
    destination = f"{RAW_BUCKET_PATH}{file_name}"
    source = f"file:{WORKSPACE_TMP}/{file_name}"
    dbutils.fs.cp(source, destination)
    return destination

# =========================
# PROCESS SINGLE FILE
# =========================
def process_file(sftp, file_name):
    source_file = os.path.join(SFTP_SOURCE_DIR, file_name)
    local_file = f"{WORKSPACE_TMP}/{file_name}"

    # Download from SFTP to workspace temp (Python native I/O)
    chunked_download(sftp, source_file, local_file)

    # Upload to S3 via dbutils.fs.cp (streaming, handles large files)
    s3_path = upload_to_s3(file_name)
    log(f"  Uploaded \u2192 {s3_path}")

    # Archive original
    archive_file = handle_archive(sftp, file_name)
    log(f"source_file : {source_file}")
    log(f"archive_file : {archive_file}")
    # Ensure the destination directory exists before renaming
    archive_dir = os.path.dirname(archive_file)
    try:
        sftp.stat(archive_dir)
        log(f"archive_dir :  {archive_dir}")
    except Exception as e:
        log("Error : {e}")
        sftp.mkdir(archive_dir)

    sftp.rename(source_file, archive_file)
    log(f"  Archived \u2192 {archive_file}")
    
    # Cleanup temp file
    os.remove(local_file)

# =========================
# FILE EXISTS
# =========================
def file_exists(sftp, path):
    try:
        sftp.stat(path)
        return True
    except:
        return False

# =========================
# ARCHIVE NAME HANDLING
# =========================
def get_next_available_file_name(sftp, base, ext):
    i = 1
    while True:
        new_name = f"{base}_{i:02d}{ext}"
        new_path = os.path.join(ARCHIVE_DIR, new_name)
        if not file_exists(sftp, new_path):
            return new_name
        i += 1

def handle_archive(sftp, file_name):
    archive_file = os.path.join(ARCHIVE_DIR, file_name)
    if file_exists(sftp, archive_file):
        base, ext = os.path.splitext(file_name)
        new_name = get_next_available_file_name(sftp, base, ext)
        return os.path.join(ARCHIVE_DIR, new_name)
    return archive_file

# =========================
# MAIN JOB
# =========================
def run_sftp_to_s3_job():
    sftp, transport = connect_sftp()

    try:
        # List and filter files
        files = sftp.listdir(SFTP_SOURCE_DIR)
        pattern = re.compile(r'^\w+_\w+_\d{8}(?:_\d{2})?\.csv$')
        filtered_files = sorted([
            f for f in files 
            if pattern.match(f) and f.split('_')[0].lower() not in EXCLUDE_TABLES
        ])
        log(f"Files found: {len(filtered_files)}")

        success_count = 0
        fail_count = 0
        failed_files = []

        for idx, file_name in enumerate(filtered_files):
            # Proactive reconnect every BATCH_SIZE files
            if idx > 0 and idx % BATCH_SIZE == 0:
                log(f"Proactive reconnect after {idx} files...")
                safe_close(sftp, transport)
                time.sleep(2)
                sftp, transport = connect_sftp()

            processed = False
            for attempt in range(1, MAX_RETRIES + 1):
                try:
                    log(f"[{idx+1}/{len(filtered_files)}] {file_name}")
                    process_file(sftp, file_name)
                    log(f"\u2705 Done: {file_name}")
                    processed = True
                    break
                except Exception as e:
                    log(f"\u26a0\ufe0f Attempt {attempt}/{MAX_RETRIES} failed for {file_name}: {e}")
                    safe_close(sftp, transport)
                    time.sleep(5 * attempt)
                    sftp, transport = connect_sftp()

            if processed:
                success_count += 1
            else:
                fail_count += 1
                failed_files.append(file_name)
                log(f"\u274c All retries exhausted for {file_name}")

            time.sleep(0.3)

    finally:
        safe_close(sftp, transport)
        log(f"\n{'='*50}")
        log(f"JOB COMPLETE | Success: {success_count} | Failed: {fail_count}")
        if failed_files:
            log(f"Failed files: {failed_files}")

# =========================
# RUN
# =========================
run_sftp_to_s3_job()
