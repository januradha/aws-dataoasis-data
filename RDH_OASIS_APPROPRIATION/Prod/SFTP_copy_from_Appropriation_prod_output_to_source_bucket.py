# Databricks notebook source
# MAGIC %pip install paramiko

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Load Widgets
# MAGIC %run ./Appro_Widgets

# COMMAND ----------

# DBTITLE 1,Cell 3
import paramiko
import boto3
import os
import re
import time
import posixpath

# =========================
# CONFIG (from Widgets)
# =========================
S3_DESTINATION = dbutils.widgets.get("s3_destination")
SFTP_SOURCE_DIR = dbutils.widgets.get("sftp_source_dir")
ARCHIVE_DIR = dbutils.widgets.get("sftp_archive_dir")
CUTOFF_DATE = dbutils.widgets.get("cutoff_date")
MAX_RETRIES = int(dbutils.widgets.get("max_retries"))

LOCAL_TMP = "/Workspace/Shared/RDH_OASIS_APPROPRIATION/_tmp_sftp"  # Workspace path required for shared/serverless clusters
os.makedirs(LOCAL_TMP, exist_ok=True)

# =========================
# LOG HELPER
# =========================
def log(msg):
    print(f"{time.strftime('%H:%M:%S')} | {msg}", flush=True)


# COMMAND ----------

# =========================
# GET SECRETS
# =========================
sftp_host = dbutils.secrets.get("sftp-prod-secrets", "host")
sftp_username = dbutils.secrets.get("sftp-prod-secrets", "username")
sftp_password = dbutils.secrets.get("sftp-prod-secrets", "password")
sftp_port = int(dbutils.secrets.get("sftp-prod-secrets", "port"))

log(f"\u2705 SFTP credentials ready - host: {sftp_host}, port: {sftp_port}, user: {sftp_username}")

# COMMAND ----------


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
# ENSURE SFTP ARCHIVE DIR EXISTS
# =========================
def ensure_sftp_dir_exists(sftp, path):
    try:
        sftp.stat(path)
    except IOError:
        parent_dir = posixpath.dirname(path.rstrip('/'))
        if parent_dir and parent_dir != path:
            ensure_sftp_dir_exists(sftp, parent_dir)
        try:
            sftp.mkdir(path)
            log(f"Created SFTP directory: {path}")
        except IOError as e:
            log(f"Failed to create directory {path}: {e}")
            raise


# =========================
# S3 UPLOAD - DBUTILS (uses Databricks IAM role, no explicit credentials needed)
# =========================
def upload_to_s3(file_name, local_path):
    """Upload file from workspace temp to S3 using dbutils.fs.cp."""
    destination = f"{S3_DESTINATION}{file_name}"
    source = f"file:{local_path}"
    dbutils.fs.cp(source, destination)
    return destination


# COMMAND ----------

# =========================
# PROCESS SINGLE FILE
# =========================
def process_file(sftp, file_name):
    source_file = posixpath.join(SFTP_SOURCE_DIR.rstrip('/'), file_name)
    local_file = f"{LOCAL_TMP}/{file_name}"

    # Download from SFTP to local /tmp
    sftp.get(source_file, local_file)
    log(f"  Downloaded: {file_name}")

    # Upload to S3 via boto3
    s3_path = upload_to_s3(file_name, local_file)
    log(f"  Uploaded \u2192 {s3_path}")

    # Archive original on SFTP
    archive_file = posixpath.join(ARCHIVE_DIR.rstrip('/'), file_name)
    # Remove existing archive entry if present (SFTP/Azure rename does not overwrite)
    if file_exists(sftp, archive_file):
        sftp.remove(archive_file)
        log(f"  Removed stale archive entry: {archive_file}")
    sftp.rename(source_file, archive_file)
    log(f"  Archived \u2192 {archive_file}")

    # Cleanup local temp file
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


# COMMAND ----------

# DBTITLE 1,Diagnose SFTP paths
# Diagnostic: verify which directories exist on the SFTP server
sftp, transport = connect_sftp()

try:
    # List root-level directories
    print("Root (/) contents:")
    for item in sftp.listdir('/'):
        print(f"  /{item}")

    # Check if /DASHBOARD exists
    print("\n/DASHBOARD contents:")
    try:
        for item in sftp.listdir('/DASHBOARD'):
            print(f"  /DASHBOARD/{item}")
    except Exception as e:
        print(f"  ERROR: {e}")

    # Check source dir specifically
    print(f"\nSource dir ({SFTP_SOURCE_DIR}) contents:")
    try:
        items = sftp.listdir(SFTP_SOURCE_DIR)
        print(f"  {len(items)} files found")
        for f in items[:5]:
            print(f"  {f}")
    except Exception as e:
        print(f"  ERROR: {e}")
finally:
    safe_close(sftp, transport)

# COMMAND ----------

# DBTITLE 1,Main Job
# =========================
# MAIN JOB
# =========================
def run_sftp_to_s3_job():
    sftp, transport = connect_sftp()

    success_count = 0
    fail_count = 0
    failed_files = []

    try:
        # Ensure archive directory exists on SFTP
        ensure_sftp_dir_exists(sftp, ARCHIVE_DIR.rstrip('/'))

        # List and filter files
        # Pattern matches: DO_20260630092930.csv -> group(1)=DO, group(2)=20260630092930
        files = sftp.listdir(SFTP_SOURCE_DIR)
        pattern = re.compile(r'^(\w+)_(\d{14})\.csv$')
        filtered_files = sorted([
            f for f in files
            if (m := pattern.match(f)) and m.group(2) >= CUTOFF_DATE
        ])
        log(f"Files found: {len(filtered_files)}")

        for idx, file_name in enumerate(filtered_files):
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