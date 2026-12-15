# Databricks notebook source
# MAGIC %pip install paramiko

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

# DBTITLE 1,Load Widgets
# MAGIC %run ./Appro_Widgets

# COMMAND ----------

# DBTITLE 1,SFTP File Copy Job
import paramiko
import os
import re
import time
import logging

# =========================
# LOGGER
# =========================
logger = logging.getLogger("sftp_job")
logger.setLevel(logging.INFO)
if not logger.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s'))
    logger.addHandler(handler)

# =========================
# GET SECRETS
# =========================
sftp_host = dbutils.secrets.get("sftp-prod-secrets", "host")
sftp_username = dbutils.secrets.get("sftp-prod-secrets", "username")
sftp_password = dbutils.secrets.get("sftp-prod-secrets", "password")
sftp_port = int(dbutils.secrets.get("sftp-prod-secrets", "port"))

# =========================
# PATHS (from Widgets + local config)
# =========================
SOURCE_DIR = "/DASHBOARD/output/"
DEST_DIRS = [dbutils.widgets.get("sftp_source_dir"), dbutils.widgets.get("sftp_archive_dir")]
ARCHIVE_DIR = "/DASHBOARD/archive"

# =========================
# CONFIG (from Widgets)
# =========================
CHUNK_SIZE = 32768  # 32KB chunks for transfer
MAX_RETRIES = int(dbutils.widgets.get("max_retries"))
BATCH_SIZE = 20  # Reconnect every N files proactively
DATE_CUTOFF = dbutils.widgets.get("cutoff_date")[:8]  # Only process files with date >= this value

# =========================
# CONNECT SFTP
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
            sftp.get_channel().settimeout(300)  # 5min timeout per operation
            logger.info("✅ SFTP connected")
            return sftp, transport
        except Exception as e:
            logger.warning(f"Connection attempt {attempt} failed: {e}")
            time.sleep(5 * attempt)

    raise Exception("❌ SFTP connection failed after all attempts")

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
# CHUNKED FILE TRANSFER
# =========================
def chunked_download(sftp, remote_path, local_path):
    """Download file in chunks to avoid connection drops on large files."""
    with sftp.open(remote_path, 'rb') as remote_file:
        remote_file.prefetch()
        with open(local_path, 'wb') as local_file:
            while True:
                chunk = remote_file.read(CHUNK_SIZE)
                if not chunk:
                    break
                local_file.write(chunk)

def chunked_upload(sftp, local_path, remote_path):
    """Upload file in chunks to avoid connection drops on large files."""
    with open(local_path, 'rb') as local_file:
        with sftp.open(remote_path, 'wb') as remote_file:
            while True:
                chunk = local_file.read(CHUNK_SIZE)
                if not chunk:
                    break
                remote_file.write(chunk)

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
# ENSURE DIRECTORIES EXIST
# =========================
def ensure_remote_dir(sftp, path):
    """Create remote directory if it doesn't exist (recursive)."""
    dirs_to_create = []
    current = path.rstrip('/')
    while current and current != '/':
        try:
            sftp.stat(current)
            break
        except FileNotFoundError:
            dirs_to_create.append(current)
            current = os.path.dirname(current)
    for d in reversed(dirs_to_create):
        sftp.mkdir(d)
        logger.info(f"Created directory: {d}")

# =========================
# FILE VALIDATION
# =========================
def is_valid_file(f):
    """Check filename matches pattern and date >= DATE_CUTOFF."""
    pattern = re.compile(r'^\w+_\d{14}\.csv$')
    if not pattern.match(f):
        return False
    # Extract date (YYYYMMDD) from filename: e.g. TG_20260715055751.csv -> 20260715
    date_part = f.split('_')[1][:8]
    return date_part >= DATE_CUTOFF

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
# PROCESS SINGLE FILE
# =========================
def process_file(sftp, file_name):
    source_file = os.path.join(SOURCE_DIR, file_name)
    local_file = f"/tmp/{file_name}"

    # Download using chunked transfer
    chunked_download(sftp, source_file, local_file)

    # Upload to each destination using chunked transfer
    for dest in DEST_DIRS:
        dest_file = os.path.join(dest, file_name)
        chunked_upload(sftp, local_file, dest_file)
        logger.info(f"Copied → {dest_file}")

    # Archive original
    archive_file = handle_archive(sftp, file_name)
    sftp.rename(source_file, archive_file)

    # Cleanup
    os.remove(local_file)

# =========================
# MAIN LOGIC
# =========================
def run_sftp_job():
    sftp, transport = connect_sftp()

    try:
        # Ensure destination and archive directories exist
        for d in DEST_DIRS + [ARCHIVE_DIR]:
            ensure_remote_dir(sftp, d)

        files = sftp.listdir(SOURCE_DIR)
        filtered_files = sorted([f for f in files if is_valid_file(f)])
        logger.info(f"Files found: {len(filtered_files)} (date >= {DATE_CUTOFF})")

        success_count = 0
        fail_count = 0
        failed_files = []

        for idx, file_name in enumerate(filtered_files):
            # Proactively reconnect every BATCH_SIZE files
            if idx > 0 and idx % BATCH_SIZE == 0:
                logger.info(f"Proactive reconnect after {idx} files...")
                safe_close(sftp, transport)
                time.sleep(2)
                sftp, transport = connect_sftp()

            processed = False
            for attempt in range(1, MAX_RETRIES + 1):
                try:
                    logger.info(f"[{idx+1}/{len(filtered_files)}] {file_name}")
                    process_file(sftp, file_name)
                    processed = True
                    break
                except Exception as e:
                    logger.warning(f"Attempt {attempt}/{MAX_RETRIES} failed for {file_name}: {e}")
                    safe_close(sftp, transport)
                    time.sleep(5 * attempt)
                    sftp, transport = connect_sftp()

            if processed:
                success_count += 1
            else:
                fail_count += 1
                failed_files.append(file_name)
                logger.error(f"❌ All retries exhausted for {file_name}")

            # Brief pause between files
            time.sleep(0.3)

    finally:
        safe_close(sftp, transport)
        logger.info(f"\nJob complete. Success: {success_count}, Failed: {fail_count}")
        if failed_files:
            logger.info(f"Failed files: {failed_files}")

# =========================
# RUN
# =========================
run_sftp_job()