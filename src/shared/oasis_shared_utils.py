# Databricks notebook source
# DBTITLE 1,Imports & Logger
import os
import re
import json
import time
import posixpath
import paramiko
import logging


logger = logging.getLogger("oasis_pipeline")
logger.setLevel(logging.INFO)

if not logger.handlers:
    handler = logging.StreamHandler()
    handler.setFormatter(
        logging.Formatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
        )
    )
    logger.addHandler(handler)

logger.propagate = False

# COMMAND ----------

# DBTITLE 1,SFTP Connection
# ============================================================
# SFTP CONNECTION
#
# Reads credentials from the secret scope
# defined in master_oasis.json → common.sftp_secret_scope
# ============================================================

def get_credentials(secret_scope, **key_mapping):
    """Read any set of credentials from a
    Databricks secret scope.

    Args:
        secret_scope: Databricks secret scope name
        **key_mapping: output_name=secret_key pairs
            (any number of keys)

    Returns:
        dict mapping each output_name to its
        secret value (all values are strings)
    """

    return {
        name: dbutils.secrets.get(
            secret_scope, secret_key
        )
        for name, secret_key in
        key_mapping.items()
    }


def connect_sftp(creds):
    """Establish SFTP connection with retries."""

    for attempt in range(1, 6):

        try:

            transport = paramiko.Transport(
                (creds["host"], int(creds["port"]))
            )

            transport.set_keepalive(10)

            transport.connect(
                username=creds["username"],
                password=creds["password"]
            )

            transport.default_window_size = (
                paramiko.common.MAX_WINDOW_SIZE
            )

            transport.packetizer.REKEY_BYTES = pow(2, 40)
            transport.packetizer.REKEY_PACKETS = pow(2, 40)

            sftp = paramiko.SFTPClient.from_transport(
                transport
            )

            sftp.get_channel().settimeout(300)

            logger.info("SFTP connected")

            return sftp, transport

        except Exception as e:

            logger.warning(
                f"Connection attempt {attempt} failed: {e}"
            )

            time.sleep(5 * attempt)

    raise Exception(
        "SFTP connection failed after all attempts"
    )


def safe_close(sftp, transport):
    """Safely close SFTP and transport."""

    try:
        sftp.close()
    except Exception:
        pass

    try:
        transport.close()
    except Exception:
        pass

# COMMAND ----------

# DBTITLE 1,File Operations
# ============================================================
# CHUNKED DOWNLOAD / UPLOAD / FILE EXISTS
# ============================================================

def chunked_download(
    sftp,
    remote_path,
    local_path,
    chunk_size
):
    """Download a file from SFTP in chunks."""

    with sftp.open(
        remote_path, "rb"
    ) as remote_file:

        remote_file.prefetch()

        with open(
            local_path, "wb"
        ) as local_file:

            while True:

                chunk = remote_file.read(
                    chunk_size
                )

                if not chunk:
                    break

                local_file.write(chunk)


def chunked_upload(
    sftp,
    local_path,
    remote_path,
    chunk_size
):
    """Upload a file to SFTP in chunks."""

    with open(
        local_path, "rb"
    ) as local_file:

        with sftp.open(
            remote_path, "wb"
        ) as remote_file:

            while True:

                chunk = local_file.read(
                    chunk_size
                )

                if not chunk:
                    break

                remote_file.write(chunk)


def file_exists(sftp, path):
    """Check if a remote file exists."""

    try:
        sftp.stat(path)
        return True

    except FileNotFoundError:
        return False

    except IOError:
        return False

    except Exception as e:
        logger.warning(
            f"Unexpected error checking "
            f"'{path}': {e}"
        )
        return False

# COMMAND ----------

# DBTITLE 1,Archive Handling
# ============================================================
# ARCHIVE HANDLING
#
# standard  — versioned rename (file_01.csv, file_02.csv …)
# overwrite — remove existing archive, then rename
# ============================================================

def get_next_available_file_name(
    sftp,
    archive_dir,
    base,
    ext,
    max_versions=9999
):
    """Find next available versioned archive name."""

    i = 1

    while i <= max_versions:

        new_name = f"{base}_{i:02d}{ext}"

        new_path = posixpath.join(
            archive_dir, new_name
        )

        if not file_exists(sftp, new_path):
            return new_name

        i += 1

    raise Exception(
        f"Archive version limit "
        f"({max_versions}) reached "
        f"for {base}{ext} in {archive_dir}"
    )


def handle_archive(
    sftp,
    archive_dir,
    file_name
):
    """Get the target archive path,
    handling version conflicts."""

    archive_file = posixpath.join(
        archive_dir, file_name
    )

    if file_exists(sftp, archive_file):

        base, ext = os.path.splitext(
            file_name
        )

        new_name = (
            get_next_available_file_name(
                sftp, archive_dir, base, ext
            )
        )

        return posixpath.join(
            archive_dir, new_name
        )

    return archive_file


def standard_sftp_archive(
    sftp,
    file_name,
    source_dir,
    archive_dir
):
    """Standard archive: versioned rename."""

    source_file = posixpath.join(
        source_dir, file_name
    )

    archive_file = handle_archive(
        sftp, archive_dir, file_name
    )

    sftp.rename(source_file, archive_file)

    logger.info(
        f"Archived -> {archive_file}"
    )


def overwrite_sftp_archive(
    sftp,
    file_name,
    source_dir,
    archive_dir
):
    """Overwrite archive: remove existing,
    then rename."""

    source_file = posixpath.join(
        source_dir, file_name
    )

    archive_file = posixpath.join(
        archive_dir, file_name
    )

    if file_exists(sftp, archive_file):
        sftp.remove(archive_file)
        logger.info(
            f"Removed stale archive: "
            f"{archive_file}"
        )

    sftp.rename(source_file, archive_file)

    logger.info(
        f"Archived -> {archive_file}"
    )

# COMMAND ----------

# DBTITLE 1,File Parsing
# ============================================================
# FILE NAME PARSING
#
# Extracts table_name, country, and date from
# a file name. Parsing rules (which index is
# country vs table, which regex for date) are
# set by _get_pipeline_logic() — NOT by JSON.
#
# Examples:
#   Sales:         Article_AO_20250101.csv
#                  -> table=Article, country=AO, date=20250101
#
#   Appropriation: DO_20260630092930.csv
#                  -> table=None, country=DO, date=20260630092930
# ============================================================

def parse_filename(file_name, parsing_config):
    """Extract table name, country, and date
    from a filename.

    Args:
        file_name:      e.g. 'Article_AO_20250101.csv'
        parsing_config: dict with keys:
            table_name_index  - split index (None if N/A)
            country_index     - split index (None if N/A)
            date_regex        - regex to extract date

    Returns:
        dict with table_name, country, date
    """

    stem = os.path.splitext(file_name)[0]
    parts = stem.split("_")

    # Table name
    idx = parsing_config.get(
        "table_name_index"
    )

    table_name = (
        parts[idx]
        if idx is not None
        and idx < len(parts)
        else None
    )

    # Country
    cidx = parsing_config.get(
        "country_index"
    )

    country = (
        parts[cidx]
        if cidx is not None
        and cidx < len(parts)
        else None
    )

    # Date
    date_val = None
    date_regex = parsing_config.get(
        "date_regex"
    )

    if date_regex:
        match = re.search(
            date_regex, stem
        )
        if match:
            date_val = match.group(1)

    return {
        "table_name": table_name,
        "country": country,
        "date": date_val
    }


def get_country(file_name, parsing_config):
    """Extract country from filename. Returns
    'UNKNOWN' if country_index is None or
    out of range."""

    info = parse_filename(
        file_name, parsing_config
    )

    return info["country"] or "UNKNOWN"

# COMMAND ----------

# DBTITLE 1,Config Loader — Merge Master + Pipeline + Logic
# ============================================================
# PIPELINE LOGIC
#
# All behavioral decisions live HERE in code,
# NOT in the JSON config files.
#
# JSONs hold only data values (paths, folder
# names, table lists). This function determines:
#   - filename regex pattern
#   - file filter logic (include / exclude / cutoff)
#   - file parsing rules (country / table / date)
#   - archive strategy (standard / overwrite)
#   - S3 verification flags
#   - recursive scan behavior
#
# To add a NEW pipeline:
#   1. Create a new JSON in Config/ with data
#   2. Add an elif branch below for its logic
# ============================================================

def _get_pipeline_logic(
    pipeline_name,
    step,
    pipe
):
    """Return all behavioral logic for a pipeline
    + step combination.

    Args:
        pipeline_name: e.g. 'SALES', 'STOCK_MARGIN',
                       'APPROPRIATION'
        step:          'step1', 'step2', 'step3'
        pipe:          raw pipeline JSON dict

    Returns:
        dict with filename_pattern, file_filter,
        file_parsing, archive_type, etc.
    """

    # ------------------------------------------------
    # SALES & STOCK_MARGIN
    #
    # Filename: TableName_Country_YYYYMMDD[_NN].csv
    #   e.g. Article_AO_20260512.csv
    #        Article_AO_20260512_01.csv
    #
    # Table name at index 0, country at index 1
    # Date is 8-digit YYYYMMDD
    #
    # SALES   = exclude listed tables
    # STOCK   = include listed tables
    # ------------------------------------------------

    if pipeline_name in (
        "SALES", "STOCK_MARGIN"
    ):

        filename_pattern = re.compile(
            r"^\w+_\w+_\d{8}(?:_\d{2})?\.csv$"
        )

        tables = [
            t.lower()
            for t in pipe.get("tables", [])
        ]

        if pipeline_name == "SALES":

            file_filter = (
                lambda fn:
                    fn.split("_")[0].lower()
                    not in tables
            )

        else:

            file_filter = (
                lambda fn:
                    fn.split("_")[0].lower()
                    in tables
            )

        return {
            "filename_pattern": filename_pattern,
            "file_filter": file_filter,
            "file_parsing": {
                "table_name_index": 0,
                "country_index": 1,
                "date_regex": r"(\d{8})"
            },
            "archive_type": "standard",
            "verify_s3_before_archive": (
                pipeline_name == "STOCK_MARGIN"
            ),
            "cleanup_before_verification": (
                pipeline_name == "STOCK_MARGIN"
            ),
            "recursive": True,
        }

    # ------------------------------------------------
    # APPROPRIATION
    #
    # Filename: Country_YYYYMMDDHHmmss.csv
    #   e.g. DO_20260630092930.csv
    #
    # Country at index 0, no table name
    # Date is 14-digit YYYYMMDDHHmmss
    #
    # Step 1: date cutoff (8-digit prefix)
    # Step 2: date cutoff (full 14-digit match)
    # Step 3: csv files only
    # ------------------------------------------------

    elif pipeline_name == "APPROPRIATION":

        cutoff = pipe.get(
            "cutoff_date",
            "20250101000000"
        )

        if step == "step1":

            filename_pattern = re.compile(
                r"^\w+_\d{14}\.csv$"
            )

            cutoff_8 = cutoff[:8]

            def file_filter(fn):
                parts = fn.split("_")
                if len(parts) < 2:
                    return False
                return parts[1][:8] >= cutoff_8

        elif step == "step2":

            filename_pattern = re.compile(
                r"^(\w+)_(\d{14})\.csv$"
            )

            def file_filter(fn):
                match = re.match(
                    r"^(\w+)_(\d{14})\.csv$",
                    fn
                )
                if not match:
                    return False
                return match.group(2) >= cutoff

        else:  # step3

            filename_pattern = re.compile(
                r".*\.csv$"
            )

            file_filter = (
                lambda fn:
                    fn.lower().endswith(".csv")
            )

        return {
            "filename_pattern": filename_pattern,
            "file_filter": file_filter,
            "file_parsing": {
                "table_name_index": None,
                "country_index": 0,
                "date_regex": r"(\d{14})"
            },
            "archive_type": "overwrite",
            "verify_s3_before_archive": False,
            "cleanup_before_verification": False,
            "recursive": False,
        }

    # ------------------------------------------------
    # UNKNOWN PIPELINE
    # ------------------------------------------------

    else:

        raise ValueError(
            f"Unknown pipeline: {pipeline_name}. "
            f"Add logic for new pipelines in "
            f"oasis_shared_utils."
        )


# ============================================================
# CONFIG LOADER
#
# Reads master_oasis.json  (common base paths)
#      + pipeline.json     (data values only)
# Then applies _get_pipeline_logic() for all
# behavioral decisions.
#
# Usage:
#   config = load_merged_config(
#       pipeline="sales",
#       step="step1",
#       s3_source_bucket="...",
#       s3_apps_bucket="..."
#   )
# ============================================================

def load_merged_config(
    master_config_path,
    pipeline_config_path,
    step,
    s3_source_bucket,
    s3_apps_bucket
):
    """Load master + pipeline JSON, apply
    pipeline logic, return ready config.

    Args:
        master_config_path:   Full workspace path
            to master_oasis_config.json
        pipeline_config_path: Full workspace path
            to the pipeline JSON
        step:  'step1', 'step2', or 'step3'
        s3_source_bucket: S3 source bucket name
        s3_apps_bucket:   S3 apps bucket name
    """

    # --- Load master ---
    with open(master_config_path, "r") as f:
        master = json.load(f)

    # --- Load pipeline ---
    with open(
        pipeline_config_path, "r"
    ) as f:
        pipe = json.load(f)

    pipeline_name = pipe["pipeline_name"]

    logger.info(
        f"Loaded config: "
        f"{master_config_path} + "
        f"{pipeline_config_path} "
        f"({pipeline_name})"
    )

    # --- Common settings ---
    common = master.get("common", {})

    # --- Compose S3 full paths ---
    # master has base paths, pipeline has suffix
    base = master["s3_base_paths"]

    s3_raw_in = (
        f"s3://{s3_source_bucket}/"
        f"{base['raw_in']}{pipe['raw_path']}"
    )

    s3_raw_old = (
        f"s3://{s3_source_bucket}/"
        f"{base['raw_old']}{pipe['raw_path']}"
    )

    s3_apps = (
        f"s3://{s3_apps_bucket}/"
        f"{base['apps']}{pipe['apps_path']}"
    )

    # --- Pipeline logic (all in code) ---
    logic = _get_pipeline_logic(
        pipeline_name, step, pipe
    )

    # --- Step-specific SFTP dirs ---
    step_cfg = pipe.get(step, {})

    # --- Build merged config ---
    config = {
        "pipeline_name": pipeline_name,
        "step": step,

        # Common
        "chunk_size": common.get(
            "chunk_size", 32768
        ),
        "max_retries": common.get(
            "max_retries", 3
        ),
        "batch_size": common.get(
            "batch_size", 20
        ),
        "sftp_secret_scope": common.get(
            "sftp_secret_scope",
            "sftp-prod-secrets"
        ),

        # S3 composed paths
        "s3_raw_in": s3_raw_in,
        "s3_raw_old": s3_raw_old,
        "s3_apps": s3_apps,

        # Logic (from code, not JSON)
        **logic,

        # Step SFTP dirs (from JSON)
        **step_cfg,
    }

    logger.info(
        f"Config ready: {pipeline_name} "
        f"/ {step}"
    )

    logger.info(
        f"  S3 RAW IN : {s3_raw_in}"
    )

    logger.info(
        f"  S3 RAW OLD: {s3_raw_old}"
    )

    logger.info(
        f"  S3 APPS   : {s3_apps}"
    )

    return config

# COMMAND ----------

# DBTITLE 1,S3 Recursive File Listing
# ============================================================
# S3 FILE LISTING (for Step 3)
# ============================================================

def list_files_recursive(path):
    """Recursively list all files in an S3 path."""

    all_files = []

    try:
        items = dbutils.fs.ls(path)
    except Exception as e:
        logger.warning(
            f"Cannot list path '{path}': {e}"
        )
        return all_files

    for item in items:

        if item.name.endswith("/"):
            all_files.extend(
                list_files_recursive(
                    item.path
                )
            )
        else:
            all_files.append(item)

    return all_files