# Databricks notebook source
# DBTITLE 1,Imports
import os
import re
import shutil
import zipfile
from datetime import datetime
import json
import time
import posixpath
import logging
import paramiko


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

# DBTITLE 1,Common path/file functions
def get_file_name(file_path):
    """
    Return file name from an S3/DBFS/Volume path.
    """
    return file_path.rstrip("/").split("/")[-1]


def join_path(*parts):
    """
    Join path parts while preserving S3/Volume path format.
    """
    return "/".join(str(part).strip("/") for part in parts if part not in [None, ""])


def copy_file(source_path, destination_path):
    """
    Copy a file using Databricks dbutils.
    """
    dbutils.fs.cp(source_path, destination_path, True)


def delete_file(file_path):
    """
    Delete a file using Databricks dbutils.
    """
    dbutils.fs.rm(file_path, True)

# COMMAND ----------

# DBTITLE 1,List source files
def list_files_recursive(source_path):
    """
    Recursively list files from an S3 path.
    Returns file paths only.
    """

    files = []

    def _list(path):
        for item in dbutils.fs.ls(path):

            if item.isDir():
                _list(item.path)
            else:
                files.append(item.path)

    _list(source_path)

    return files

# COMMAND ----------

# DBTITLE 1,Extract file metadata
def extract_file_metadata(file_name, flow_name):
    """
    Extract table name, country and date based on flow name/file format.

    Supported flows:
        BBL
        APPROPRIATION
        OASIS_SALES
        S&M
    """

    flow_name = flow_name.strip().upper()

    # ---------------------------------------------------------
    # BBL
    #
    # Example:
    # BBL-FR_TKV_LIGNETICKET.20260914061855.zip
    #
    # country = FR
    # date    = 20260914
    # table   = bbl_ligneticket
    # feed    = BBL-FR_TKV_LIGNETICKET
    # ---------------------------------------------------------
    if flow_name == "BBL":

        pattern = r"^BBL-([A-Z]{2})_.*?([A-Z0-9]+)\.(\d{14})\.zip$"

        match = re.match(pattern, file_name, re.IGNORECASE)

        if not match:
            raise ValueError(
                f"Unable to extract BBL metadata from file: {file_name}"
            )

        country = match.group(1).upper()
        timestamp = match.group(3)
        date = timestamp[:8]

        feed_name = file_name.rsplit(".", 2)[0]

        table_name = (
            feed_name
            .replace(f"BBL-{country}_", "")
            .lower()
        )

        return {
            "file_name": file_name,
            "country": country,
            "date": date,
            "timestamp": timestamp,
            "table_name": table_name,
            "feed_name": feed_name
        }

    # ---------------------------------------------------------
    # APPROPRIATION
    #
    # Example:
    # UG_20250101032410.csv
    #
    # country = UG
    # date    = 20250101
    # table   = appropriation_consolidated
    # ---------------------------------------------------------
    elif flow_name == "APPROPRIATION":

        pattern = r"^([A-Z]{2})_(\d{14})\.csv$"

        match = re.match(pattern, file_name, re.IGNORECASE)

        if not match:
            raise ValueError(
                f"Unable to extract Appropriation metadata from file: {file_name}"
            )

        country = match.group(1).upper()
        timestamp = match.group(2)
        date = timestamp[:8]

        return {
            "file_name": file_name,
            "country": country,
            "date": date,
            "timestamp": timestamp,
            "table_name": "appropriation_consolidated"
        }

    # ---------------------------------------------------------
    # OASIS / S&M
    #
    # Example:
    # Transactions_ZM_20260916.csv
    # FuelStockVariance_MA_20260201.csv
    #
    # table   = Transactions / FuelStockVariance
    # country = ZM / MA
    # date    = 20260916 / 20260201
    # ---------------------------------------------------------
    elif flow_name in ["OASIS_SALES", "S&M"]:

        # Optional _NN suffix (e.g. StockValuation_JM_20260408_01.csv)
        pattern = r"^(.+)_([A-Z]{2})_(\d{8})(?:_\d{2})?\.csv$"

        match = re.match(pattern, file_name, re.IGNORECASE)

        if not match:
            raise ValueError(
                f"Unable to extract OASIS/S&M metadata from file: {file_name}"
            )

        table_name = match.group(1)
        country = match.group(2).upper()
        date = match.group(3)

        return {
            "file_name": file_name,
            "country": country,
            "date": date,
            "timestamp": None,
            "table_name": table_name
        }

    else:
        raise ValueError(
            f"Unsupported flow name: {flow_name}"
        )

# COMMAND ----------

# DBTITLE 1,Build destination path
def build_destination_path(
    file_name,
    flow_name,
    destination_file_path,
    country
):
    """
    Build Apps destination path based on flow name.

    destination_file_path is the pipeline-specific destination folder.

    Examples:

    BBL:
    rdh/private/BBL/BBL-FR_TKV_LIGNETICKET/IN/...

    OASIS_SALES (table folder required by apps_to_bronze config):
    rdh/private/OASIS/NTT/ARTICLE/FR/IN/...

    S&M:
    rdh/private/OASIS/NTT/FR/IN/...

    Appropriation:
    rdh/private/OASIS/NTT_APPROPRIATION/UG/IN/...
    """

    flow_name = flow_name.strip().upper()

    # BBL
    if flow_name == "BBL":

        feed_name = file_name.rsplit(".", 2)[0]

        destination_path = (
            f"{destination_file_path.rstrip('/')}/"
            f"{feed_name}/IN/"
            f"{file_name}"
        )

        return destination_path

    # Appropriation
    elif flow_name == "APPROPRIATION":

        destination_path = (
            f"{destination_file_path.rstrip('/')}/"
            f"{country}/IN/"
            f"{file_name}"
        )

        return destination_path

    # OASIS SALES: {dest}/{TABLE}/{COUNTRY}/IN/{file}
    # e.g. Article_AO_20260924.csv -> NTT/ARTICLE/AO/IN/Article_AO_20260924.csv
    elif flow_name == "OASIS_SALES":

        table_folder = file_name.split("_")[0].upper()

        destination_path = (
            f"{destination_file_path.rstrip('/')}/"
            f"{table_folder}/{country}/IN/"
            f"{file_name}"
        )

        return destination_path

    # S&M
    # S&M: same layout as OASIS SALES (required by
    # stockandmargin_apps_to_bronze_config.json)
    # e.g. MarginReport_AO_20260924.csv -> NTT/MARGINREPORT/AO/IN/...
    elif flow_name == "S&M":

        table_folder = file_name.split("_")[0].upper()

        destination_path = (
            f"{destination_file_path.rstrip('/')}/"
            f"{table_folder}/{country}/IN/"
            f"{file_name}"
        )

        return destination_path

    else:
        raise ValueError(
            f"Unsupported flow name: {flow_name}"
        )

# COMMAND ----------

# DBTITLE 1,Build BBL output filename
def build_output_file_name(
    file_name,
    flow_name,
    metadata
):
    """
    Build final Apps file name.

    BBL:
        BBL-FR_TKV_LIGNETICKET.20260914061855.zip
        ->
        BBL-FR_TKV_LIGNETICKET.20260914061855.csv

    Other flows:
        Original CSV file name is retained.
    """

    flow_name = flow_name.strip().upper()

    if flow_name == "BBL":

        feed_name = metadata["feed_name"]
        timestamp = metadata["timestamp"]

        return f"{feed_name}.{timestamp}.csv"

    return file_name

# COMMAND ----------

# DBTITLE 1,Extract ZIP to UC Volume
def extract_zip_to_volume(
    zip_file_path,
    volume_temp_path
):
    """
    Extract BBL ZIP file into a UC Volume temporary location.

    Returns the extracted directory.
    """

    file_name = get_file_name(zip_file_path)

    local_zip_path = f"/tmp/{file_name}"
    local_extract_path = f"/tmp/{file_name}_extract"

    # Copy ZIP from S3 to local driver
    dbutils.fs.cp(
        zip_file_path,
        f"file:{local_zip_path}",
        True
    )

    # Clean previous extraction
    if os.path.exists(local_extract_path):
        shutil.rmtree(local_extract_path)

    os.makedirs(local_extract_path, exist_ok=True)

    # Extract ZIP
    with zipfile.ZipFile(local_zip_path, "r") as zip_ref:
        zip_ref.extractall(local_extract_path)

    # Create Volume directory
    dbutils.fs.mkdirs(volume_temp_path)

    # Copy extracted files to UC Volume
    for root, dirs, files in os.walk(local_extract_path):

        for file_name in files:

            local_file = os.path.join(root, file_name)

            relative_file = os.path.relpath(
                local_file,
                local_extract_path
            )

            volume_file = (
                f"{volume_temp_path.rstrip('/')}/"
                f"{relative_file}"
            )

            volume_directory = os.path.dirname(volume_file)

            dbutils.fs.mkdirs(volume_directory)

            dbutils.fs.cp(
                f"file:{local_file}",
                volume_file,
                True
            )

    # Cleanup local driver files
    if os.path.exists(local_zip_path):
        os.remove(local_zip_path)

    if os.path.exists(local_extract_path):
        shutil.rmtree(local_extract_path)

    return volume_temp_path

# COMMAND ----------

# DBTITLE 1,Find extracted file
def find_extracted_file(
    volume_temp_path,
    feed_name
):
    """
    Find the CSV extracted from the BBL ZIP.

    Expected:
        BBL-FR_TKV_LIGNETICKET.csv
    """

    expected_file_name = f"{feed_name}.csv"

    files = list_files_recursive(volume_temp_path)

    for file_path in files:

        if get_file_name(file_path).lower() == expected_file_name.lower():
            return file_path

    raise FileNotFoundError(
        f"Expected extracted file '{expected_file_name}' "
        f"was not found in {volume_temp_path}"
    )

# COMMAND ----------

# DBTITLE 1,Archive function
def archive_file(
    source_file,
    archive_base_path,
    flow_name,
    country,
    file_date,
    uc_volume_catalog="",
    uc_volume_schema="",
    uc_volume_name=""
):
    file_name = get_file_name(source_file)

    # Use UC Volume when parameters are provided
    # (required for USER_ISOLATION clusters that
    # cannot write directly to S3)
    if uc_volume_catalog and uc_volume_schema and uc_volume_name:
        archive_directory = (
            f"/Volumes/"
            f"{uc_volume_catalog.strip()}/"
            f"{uc_volume_schema.strip()}/"
            f"{uc_volume_name.strip()}/"
            f"archive/{flow_name.strip().lower()}/"
            f"{file_date[:4]}/"
            f"{file_date[4:6]}/"
            f"{file_date[6:8]}"
        )
    else:
        # Fallback to S3 archive path
        archive_directory = (
            f"{archive_base_path.rstrip('/')}/"
            f"{file_date[:4]}/"
            f"{file_date[4:6]}/"
            f"{file_date[6:8]}"
        )

    # Exact destination for ONE source ZIP
    archive_file_path = (
        f"{archive_directory}/"
        f"{file_name}"
    )

    print("")
    print("ARCHIVE")
    print(f"Source       : {source_file}")
    print(f"Archive Dir  : {archive_directory}")
    print(f"Archive File : {archive_file_path}")

    dbutils.fs.mkdirs(archive_directory)

    print("Archive directory ready.")

    # Copy ONLY the current source ZIP
    dbutils.fs.cp(
        source_file,
        archive_file_path,
        True
    )

    print("Archive copy completed.")

    # Verify the exact archived file
    dbutils.fs.ls(archive_file_path)

    print("Archive verification completed.")

    # Delete ONLY the original source file
    try:
        dbutils.fs.rm(
            source_file,
            True
        )
        print("Source file deleted.")
    except Exception as e:
        print(
            f"WARNING: Could not delete source file "
            f"(no write access to source bucket): {e}"
        )

    return archive_file_path

# COMMAND ----------

# DBTITLE 1,Cleanup temporary BBL files
def cleanup_temp_path(volume_temp_path):
    """
    Remove temporary extracted files from UC Volume.
    """

    try:
        dbutils.fs.rm(volume_temp_path, True)
    except Exception:
        pass

# COMMAND ----------

def process_source_file(
    source_file,
    destination_file,
    flow_name,
    metadata,
    uc_volume_catalog,
    uc_volume_schema,
    uc_volume_name
):
    """
    Process a source file.

    BBL:
        S3 ZIP
            -> UC Volume temporary extraction
            -> CSV
            -> Apps S3 destination

    Other flows:
        Source file
            -> Apps S3 destination

    The UC Volume is used ONLY as temporary storage.
    The final folder structure is controlled by destination_file.
    """

    flow_name = flow_name.strip().upper()

    # =========================================================
    # BBL PROCESSING
    # =========================================================
    if flow_name == "BBL":

        # -----------------------------------------------------
        # Temporary UC Volume location
        #
        # IMPORTANT:
        # Do NOT add tmp_extract here.
        #
        # The UC Volume passed from the notebook is already:
        #
        # /Volumes/
        #   new_mobilities_and_marketing/
        #   ba_retaildatahub__d__bronze/
        #   tmp_extract/
        #
        # This location is temporary only.
        # -----------------------------------------------------
        volume_temp_path = (
            f"/Volumes/"
            f"{uc_volume_catalog.strip()}/"
            f"{uc_volume_schema.strip()}/"
            f"{uc_volume_name.strip()}/"
        )

        try:

            # =================================================
            # STEP 1: Extract ZIP into temporary UC Volume
            # =================================================
            print("")
            print("=" * 80)
            print("BBL PROCESSING")
            print("=" * 80)

            print(f"Source ZIP     : {source_file}")
            print(f"Temp location  : {volume_temp_path}")
            print(f"Destination    : {destination_file}")

            extract_zip_to_volume(
                zip_file_path=source_file,
                volume_temp_path=volume_temp_path
            )

            # =================================================
            # STEP 2: Find CSV extracted from ZIP
            # =================================================
            #
            # The ZIP currently contains:
            #
            #     bbl_articles.csv
            #
            # We should NOT assume that the CSV name is:
            #
            #     BBL-FR_PRD_ARTICLES.csv
            #
            # Instead, find the CSV that was actually extracted.
            # =================================================

            extracted_files = list_files_recursive(volume_temp_path)

            csv_files = [
                path
                for path in extracted_files
                if path.lower().endswith(".csv")
            ]

            if not csv_files:
                raise FileNotFoundError(
                    "No CSV file was found after extracting the BBL ZIP.\n"
                    f"Source ZIP: {source_file}\n"
                    f"Temporary location: {volume_temp_path}"
                )

            if len(csv_files) > 1:
                print("WARNING: Multiple CSV files found:")
                for csv_file in csv_files:
                    print(f"  {csv_file}")

            # Use the first CSV found.
            extracted_file = csv_files[0]

            print(f"Extracted CSV  : {extracted_file}")

            # =================================================
            # STEP 3: Create FINAL Apps destination directory
            # =================================================
            #
            # destination_file comes from the MAIN NOTEBOOK.
            #
            # Example:
            #
            # s3://.../rdh/private/BBL/
            # BBL-FR_PRD_ARTICLES/
            # IN/
            # BBL-FR_PRD_ARTICLES.20260909013304.csv
            #
            # This is the structure we care about.
            # =================================================

            destination_directory = destination_file.rsplit("/", 1)[0]

            print(f"Apps directory : {destination_directory}")

            dbutils.fs.mkdirs(destination_directory)

            # =================================================
            # STEP 4: Copy CSV from UC Volume to Apps
            # =================================================
            print("")
            print("Copying CSV to Apps...")
            print(f"FROM : {extracted_file}")
            print(f"TO   : {destination_file}")

            dbutils.fs.cp(
                extracted_file,
                destination_file,
                True
            )

            print("CSV copy completed.")

            # =================================================
            # STEP 5: Verify final Apps file
            # =================================================
            print("")
            print("Verifying Apps destination...")

            dbutils.fs.ls(destination_file)

            print("")
            print("SUCCESS: BBL CSV copied to Apps.")
            print(f"Final file: {destination_file}")

            return destination_file

        finally:

            # =================================================
            # STEP 6: Cleanup temporary UC Volume
            # =================================================
            #
            # This removes ONLY the temporary extracted files.
            #
            # It does NOT affect the Apps destination.
            # =================================================

            try:
                cleanup_temp_path(volume_temp_path)
            except Exception as cleanup_error:
                print(
                    f"WARNING: Temporary cleanup failed: "
                    f"{cleanup_error}"
                )

    # =========================================================
    # NON-BBL PROCESSING
    # =========================================================
    else:

        print("")
        print("=" * 80)
        print("NON-BBL FILE PROCESSING")
        print("=" * 80)

        print(f"Source      : {source_file}")
        print(f"Destination : {destination_file}")

        destination_directory = destination_file.rsplit("/", 1)[0]

        # Create Apps destination directory
        dbutils.fs.mkdirs(destination_directory)

        # Copy source file directly to Apps
        dbutils.fs.cp(
            source_file,
            destination_file,
            True
        )

        # Verify
        dbutils.fs.ls(destination_file)

        print("")
        print("SUCCESS: File copied to Apps.")
        print(f"Final file: {destination_file}")

        return destination_file

# COMMAND ----------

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
