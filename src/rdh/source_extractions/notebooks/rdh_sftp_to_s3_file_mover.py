# Databricks notebook source
# DBTITLE 1,Install Dependencies
# MAGIC %pip install paramiko --quiet

# COMMAND ----------

# DBTITLE 1,Load Shared Utilities
# MAGIC %run ../../master_data/notebooks/oasis_shared_utils

# COMMAND ----------

# DBTITLE 1,Widgets & Config
# ============================================================
# WIDGETS
# ============================================================

dbutils.widgets.text(
    "master_config_path", "",
    "Full path to master_oasis_config.json"
)

dbutils.widgets.text(
    "pipeline_config_path", "",
    "Full path to pipeline JSON"
)

dbutils.widgets.text(
    "s3_source_bucket",
    "odp-aws-dls3-eu-central-1-a-sources",
    "S3 Source Bucket"
)

dbutils.widgets.text(
    "s3_apps_bucket",
    "odp-aws-dls3-eu-central-1-a-apps",
    "S3 Apps Bucket"
)

dbutils.widgets.dropdown(
    "dry_run", "false",
    ["true", "false"],
    "Dry Run (no file movement)"
)

dbutils.widgets.text(
    "test_file_limit", "0",
    "Max files to process (0 = all)"
)

master_config_path = dbutils.widgets.get(
    "master_config_path"
).strip()

pipeline_config_path = dbutils.widgets.get(
    "pipeline_config_path"
).strip()

s3_source_bucket = dbutils.widgets.get(
    "s3_source_bucket"
).strip()

s3_apps_bucket = dbutils.widgets.get(
    "s3_apps_bucket"
).strip()

dry_run = (
    dbutils.widgets.get("dry_run")
    .strip().lower() == "true"
)

test_file_limit = int(
    dbutils.widgets.get(
        "test_file_limit"
    ).strip() or "0"
)

assert master_config_path, (
    "master_config_path is required. "
    "Pass full path to master_oasis_config.json"
)

assert pipeline_config_path, (
    "pipeline_config_path is required. "
    "Pass full path to pipeline JSON"
)

# ============================================================
# LOAD MERGED CONFIG
# ============================================================

config = load_merged_config(
    master_config_path=master_config_path,
    pipeline_config_path=pipeline_config_path,
    step="step2",
    s3_source_bucket=s3_source_bucket,
    s3_apps_bucket=s3_apps_bucket
)

creds = get_credentials(
    config["sftp_secret_scope"],
    host="host",
    username="username",
    password="password",
    port="port"
)

logger.info(
    f"Pipeline     : {config['pipeline_name']}"
)
logger.info(
    f"Step         : SFTP Prod -> S3 Source"
)
logger.info(
    f"S3 Dest      : {config['s3_raw_in']}"
)
logger.info(
    f"Archive Type : {config.get('archive_type', 'standard')}"
)
logger.info(
    f"Dry Run      : {dry_run}"
)

# COMMAND ----------

# DBTITLE 1,Process Single File (SFTP → S3)
# ============================================================
# PROCESS SINGLE FILE
# ============================================================

def process_sftp_to_s3_file(
    sftp,
    file_name,
    config
):
    """Download from SFTP, upload to S3,
    then archive on SFTP."""

    sftp_source_dir = config["sftp_source_dir"]
    s3_destination = config["s3_raw_in"]
    workspace_tmp = config["workspace_tmp"]
    archive_dir = config["sftp_archive_dir"]
    chunk_size = config["chunk_size"]

    source_file = posixpath.join(
        sftp_source_dir, file_name
    )

    local_file = os.path.join(
        workspace_tmp, file_name
    )

    # --- File info ---
    info = parse_filename(
        file_name,
        config["file_parsing"]
    )

    logger.info(
        f"  Table: {info['table_name']} | "
        f"Country: {info['country']} | "
        f"Date: {info['date']}"
    )

    # --- Download from SFTP ---
    chunked_download(
        sftp, source_file,
        local_file, chunk_size
    )

    # --- Upload to S3 ---
    s3_dest_file = (
        f"{s3_destination.rstrip('/')}/"
        f"{file_name}"
    )

    dbutils.fs.cp(
        f"file:{local_file}",
        s3_dest_file
    )

    logger.info(
        f"  Uploaded -> {s3_dest_file}"
    )

    # --- Cleanup before verification ---
    # (Stock & Margin original behavior)
    if config.get(
        "cleanup_before_verification", False
    ):
        os.remove(local_file)

    # --- S3 verification ---
    if config.get(
        "verify_s3_before_archive", False
    ):
        try:
            dbutils.fs.ls(s3_dest_file)
        except Exception:
            raise Exception(
                f"S3 verification failed "
                f"for {file_name}"
            )

    # --- Archive ---
    archive_type = config.get(
        "archive_type", "standard"
    )

    if archive_type == "overwrite":

        overwrite_sftp_archive(
            sftp, file_name,
            sftp_source_dir, archive_dir
        )

    else:

        standard_sftp_archive(
            sftp, file_name,
            sftp_source_dir, archive_dir
        )

    # --- Standard cleanup after archive ---
    if not config.get(
        "cleanup_before_verification", False
    ):
        os.remove(local_file)

# COMMAND ----------

# DBTITLE 1,Execute Step 2
# ============================================================
# RUN STEP 2
# ============================================================

logger.info(
    "=" * 60
)
logger.info(
    f"STARTING: {config['pipeline_name']} | "
    f"SFTP Prod -> S3 Source"
)
logger.info(
    "=" * 60
)

os.makedirs(
    config["workspace_tmp"],
    exist_ok=True
)

sftp, transport = connect_sftp(creds)

success_count = 0
fail_count = 0
success_files = []
failed_files = []

try:

    files = sftp.listdir(
        config["sftp_source_dir"]
    )

    filtered_files = sorted(
        [
            fn for fn in files
            if config["filename_pattern"].match(fn)
            and config["file_filter"](fn)
        ]
    )

    # --- Apply test file limit ---
    if test_file_limit > 0:
        filtered_files = (
            filtered_files[:test_file_limit]
        )
        logger.info(
            f"TEST MODE: limited to "
            f"{test_file_limit} file(s)"
        )

    logger.info(
        f"Files to process: "
        f"{len(filtered_files)}"
    )

    for idx, file_name in enumerate(
        filtered_files
    ):

        # --- Dry run ---
        if dry_run:

            info = parse_filename(
                file_name,
                config["file_parsing"]
            )

            logger.info(
                f"DRY RUN [{idx + 1}/"
                f"{len(filtered_files)}] "
                f"{file_name} -> "
                f"{config['s3_raw_in']} "
                f"(table={info['table_name']}, "
                f"date={info['date']})"
            )

            success_count += 1
            continue

        # --- Proactive reconnect ---
        if (
            idx > 0
            and idx % config["batch_size"] == 0
        ):

            logger.info(
                f"Reconnecting after "
                f"{idx} files..."
            )

            safe_close(sftp, transport)
            time.sleep(2)
            sftp, transport = (
                connect_sftp(creds)
            )

        # --- Process with retries ---
        processed = False

        for attempt in range(
            1, config["max_retries"] + 1
        ):

            try:

                logger.info(
                    f"[{idx + 1}/"
                    f"{len(filtered_files)}] "
                    f"{file_name}"
                )

                process_sftp_to_s3_file(
                    sftp, file_name, config
                )

                logger.info(
                    f"Done: {file_name}"
                )

                processed = True
                break

            except Exception as e:

                logger.warning(
                    f"Attempt {attempt}/"
                    f"{config['max_retries']} "
                    f"failed for {file_name}: {e}"
                )

                safe_close(sftp, transport)
                time.sleep(5 * attempt)
                sftp, transport = (
                    connect_sftp(creds)
                )

        if processed:
            success_count += 1
            success_files.append(file_name)
        else:
            fail_count += 1
            failed_files.append(file_name)
            logger.error(
                f"All retries exhausted "
                f"for {file_name}"
            )

        time.sleep(0.3)

finally:

    safe_close(sftp, transport)

    logger.info(
        f"STEP 2 COMPLETE | "
        f"Success: {success_count} | "
        f"Failed: {fail_count}"
    )

    if success_files:
        logger.info(
            f"Successful files: "
            f"{success_files}"
        )

    if failed_files:
        logger.info(
            f"Failed files: {failed_files}"
        )


# ============================================================
# EXIT
# ============================================================

exit_payload = {
    "status": (
        "COMPLETED_WITH_FAILURES"
        if failed_files
        else "SUCCESS"
    ),
    "pipeline": config["pipeline_name"],
    "step": "step2_sftp_to_s3_source",
    "success_count": success_count,
    "fail_count": fail_count,
    "success_files": success_files,
    "failed_files": failed_files
}

logger.info(
    f"EXIT: {exit_payload}"
)

dbutils.notebook.exit(
    json.dumps(exit_payload)
)
