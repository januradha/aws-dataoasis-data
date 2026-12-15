# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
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
    step="step1",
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
    f"Pipeline : {config['pipeline_name']}"
)
logger.info(
    f"Step     : SFTP Output -> Prod/Qual"
)


# COMMAND ----------

# DBTITLE 1,Process Single File (SFTP → SFTP)
# ============================================================
# PROCESS SINGLE FILE
# ============================================================

def process_sftp_to_sftp_file(
    sftp,
    file_name,
    config
):
    """Download from source, upload to each
    destination, then archive."""

    source_dir = config["sftp_source_dir"]
    destinations = config["sftp_destination_dirs"]
    archive_dir = config["sftp_archive_dir"]
    chunk_size = config["chunk_size"]

    source_file = posixpath.join(
        source_dir, file_name
    )

    local_file = f"/tmp/{file_name}"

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

    # --- Download ---
    chunked_download(
        sftp, source_file,
        local_file, chunk_size
    )

    # --- Upload to each destination ---
    for dest_dir in destinations:

        dest_file = posixpath.join(
            dest_dir, file_name
        )

        chunked_upload(
            sftp, local_file,
            dest_file, chunk_size
        )

        logger.info(
            f"  Copied -> {dest_file}"
        )

    # --- Archive source ---
    archive_file = handle_archive(
        sftp, archive_dir, file_name
    )

    sftp.rename(
        source_file, archive_file
    )

    logger.info(
        f"  Archived -> {archive_file}"
    )

    # --- Cleanup ---
    os.remove(local_file)

# COMMAND ----------

# DBTITLE 1,Execute Step 1
# ============================================================
# RUN STEP 1
# ============================================================

logger.info(
    "=" * 60
)
logger.info(
    f"STARTING: {config['pipeline_name']} | "
    f"SFTP Output -> Prod/Qual"
)
logger.info(
    "=" * 60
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

                process_sftp_to_sftp_file(
                    sftp, file_name, config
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
        f"STEP 1 COMPLETE | "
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
    "step": "step1_sftp_to_prod_qual",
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

# COMMAND ----------

# DBTITLE 1,Restore Test Files to Qual Outputs (one-time)
# # ============================================================
# # RESTORE (one-time, self-contained):
# # 1. Undo any partial restore from cancelled
# #    Cell 6 run (remove wrongly copied files
# #    from qual_outputs)
# # 2. Restore ONLY the 61 pipeline-run files
# #    (identified by most recent archive time)
# # ============================================================

# RESTORE_COUNT = 61  # files from pipeline run

# # --- Setup config & creds ---
# try:
#     _cfg = config
#     _crd = creds
# except NameError:
#     _master = (
#         "/Workspace/Users/"
#         "cal1149947@admin.hubtotal.net/"
#         "OASIS Extraction/Config/"
#         "master_oasis_config.json"
#     )
#     _pipe = (
#         "/Workspace/Users/"
#         "cal1149947@admin.hubtotal.net/"
#         "OASIS Extraction/Config/"
#         "sales.json"
#     )
#     _cfg = load_merged_config(
#         master_config_path=_master,
#         pipeline_config_path=_pipe,
#         step="step1",
#         s3_source_bucket=(
#             "odp-aws-dls3-eu-central-1-a-sources"
#         ),
#         s3_apps_bucket=(
#             "odp-aws-dls3-eu-central-1-a-apps"
#         )
#     )
#     _crd = get_credentials(
#         _cfg["sftp_secret_scope"],
#         host="host",
#         username="username",
#         password="password",
#         port="port"
#     )

# sftp, transport = connect_sftp(_crd)

# try:
#     source_dir = _cfg["sftp_source_dir"]
#     archive_dir = _cfg["sftp_archive_dir"]
#     pattern = _cfg["filename_pattern"]

#     # ---- STEP 1: Undo partial restore ----
#     # Any file in qual_outputs that also exists
#     # in archive was wrongly restored by Cell 6.
#     # The pipeline had moved ALL matching files
#     # OUT of qual_outputs, so none should be
#     # there right now.
#     qual_files = set(
#         fn for fn in sftp.listdir(source_dir)
#         if pattern.match(fn)
#     )
#     # Single call for archive — avoid per-file
#     # stat() on 100K+ files
#     all_attrs = sftp.listdir_attr(archive_dir)
#     archive_set = set(
#         e.filename for e in all_attrs
#         if pattern.match(e.filename)
#     )

#     to_remove = qual_files & archive_set

#     for fn in sorted(to_remove):
#         sftp.remove(
#             posixpath.join(source_dir, fn)
#         )
#         logger.info(f"Cleaned: {fn}")

#     logger.info(
#         f"Removed {len(to_remove)} wrongly "
#         f"restored file(s) from {source_dir}"
#     )

#     # ---- STEP 2: Restore only 61 files ----
#     # Reuse all_attrs from Step 1 (already in
#     # memory — no extra SFTP call needed).
#     archive_with_mtime = sorted(
#         [
#             (e.filename, e.st_mtime)
#             for e in all_attrs
#             if pattern.match(e.filename)
#         ],
#         key=lambda x: x[1],
#         reverse=True
#     )

#     files_to_restore = [
#         fn for fn, _ in
#         archive_with_mtime[:RESTORE_COUNT]
#     ]

#     logger.info(
#         f"Restoring {len(files_to_restore)} "
#         f"most recent file(s) from archive"
#     )

#     for file_name in files_to_restore:

#         archive_path = posixpath.join(
#             archive_dir, file_name
#         )
#         restore_path = posixpath.join(
#             source_dir, file_name
#         )

#         with sftp.open(
#             archive_path, "rb"
#         ) as src:
#             with sftp.open(
#                 restore_path, "wb"
#             ) as dst:
#                 while True:
#                     chunk = src.read(32768)
#                     if not chunk:
#                         break
#                     dst.write(chunk)

#         logger.info(
#             f"Restored: {file_name} "
#             f"-> {restore_path}"
#         )

#     logger.info(
#         f"Done. Restored "
#         f"{len(files_to_restore)} file(s) "
#         f"to {source_dir}"
#     )

# finally:
#     safe_close(sftp, transport)
