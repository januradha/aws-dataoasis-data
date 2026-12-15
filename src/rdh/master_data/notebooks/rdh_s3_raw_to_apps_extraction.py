# Databricks notebook source
# MAGIC %pip install paramiko --quiet

# COMMAND ----------

# DBTITLE 1,Load Shared Utilities
# MAGIC %run ./oasis_shared_utils

# COMMAND ----------

# DBTITLE 1,Databricks widgets

dbutils.widgets.text(
    "flow_name",
    "",
    "Flow Name"
)

dbutils.widgets.text(
    "files_path",
    "",
    "Files Path"
)

dbutils.widgets.text(
    "source_bucket",
    "s3a://odp-aws-dls3-eu-central-1-a-sources",
    "Source Bucket"
)

dbutils.widgets.text(
    "apps_bucket",
    "s3a://odp-aws-dls3-eu-central-1-a-apps",
    "Apps Bucket"
)

dbutils.widgets.text(
    "archive_bucket",
    "s3a://odp-aws-dls3-eu-central-1-a-sources",
    "Archive Bucket"
)

dbutils.widgets.text(
    "source_base_path",
    "OASIS/RAW/Global/Receipt/IN/",
    "Source Base Path"
)

dbutils.widgets.text(
    "destination_base_path",
    "rdh/private/",
    "Destination Base Path"
)

dbutils.widgets.text(
    "destination_file_path",
    "",
    "Destination File Path"
)

dbutils.widgets.text(
    "archive_base_path",
    "",
    "Archive Base Path"
)

dbutils.widgets.text(
    "uc_volume_catalog",
    "",
    "UC Volume Catalog"
)

dbutils.widgets.text(
    "uc_volume_schema",
    "",
    "UC Volume Schema"
)

dbutils.widgets.text(
    "uc_volume_name",
    "",
    "UC Volume Name"
)

dbutils.widgets.dropdown(
    "dry_run",
    "false",
    ["true", "false"],
    "Dry Run"
)

dbutils.widgets.text(
    "test_file_limit",
    "0",
    "Test File Limit"
)

# Optional: comma-separated table prefixes to INCLUDE
# (file name part before first '_', case-insensitive).
# Empty = process all files (backward compatible).
# e.g. stockvaluation,fuelstockvariance,marginreport,inventorystock,stockadjustments
dbutils.widgets.text(
    "include_tables",
    "",
    "Include Tables (empty = all)"
)

# COMMAND ----------

# DBTITLE 1,Get parameters and build paths


FLOW_NAME = dbutils.widgets.get("flow_name").strip()
FILES_PATH = dbutils.widgets.get("files_path").strip()

SOURCE_BUCKET = dbutils.widgets.get("source_bucket").strip()
APPS_BUCKET = dbutils.widgets.get("apps_bucket").strip()
ARCHIVE_BUCKET = dbutils.widgets.get("archive_bucket").strip()

SOURCE_BASE_PATH = dbutils.widgets.get(
    "source_base_path"
).strip()

DESTINATION_BASE_PATH = dbutils.widgets.get(
    "destination_base_path"
).strip()

DESTINATION_FILE_PATH = dbutils.widgets.get(
    "destination_file_path"
).strip()

ARCHIVE_BASE_PATH = dbutils.widgets.get(
    "archive_base_path"
).strip()

UC_VOLUME_CATALOG = dbutils.widgets.get(
    "uc_volume_catalog"
).strip()

UC_VOLUME_SCHEMA = dbutils.widgets.get(
    "uc_volume_schema"
).strip()

UC_VOLUME_NAME = dbutils.widgets.get(
    "uc_volume_name"
).strip()

DRY_RUN = (
    dbutils.widgets.get("dry_run")
    .strip()
    .lower()
    == "true"
)

TEST_FILE_LIMIT = int(
    dbutils.widgets.get("test_file_limit").strip()
)

SOURCE_PATH = (
    f"{SOURCE_BUCKET.rstrip('/')}/"
    f"{SOURCE_BASE_PATH.strip('/')}/"
)

if FILES_PATH:
    SOURCE_PATH = (
        f"{SOURCE_PATH.rstrip('/')}/"
        f"{FILES_PATH.strip('/')}/"
    )

DESTINATION_ROOT = (
    f"{APPS_BUCKET.rstrip('/')}/"
    f"{DESTINATION_BASE_PATH.strip('/')}/"
    f"{DESTINATION_FILE_PATH.strip('/')}/"
)

ARCHIVE_ROOT = (
    f"{ARCHIVE_BUCKET.rstrip('/')}/"
    f"{ARCHIVE_BASE_PATH.strip('/')}/"
)

print("=" * 80)
print("CONFIGURATION")
print("=" * 80)
print(f"Flow Name             : {FLOW_NAME}")
print(f"Source Path           : {SOURCE_PATH}")
print(f"Apps Destination Root : {DESTINATION_ROOT}")
print(f"Archive Root          : {ARCHIVE_ROOT}")
print(f"UC Volume Catalog     : {UC_VOLUME_CATALOG}")
print(f"UC Volume Schema      : {UC_VOLUME_SCHEMA}")
print(f"UC Volume Name        : {UC_VOLUME_NAME}")
print(f"Dry Run               : {DRY_RUN}")
print(f"Test File Limit       : {TEST_FILE_LIMIT}")
print("=" * 80)

if not FLOW_NAME:
    raise ValueError("Flow Name cannot be empty.")

if FLOW_NAME.upper() == "BBL":
    if not UC_VOLUME_CATALOG:
        raise ValueError("UC Volume Catalog is required for BBL.")
    if not UC_VOLUME_SCHEMA:
        raise ValueError("UC Volume Schema is required for BBL.")
    if not UC_VOLUME_NAME:
        raise ValueError("UC Volume Name is required for BBL.")

# COMMAND ----------

# DBTITLE 1,Validate parameters and get source files

print(SOURCE_PATH)
source_files = [
    f.path for f in list_files_recursive(
        SOURCE_PATH
    )
]

# BBL should process ZIP files only
if FLOW_NAME.upper() == "BBL":

    source_files = [
        file_path
        for file_path in source_files
        if get_file_name(file_path)
        .lower()
        .endswith(".zip")
    ]

# Optional table filter (e.g. Stock & Margin files only)
INCLUDE_TABLES = [
    t.strip().lower()
    for t in dbutils.widgets.get("include_tables").split(",")
    if t.strip()
]

if INCLUDE_TABLES:

    source_files = [
        file_path
        for file_path in source_files
        if get_file_name(file_path)
        .split("_")[0]
        .lower()
        in INCLUDE_TABLES
    ]

    print(f"Include tables filter: {INCLUDE_TABLES}")

# Apply test limit
if TEST_FILE_LIMIT > 0:
    source_files = source_files[:TEST_FILE_LIMIT]

print("=" * 80)
print("SOURCE FILES")
print("=" * 80)

print(
    f"Files to process: {len(source_files)}"
)

for source_file in source_files:
    print(f"SOURCE: {source_file}")

# COMMAND ----------

# DBTITLE 1,Process files


results = []

for source_file in source_files:

    file_name = get_file_name(source_file)

    result = {
        "flow_name": FLOW_NAME,
        "source_file": source_file,
        "file_name": file_name,
        "status": "STARTED",
        "country": None,
        "date": None,
        "destination_file": None,
        "archive_file": None,
        "error": None
    }

    try:

        # STEP 1: Metadata
        
        print(f"Processing file: {file_name}")
        
        metadata = extract_file_metadata(
            file_name=file_name,
            flow_name=FLOW_NAME
        )

        country = metadata["country"]
        file_date = metadata["date"]

        result["country"] = country
        result["date"] = file_date

        print(f"Country       : {country}")
        print(f"Date          : {file_date}")
        print(f"Table         : {metadata['table_name']}")
        print(f"Feed Name     : {metadata.get('feed_name')}")
        print(f"Timestamp     : {metadata.get('timestamp')}")


        # STEP 2: Output filename
        
        output_file_name = build_output_file_name(
            file_name=file_name,
            flow_name=FLOW_NAME,
            metadata=metadata
        )

        print(
            f"Output file   : {output_file_name}"
        )


        # STEP 3: Final Apps destination
        
        destination_file = build_destination_path(
            file_name=output_file_name,
            flow_name=FLOW_NAME,
            destination_file_path=DESTINATION_ROOT,
            country=country
        )

        result["destination_file"] = destination_file

        print(
            f"Destination   : {destination_file}"
        )


        # STEP 4: Dry run
        
        if DRY_RUN:

            result["status"] = "DRY_RUN"

            print(
                f"[DRY RUN] "
                f"{file_name} -> {destination_file}"
            )

            results.append(result)
            continue


        # =====================================================
        # STEP 5: Source → Apps
        # =====================================================

        print(
            "Processing source file..."
        )

        process_source_file(
            source_file=source_file,
            destination_file=destination_file,
            flow_name=FLOW_NAME,
            metadata=metadata,
            uc_volume_catalog=UC_VOLUME_CATALOG,
            uc_volume_schema=UC_VOLUME_SCHEMA,
            uc_volume_name=UC_VOLUME_NAME
        )

        print(
            "Source processing completed successfully."
        )


        # =====================================================
        # STEP 6: Archive original source
        #
        # Only happens after Apps copy succeeds.
        # =====================================================

        print(
            "Archiving source file..."
        )

        archived_file = archive_file(
            source_file=source_file,
            archive_base_path=ARCHIVE_ROOT,
            flow_name=FLOW_NAME,
            country=country,
            file_date=file_date,
            uc_volume_catalog=UC_VOLUME_CATALOG,
            uc_volume_schema=UC_VOLUME_SCHEMA,
            uc_volume_name=UC_VOLUME_NAME
        )

        result["archive_file"] = archived_file
        result["status"] = "SUCCESS"

        print(
            f"Archive      : {archived_file}"
        )

        print(
            f"SUCCESS: {file_name}"
        )


    except Exception as e:

        result["status"] = "FAILED"
        result["error"] = str(e)

        print("")
        print(f"FAILED: {file_name}")
        print(f"ERROR: {str(e)}")


    results.append(result)

# COMMAND ----------

# DBTITLE 1,Results and summary
# results_df = spark.createDataFrame(results)

# display(results_df)

# summary_df = (
#     results_df
#     .groupBy("flow_name", "status")
#     .count()
#     .orderBy("flow_name", "status")
# )

# display(summary_df)

# success_count = sum(
#     1 for r in results
#     if r["status"] == "SUCCESS"
# )

# failed_count = sum(
#     1 for r in results
#     if r["status"] == "FAILED"
# )

# dry_run_count = sum(
#     1 for r in results
#     if r["status"] == "DRY_RUN"
# )

# print(f"Total processed : {len(results)}")
# print(f"Success         : {success_count}")
# print(f"Failed          : {failed_count}")
# print(f"Dry Run         : {dry_run_count}")