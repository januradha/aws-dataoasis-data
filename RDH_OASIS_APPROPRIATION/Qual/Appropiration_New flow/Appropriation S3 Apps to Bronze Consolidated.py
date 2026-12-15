# Databricks notebook source
# DBTITLE 1,S3 Apps to Bronze - Consolidated Appropriation Load
# MAGIC %md
# MAGIC ## S3 Apps → Bronze (Consolidated)
# MAGIC Load all appropriation CSV files from S3 Apps bucket into **one consolidated bronze table** with `Category` + `Fuel_Stock_Differences` unpivot.

# COMMAND ----------

# DBTITLE 1,Import Necessary Libraries and Define Functions
# Load centralized widgets
%run ./Appropiration_Widgets

import datetime as dt
import os
import re
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from delta.tables import DeltaTable
from functools import reduce

# --- Configuration from Widgets ---
target_table = dbutils.widgets.get("target_bronze_table")
s3_base_path = dbutils.widgets.get("s3_base_path")

print(f"S3 Apps Path   : {s3_base_path}")
print(f"Target Table   : {target_table}")

# COMMAND ----------

# DBTITLE 1,Define Base and Full Paths for S3 Directory
def sanitize_column_name(name):
    """Sanitize column names for Delta compatibility."""
    return re.sub(r'[ ,;{}()\n\t=\/]', '_', name.strip())

def get_meta_data(full_file_path):
    """Extract country and date_comptable from file name like MQ_20250702102017.csv"""
    file_name = os.path.splitext(os.path.basename(full_file_path))[0]
    parts = file_name.split('_')
    if len(parts) == 2:
        country = parts[0].upper()
        date_comptable = parts[1][:8]  # First 8 digits: YYYYMMDD
        return country, date_comptable
    else:
        raise ValueError(f"Unexpected file name format: {file_name}")

def standardize_category(category_col):
    """Standardize Category: UPPER, hyphens→underscore, accents, clean underscores."""
    return F.regexp_replace(
        F.regexp_replace(
            F.regexp_replace(
                F.regexp_replace(
                    F.regexp_replace(
                        F.upper(category_col),
                        "-", "_"),
                    "\u00c9", "E"),
                "_+", "_"),
            "_$", ""),
        "^_", "")

def move_file(file, destination):
    """Move file to destination (archive or reject)."""
    file_dest = os.path.join(destination, os.path.basename(file))
    dbutils.fs.mv(file, file_dest)
    print(f"  Moved → {file_dest}")

# COMMAND ----------

# DBTITLE 1,Extract Table, Country, and Date from File Path
# --- Discover all CSV files from country subfolders ---
subfolders = dbutils.fs.ls(s3_base_path)
subfolders = [folder.path for folder in subfolders if folder.isDir()]

files = []
for folder in subfolders:
    input_folder = folder + "IN/"
    try:
        files_in_folder = dbutils.fs.ls(input_folder)
        for file in files_in_folder:
            if file.isFile() and file.name.endswith(".csv"):
                files.append(file.path)
    except Exception as e:
        print(f"Could not access: {input_folder} — {e}")

print(f"\nFound {len(files)} CSV files to process")
for f in files[:5]:
    print(f"  {f}")
if len(files) > 5:
    print(f"  ... and {len(files) - 5} more")


# COMMAND ----------

# DBTITLE 1,List and Print File Paths from Country Subdirectories
# --- Define common columns (expected in all files) ---
common_cols = [
    'SAP_PROFIT_CENTER', 'Site_name', 'FCC_solution_Release',
    'Target_POS_BOS_solution', 'POS_Installation_date', 'EFT_connected',
    'ATG_active', 'Active_sites', 'Days_without_shift_closing_Qty',
    'Days_without_closing_Icon', 'Day_without_dipping_Qty',
    'Day_without_dipping_Icon', 'Accounting_days_without_records_Qty',
    'Accounting_days_without_records_Icon', 'Number_of_days_with_connection',
    'DataTransfer_DaysWithoutData', 'DataTransfer_status'
]

# --- Process each file: Read CSV, Unpivot Fuel columns, Standardize ---
all_dfs = []
processed = 0
errors = []

for file in files:
    try:
        country, date_comptable = get_meta_data(file)
        # accounting_date = date_comptable - 1 day (business rule)
        accounting_date = (dt.datetime.strptime(date_comptable, '%Y%m%d') - dt.timedelta(days=1)).date()

        # Read CSV and sanitize column names
        df = spark.read.option("header", "true").csv(file)
        df = df.toDF(*[sanitize_column_name(c) for c in df.columns])

        # Get columns in this file
        file_cols = df.columns

        # Identify fuel stock columns to unpivot
        fuel_cols = [c for c in file_cols if c.startswith('Fuel_Stock_Differences_') and c.endswith('_Qty')]

        # Select available common columns
        available_common = [c for c in common_cols if c in file_cols]

        if fuel_cols:
            # Unpivot: Fuel_Stock_Differences_GAS_Qty -> Category="GAS", Fuel_Stock_Differences=<value>
            stack_exprs = []
            for fc in fuel_cols:
                category = fc.replace('Fuel_Stock_Differences_', '').replace('_Qty', '')
                stack_exprs.append(f"'{category}', `{fc}`")
            stack_str = f"stack({len(fuel_cols)}, {', '.join(stack_exprs)}) as (Category, Fuel_Stock_Differences)"

            df_unpivoted = df.select(
                *[F.col(c) for c in available_common],
                F.expr(stack_str)
            )
            # Standardize Category
            df_unpivoted = df_unpivoted.withColumn("Category", standardize_category(F.col("Category")))
        else:
            # No fuel columns - add NULL Category and Fuel_Stock_Differences
            df_unpivoted = df.select(
                *[F.col(c) for c in available_common],
                F.lit(None).cast(StringType()).alias('Category'),
                F.lit(None).cast(StringType()).alias('Fuel_Stock_Differences')
            )

        # Add metadata columns
        df_unpivoted = df_unpivoted \
            .withColumn('country_code', F.lit(country)) \
            .withColumn('date_comptable', F.lit(date_comptable)) \
            .withColumn('Accountable_Date', F.lit(accounting_date).cast('date')) \
            .withColumn('Country', F.lit(country)) \
            .withColumn('Date_inserted', F.current_timestamp())

        all_dfs.append(df_unpivoted)
        processed += 1

    except Exception as e:
        print(f"❌ Error: {file} — {e}")
        errors.append((file, str(e)))

print(f"\n\u2705 Processed {processed}/{len(files)} files successfully")
if errors:
    print(f"❌ {len(errors)} files failed")

# COMMAND ----------

# DBTITLE 1,Load the file data from s3 to bronze tables
# --- Union all processed DataFrames ---
if not all_dfs:
    print("No data to load. Exiting.")
    dbutils.notebook.exit("No files processed")

result_df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), all_dfs)
print(f"Total rows to load: {result_df.count()}")

# --- Load to Bronze: Create once, Merge on subsequent runs ---
table_exists = spark.catalog.tableExists(target_table)

if not table_exists:
    # First run: CREATE the table
    result_df.write.format("delta").saveAsTable(target_table)
    print(f"\n\u2705 Created (first run): {target_table}")
else:
    # Subsequent runs: MERGE
    delta_target = DeltaTable.forName(spark, target_table)

    # Match on all columns except date_comptable and Date_inserted
    match_cols = [c for c in result_df.columns if c not in ('date_comptable', 'Date_inserted')]
    merge_condition = " AND ".join(
        [f"target.`{c}` <=> source.`{c}`" for c in match_cols]
    )

    delta_target.alias("target").merge(
        result_df.alias("source"),
        merge_condition
    ).whenMatchedUpdate(
        set={
            "date_comptable": "source.date_comptable",
            "Date_inserted": "source.Date_inserted"
        }
    ).whenNotMatchedInsertAll().execute()

    print(f"\n\u2705 Merged into: {target_table}")

# --- Stats ---
print(f"   Rows      : {spark.table(target_table).count()}")
print(f"   Countries : {spark.table(target_table).select('Country').distinct().count()}")
print(f"   Categories: {spark.table(target_table).select('Category').distinct().count()}")

# --- Move processed files to archive, failed to reject ---
for file in files:
    try:
        country, _ = get_meta_data(file)
        if (file, any) not in [(e[0], e[1]) for e in errors]:
            archive_path = f"{s3_base_path}{country}/old/"
            move_file(file, archive_path)
    except:
        pass

for file, err in errors:
    try:
        country, _ = get_meta_data(file)
        reject_path = f"{s3_base_path}{country}/reject/"
        move_file(file, reject_path)
    except:
        pass

display(spark.table(target_table).limit(10))