# Databricks notebook source
# MAGIC %md
# MAGIC ## Import librairies

# COMMAND ----------

# DBTITLE 1,Import Necessary Libraries and Define Functions
import pandas as pd
import datetime as dt
import time
import json
import boto3
import os
import re
from pyspark.sql.functions import col, lit, to_timestamp, when
from pathlib import Path
from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Define Spark Schemas for Various Tables
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType

# ✅ Initialize Spark Session
spark = SparkSession.builder.appName("BBL_Schema").getOrCreate()

# ✅ Generic Schema Creator Function
def create_struct_type(columns):
    return StructType([StructField(name, StringType(), nullable) for name, nullable in columns])

bbl_articles_columns = [
    ("CD_ARTICLEINT", True), ("CD_GENCODEPRD", True), ("LIB_ARTICLEPRD", True),
    ("CD_FAMILLEELF", True), ("CD_SEGMENTPRD", True), ("IND_PREMPRIXPRD", True),
    ("IND_MARQNATIOPRD", True), ("IND_MARQDISTRPRD", True), ("CD_TAUXTVA", True),
    ("DT_CREATION", True), ("CD_APPLICREAT", True), ("IND_ARTGENERIQUE", True),
    ("IND_TRANSFERTART", True), ("CD_TYPEEURODATA", True), ("LIB_MNEMONIQUE", True),
    ("MT_FACTEURCONV", True), ("IND_INDICEPRIX", True), ("MT_DERNIERPU_TTC", True),
    ("DT_DERNIERVENTE", True), ("LIB_INDUSTRIEL", True), ("LIB_CONTENANCE", True),
    ("DT_MODIF", True), ("CD_ZONE1", True), ("CD_ZONE2", True), ("CD_ZONE3", True),
    ("CD_FAMILLEGR", True), ("CD_APPLIMODIF", True), ("CD_ITEMIDESO", True),
    ("CD_ZONE4", True), ("CD_ZONE5", True), ("CD_STATUT", True), ("DT_STATUT", True),
    ("LIB_CONTENANCE_UNITE", True), ("CD_SOCLE_MODULE", True), ("IND_ESSENTIEL", True),
    ("IND_INNOVATION", True), ("IND_PLAN_COLLECTION", True), ("MT_PVC_TTC", True),
    ("DT_AAAA_PLAN_COLLECTION", True), ("IND_TECHNIQUE", True),
    ("DT_EXPORT_FLUX_QUOTIDIEN", True), ("DT_EXPORT_FLUX_FOCUS", True),
    ("CD_ZONE6", True), ("CD_ZONE7", True), ("CD_ZONE8", True),
    ("DATE_COMPTABLE", True), ("COUNTRY_CODE", True),
    ("date_creation", True), ("date_modification", True)
]
bbl_familles_columns = [
    ("CD_FAMILLEPRD", True), ("LIB_FAMILLEPRD", True), ("CD_GRDFAMILLEPRD", True),
    ("DATE_COMPTABLE", True), ("COUNTRY_CODE", True),
    ("date_creation", True), ("date_modification", True)
]
bbl_familles_niv1_columns = [
    ("CD_FAMILLE_NIV1", True), ("LIB_FAMILLE_NIV1", True),
    ("DATE_COMPTABLE", True), ("COUNTRY_CODE", True),
    ("date_creation", True), ("date_modification", True)
]
bbl_familles_niv2_columns = [
    ("CD_FAMILLE_NIV2", True), ("LIB_FAMILLE_NIV2", True), ("CD_FAMILLE_NIV1", True),
    ("DATE_COMPTABLE", True), ("COUNTRY_CODE", True),
    ("date_creation", True), ("date_modification", True)
]
bbl_grdfamilles_columns = [
    ("CD_GRDFAMILLEPRD", True), ("LIB_GRDFAMILLPRD", True), ("CD_FAMILLE_NIV2", True),
    ("DATE_COMPTABLE", True), ("COUNTRY_CODE", True),
    ("date_creation", True), ("date_modification", True)
]
bbl_segments_columns = [
    ("CD_SEGMENTPRD", True), ("LIB_SEGMENTPRD", True), ("CD_ARTPOUBPRD", True),
    ("CD_SSFAMILLEPRD", True), ("CD_MOTIVACHATPRD", True), ("IND_SEGMENVENTILE", True),
    ("CD_FAMILLEGR", True), ("DATE_COMPTABLE", True), ("COUNTRY_CODE", True),
    ("date_creation", True), ("date_modification", True)
]
bbl_sousfamilles_columns = [
    ("CD_SSFAMILLEPRD", True), ("LIB_SSFAMILLEPRD", True), ("CD_FAMILLEPRD", True),
    ("DATE_COMPTABLE", True), ("COUNTRY_CODE", True),
    ("date_creation", True), ("date_modification", True)
]
bbl_stations_columns = [
    ("CD_STATIONSAP", True), ("CD_STATION", True), ("NM_STATION", True),
    ("ADR_LG1STATION", True), ("ADR_LG2STATION", True), ("ADR_CDPSTATION", True),
    ("ADR_VILLESTATION", True), ("NO_TELSTATION", True), ("CD_DC", True),
    ("NM_DC", True), ("rCD_CVR", True), ("rNM_CVR", True), ("CD_DV", True),
    ("NM_DV", True), ("DT_OUVERTURESS", True), ("DT_FERMETURESS", True),
    ("DT_PREMIMPORTVTE", True), ("DT_DERNIMPORTVTE", True), ("rCD_TYPSTATIONSAP", True),
    ("LIB_TYPESTATION", True), ("CD_RESEAU", True), ("DT_DEAL", True), ("CD_EXPLOITANTSS", True),
    ("DATE_COMPTABLE", True), ("COUNTRY_CODE", True),
    ("date_creation", True), ("date_modification", True)
]
bbl_typestation_columns = [
    ("CD_TYPESS", True), ("LIB_TYPESTATION", True), ("IND_GESTIONBBL", True),
    ("CD_RESEAU", True), ("DATE_COMPTABLE", True), ("COUNTRY_CODE", True),
    ("date_creation", True), ("date_modification", True)
]
bbl_codepaiement_columns = [
    ("CD_PAIEMENT", True), ("LIB_PAIEMENT", True), ("LIB_PAIEMENTCOUR", True),
    ("CD_TYPEPAIMENT", True), ("DATE_COMPTABLE", True), ("COUNTRY_CODE", True),
    ("date_creation", True), ("date_modification", True)
]
bbl_ligneticket_columns = [
    ("CLE", True), ("CD_STATIONSAP", True), ("CD_STATION", True), ("CD_TICKET", True),
    ("DT_TICKETVTE", True), ("CD_GENCODEPRD", True), ("LIB_ARTICLEPRD", True),
    ("CD_FAMILLEELF", True), ("NB_ARTLGNTICKET", True), ("MT_LGNTICKET_HT", True),
    ("MT_LGNTICKET_TTC", True), ("MT_LGNREMISE_HT", True), ("CD_ARTICLEINT", True),
    ("CD_IDCAISSE", True), ("IND_LV_ANNULEE", True), ("CD_PAIEMENT", True),
    ("CD_NO_POMPE", True), ("CD_NO_PISTOLET", True),
    ("CD_ARTICLE_ISIS", True),  
    ("CD_FAMILLE_ISIS", True), ("CD_EOD", True), ("CD_CARTEFID", True),
    ("MT_MAXXING_HT", True), ("MT_MAXXING_TTC", True),
    ("DT_DECROCHE", True), ("DT_RACCROCHE", True), ("IND_MANDAT", True),
    ("DT_AJOUT", True), ("DATE_COMPTABLE", True), ("COUNTRY_CODE", True),
    ("date_creation", True), ("date_modification", True)
]
bbl_paiements_columns = [
    ("CLE", True), ("CD_STATIONSAP", True), ("CD_STATION", True), ("CD_TICKET", True),
    ("DT_TICKETVTE", True), ("CD_PAIEMENT", True), ("MT_PAIEMENT_TTC", True),
    ("CD_IDCAISSE", True), ("CD_CARDID", True), ("CD_NUM_AUTORISATION", True),
    ("CD_NUM_TRANSACTION", True), ("CD_NUM_TERMINAL", True), ("DT_TRANSACTION_MON", True),
    ("CD_NUM_LOT", True), ("DT_AJOUT", True), ("DATE_COMPTABLE", True),
    ("COUNTRY_CODE", True), ("date_creation", True), ("date_modification", True)
]
bbl_tickets_columns = [
    ("CLE", True), ("CD_STATIONSAP", True), ("CD_STATION", True), ("CD_TICKET", True),
    ("DT_TICKETVTE", True), ("CD_TYPETICKET", True), ("MT_TICKET_TTC", True),
    ("CD_CAISSIER", True), ("CD_LIEUVENTE", True), ("NB_LIGNES", True),
    ("VOL_CARBURANT_L", True), ("MT_CARBURANT_TTC", True), ("MT_HORSCARB_TTC", True),
    ("CD_IDCAISSE", True), ("CD_NATURETICKET", True), ("CD_PAIEMENT", True),
    ("CD_NO_POMPE", True), ("CD_NO_PISTOLET", True), ("CD_EOD", True), ("CD_CARTEFID", True),
    ("MT_REMISE_HORSCARB_TTC", True), ("MT_MANDAT_TTC", True), ("DT_AJOUT", True),
    ("DATE_COMPTABLE", True), ("COUNTRY_CODE", True), ("date_creation", True),
    ("date_modification", True)
]
bbl_ventes_columns = [
    ("CLE", True), ("CD_STATIONSAP", True), ("CD_STATION", True), ("DT_VTEARTSS", True),
    ("CD_GENCODEPRD", True), ("LIB_ARTICLEPRD", True), ("NB_ARTVTEJOUR", True),
    ("MT_CAARTVTE_HT", True), ("MT_CAARTVTE_TTC", True), ("TX_MARGETHEORIQUE", True),
    ("CD_FAMILLEELF", True), ("CD_SEGMENTPRD", True),
    ("INDICE", True), ("CD_ARTICLEINT", True), ("CD_IDCAISSE", True), ("DT_AJOUT", True),
    ("DATE_COMPTABLE", True), ("COUNTRY_CODE", True),
    ("date_creation", True), ("date_modification", True)
]
bbl_articles_schema = create_struct_type(bbl_articles_columns)
bbl_familles_schema = create_struct_type(bbl_familles_columns)
bbl_familles_niv1_schema = create_struct_type(bbl_familles_niv1_columns)
bbl_familles_niv2_schema = create_struct_type(bbl_familles_niv2_columns)
bbl_grdfamilles_schema = create_struct_type(bbl_grdfamilles_columns)
bbl_segments_schema = create_struct_type(bbl_segments_columns)
bbl_sousfamilles_schema = create_struct_type(bbl_sousfamilles_columns)
bbl_stations_schema = create_struct_type(bbl_stations_columns)
bbl_typestation_schema = create_struct_type(bbl_typestation_columns)
bbl_codepaiement_schema = create_struct_type(bbl_codepaiement_columns)
bbl_ligneticket_schema = create_struct_type(bbl_ligneticket_columns)
bbl_paiements_schema = create_struct_type(bbl_paiements_columns)
bbl_tickets_schema = create_struct_type(bbl_tickets_columns)
bbl_ventes_schema = create_struct_type(bbl_ventes_columns)


# COMMAND ----------

# DBTITLE 1,Define Base and Full Paths for S3 Directory
# Define the base path
base_path='s3://odp-aws-dls3-eu-central-1-a-apps/rdh/private/BBL/'
# Define the full path to the base directory
full_path = f'{base_path}/IN/'

dbutils.fs.ls(f'{base_path}/IN/')


# COMMAND ----------

# DBTITLE 1,Extract Table, Country, and Date from File Path
import os
import re

def split_folder_name(folder_name):
    """
    Extract table name, country code, and date_comptable from folder name
    Example: BBL-FR_PRD_ARTICLES.20251016060239
    """
    first_split = folder_name.split('-')

    if len(first_split) < 2:
        raise ValueError(f"Folder name does not match expected pattern: {folder_name}")
    
    remaining = first_split[1]  # e.g., FR_PRD_ARTICLES.20251016060239
    country_code = remaining.split('_')[0]
    
    remaining_split = remaining.split('.')
    if len(remaining_split) < 2:
        raise ValueError(f"Cannot extract table and timestamp from: {remaining}")
    
    parts = remaining_split[0].split('_')
    table_name = 'bbl_' + parts[2].lower()  # base table
    if len(parts) > 3:
        table_name += '_' + '_'.join(parts[3:]).lower()
    
    date_comptable = remaining_split[1][:8]
    return table_name, country_code, date_comptable

def get_meta_data(full_file_path):
    folder_path = os.path.dirname(full_file_path.rstrip('/'))
    folder_name = os.path.basename(folder_path)
    table, country, date_comptable = split_folder_name(folder_name)
    print(f"Extracted metadata - table: {table}, country: {country}, date_comptable: {date_comptable}")
    return table, country, date_comptable

# COMMAND ----------

# MAGIC %md
# MAGIC ##Execution of the process

# COMMAND ----------

# MAGIC %md
# MAGIC

# COMMAND ----------

# DBTITLE 1,List and Print File Paths from Country Subdirectories
# List all subfolders inside full_path
subfolders = dbutils.fs.ls(full_path)

# Filter to include only directories and skip "BBL-old"
subfolders = [folder for folder in subfolders 
              if folder.isDir() and not folder.name.rstrip('/').endswith("BBL-old")]

# Debug: Print all folder names
print("All subfolders (excluding 'BBL-old'):")
for folder in subfolders:
    print(folder.path)

# Now, process the files inside all the subfolders
files_to_process = []

# Loop through all subfolders and collect files to process
for folder in subfolders:
    folder_path = folder.path

    # List all files in the current subfolder
    files_in_folder = dbutils.fs.ls(folder_path)

    for file in files_in_folder:
        if file.isFile():
            files_to_process.append(file.path)

# Optionally display or print the list of files to process
# display(files_to_process)


# COMMAND ----------

# DBTITLE 1,Load the file data from s3 to bronze tables
import os
import re
from datetime import datetime
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

# SCHEMAS
schema_table = {
    'bbl_articles': bbl_articles_schema,
    'bbl_familles': bbl_familles_schema,
    'bbl_familles_niv1': bbl_familles_niv1_schema,
    'bbl_familles_niv2': bbl_familles_niv2_schema,
    'bbl_grdfamilles': bbl_grdfamilles_schema,
    'bbl_segments': bbl_segments_schema,
    'bbl_sousfamilles': bbl_sousfamilles_schema,
    'bbl_stations': bbl_stations_schema,
    'bbl_typestation': bbl_typestation_schema,
    'bbl_codepaiement': bbl_codepaiement_schema,
    'bbl_ligneticket': bbl_ligneticket_schema,
    'bbl_paiements': bbl_paiements_schema,
    'bbl_ventes': bbl_ventes_schema,
    'bbl_tickets': bbl_tickets_schema
}

# FOLDER VALIDATION
def is_valid_folder(folder_name: str) -> bool:
    """
    Accept folders starting with 'BBL'
    """
    return folder_name.startswith("BBL")

# ARCHIVE FUNCTION
def move_folder_to_archive(base_path, folder_path):
    """
    Move CSV file to archive:
    OLD/YYYY/MM/DD/<folder_name>.csv
    """
    try:
        files = [f.path for f in dbutils.fs.ls(folder_path) if f.isFile()]
        if not files:
            return

        folder_name = os.path.basename(folder_path.rstrip('/'))

        print("folder_name : ", folder_name)
        # Extract timestamp from folder name
        match = re.search(r'\.(\d{14})', folder_name)
        timestamp = match.group(1) if match else datetime.now().strftime("%Y%m%d%H%M%S")
        
        print("timestamp : ", timestamp)

        year = timestamp[:4]
        month = timestamp[4:6]
        day = timestamp[6:8]

        archive_folder = f"{base_path}/OLD/{year}/{month}/{day}"

        print("archive_folder : ", archive_folder)
        dbutils.fs.mkdirs(archive_folder)

        # Assuming one CSV per folder
        for file_path in files:
            new_file_name = f"{folder_name}.csv"
            dbutils.fs.mv(file_path, f"{archive_folder}/{new_file_name}")
            print(f"ARCHIVED: {file_path} -> {archive_folder}/{new_file_name}")

        print("folder_path : ",folder_path)
        # # Remove source folder after moving files
        # dbutils.fs.rm(folder_path, recurse=True)
        # print(f"REMOVED SOURCE FOLDER: {folder_path}")

    except Exception as e:
        print(f"Archive failed for {folder_path}: {e}")
        raise


# COLUMN TRANSFORMATIONS
def apply_column_transformations(df):
    return (
        df.withColumn("CD_CARTEFID", F.rtrim(F.col("CD_CARTEFID")))
          .withColumn("MT_MAXXING_HT", F.col("MT_MAXXING_HT").cast(StringType()).substr(0, 15))
          .withColumn("MT_MAXXING_TTC", F.col("MT_MAXXING_TTC").cast(StringType()).substr(0, 15))
          .withColumn("DT_DECROCHE", F.rtrim(F.col("DT_DECROCHE").cast(StringType())))
          .withColumn("DT_RACCROCHE", F.rtrim(F.col("DT_RACCROCHE").cast(StringType())))
    )

# MAIN PROCESS
def process_and_archive_files(base_path):
    input_path = f"{base_path}/IN"

    for folder in dbutils.fs.ls(input_path):
        if not folder.isDir():
            continue

        folder_name = os.path.basename(folder.path.rstrip('/'))
        if folder_name.lower() in ("old", "bbl_old"):
            continue
        if not is_valid_folder(folder_name):
            continue

        print(f"\nPROCESSING FOLDER: {folder_name}")

        files = [f.path for f in dbutils.fs.ls(folder.path) if f.isFile()]
        if not files:
            continue

        folder_processed_successfully = True

        for file in files:
            try:
                table, country, date_comptable = get_meta_data(file)
                if table not in schema_table:
                    folder_processed_successfully = False
                    continue

                # Read raw CSV
                df_raw = spark.read.option("header", "true").option("delimiter", "|").csv(file)

                # Cleanup bbl_ventes
                if table == "bbl_ventes":
                    if "15" in df_raw.columns:
                        df_raw = df_raw.drop("15")
                    extra_cols = [c for c in df_raw.columns if c.startswith("_c")]
                    if extra_cols:
                        df_raw = df_raw.drop(*extra_cols)
                    if "T.CD_STATION" in df_raw.columns:
                        df_raw = df_raw.withColumnRenamed("T.CD_STATION", "CD_STATION")

                # Apply schema safely
                schema = schema_table[table]
                for field in schema.fields:
                    if field.name in df_raw.columns:
                        df_raw = df_raw.withColumn(field.name, F.col(field.name).cast(field.dataType))
                    else:
                        df_raw = df_raw.withColumn(field.name, F.lit(None).cast(field.dataType))

                df = df_raw.select([f.name for f in schema.fields])

                # Add metadata
                df = (
                    df.withColumn("COUNTRY_CODE", F.lit(country))
                      .withColumn("DATE_COMPTABLE", F.lit(date_comptable))
                      .withColumn("date_creation", F.current_timestamp())
                      .withColumn("date_modification", F.current_timestamp())
                )

                # Column transformations
                if table == "bbl_ligneticket":
                    df = apply_column_transformations(df)

                # bbl_articles reject logic
                if table == "bbl_articles":
                    length_conditions = [(F.col(c).isNotNull()) & (F.length(F.col(c).cast("string")) > 60) for c in df.columns]
                    combined_condition = length_conditions[0]
                    for cond in length_conditions[1:]:
                        combined_condition |= cond
                    reject_df = df.filter(combined_condition)
                    valid_df = df.filter(~combined_condition)

                    if reject_df.head(1):
                        reject_df.write.format("delta").mode("append").option("mergeSchema", "true") \
                            .saveAsTable("new_mobilities_and_marketing.ba_retaildatahub__a__bronze.bbl_articles_reject")

                    if valid_df.head(1):
                        valid_df.write.format("delta").mode("append").option("mergeSchema", "true") \
                            .saveAsTable("new_mobilities_and_marketing.ba_retaildatahub__a__bronze.bbl_articles")

                    print(f"{file}: {valid_df.count()} valid rows, {reject_df.count()} rejected rows")
                else:
                    # Write other tables
                    df.write.format("delta").mode("append").option("mergeSchema", "true") \
                        .saveAsTable(f"new_mobilities_and_marketing.ba_retaildatahub__a__bronze.{table}")
                    print(f"SUCCESS: {file}")

            except Exception as e:
                print(f"FAILED: {file} -> {e}")
                folder_processed_successfully = False

        # Archive folder if all files processed successfully
        if folder_processed_successfully:
            move_folder_to_archive(base_path.rstrip('/'), folder.path)
        else:
            print(f"Folder {folder_name} NOT archived due to processing errors")

# RUN
BASE_PATH = "s3://odp-aws-dls3-eu-central-1-a-apps/rdh/private/BBL"
process_and_archive_files(BASE_PATH)

