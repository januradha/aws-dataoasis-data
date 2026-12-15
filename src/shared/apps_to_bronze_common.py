# Databricks notebook source
# DBTITLE 1,Run Common Utility Notebok
# MAGIC %run /Shared/src/shared/common_utils

# COMMAND ----------

# DBTITLE 1,Import Statements
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_date
from pyspark.sql.types import StringType
import json
import traceback
from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Set widgets for parameters
dbutils.widgets.text("config_file_path", "rdh/private/config/bbl_apps_to_bronze_config.json", "Config File Path for Apps to Bronze Ingestion")
dbutils.widgets.text("catalog", "new_mobilities_and_marketing", "catalog name")
dbutils.widgets.text("bronze_schema", "ba_retaildatahub__d__bronze", "bronze schema name")
dbutils.widgets.text("apps_bucket", "s3://odp-aws-dls3-eu-central-1-a-apps", "apps bucket path")
dbutils.widgets.text("countries", "AO,BF,CD,CG,CI,CM,DO,EG,FJ,GA,GN,GP,GQ,JM,KE,KH,LB,MA,MG,MQ,MU,MW,MZ,NA,NC,NG,PE,PR,RE,SN,SZ,TG,TH,TN,TZ,UG,ZA,ZM")
dbutils.widgets.text("housekeeping_table", "missing_files_apps_to_bronze")

# COMMAND ----------

# DBTITLE 1,Get values from widgets
config_file_path = dbutils.widgets.get("config_file_path")
catalog = dbutils.widgets.get("catalog")
bronze_schema = dbutils.widgets.get("bronze_schema")
apps_bucket = dbutils.widgets.get("apps_bucket")
countries = dbutils.widgets.get("countries").split(",")
housekeeping_table = "{}.{}.{}".format(catalog,bronze_schema,dbutils.widgets.get("housekeeping_table"))


config_file_path = f"{apps_bucket}/{config_file_path}"

print(apps_bucket)
print(config_file_path)
print(catalog)
print(bronze_schema)
print(countries)
print(housekeeping_table)

# COMMAND ----------

# DBTITLE 1,Read configuration file for apps to bronze movement
#read config json
print(config_file_path)
df_config = spark.read.option("multiLine", "true").json(config_file_path)
df_config.display()

# COMMAND ----------

# DBTITLE 1,Process the files from Apps to Bronze
# Normal mode: overwrite (OASIS keeps other countries' rows by unioning them back).
# Use "append" only temporarily to load a backlog of files without overwriting the bronze table.
WRITE_MODE = "overwrite"

#House-keeping variables
successful_files = 0
files_not_found = []
files_not_found_counter = 0


#Iterate for every country
for input_country in countries:

    #Iterate for all tables in config
    for config_row in df_config.toLocalIterator():

        #Fetch parameters from config file
        table_name = config_row["table_name"]
        csv_path = config_row["csv_path"].replace("{COUNTRY}",input_country) 
        csv_path = f"{apps_bucket}/{csv_path}"
        mapping_path = config_row["mapping_path"]
        mapping_path = f"{apps_bucket}/{mapping_path}"

        print("========================")
        print("csv path: " + csv_path)
        print("Mapping Path: " + mapping_path)
        country = config_row["country"].replace("{COUNTRY}",input_country)

        table_name = "{}.{}.{}".format(catalog,bronze_schema,table_name)
        sep = config_row['seperator'] if 'seperator' in config_row and config_row['seperator'] is not None else "|"
        
        try:
            print(f"Processing table: {table_name}")

            # Load column mapping from JSON file
            mapping_df = spark.read.option("multiLine", "true").json(mapping_path)
            column_mapping = {row["csv_column"]: row["table_column"] for row in mapping_df.collect()}

            ##Fetching the column list needed to select from dataframe
            selected_column = list(column_mapping.values())

            #find files in folder to process
            files_to_process = []

            try:
                dbutils.fs.ls(csv_path)
                # path exists
                for file in dbutils.fs.ls(csv_path):
                    if not file.isDir():
                        files_to_process.append(file.path)
            except Exception:
                print(f"Path does not exist: {csv_path}")
                files_not_found_counter += 1
                files_not_found.append(csv_path)

                # Log missing path details to housekeeping table
                missing_file_entry(csv_path, country, housekeeping_table)
                print(f"Logged missing path to housekeeping table: {housekeeping_table}")

                continue

            if len(files_to_process) == 0:
                print("No files to process")
                missing_file_entry(csv_path, country, housekeeping_table)
                continue

            for file in files_to_process:
                try:

                    #Read input file 
                    csv_df = spark.read.csv(file, header=True, sep=sep)
                    
                    #get date_comptable
                    date_comptable = get_date_comptable(file.rstrip('/').split('/')[-1])

                    # Dynamically rename columns based on the mapping
                    renamed_df = csv_df.select([col(f"`{c}`").alias(column_mapping[c]) if c in column_mapping else col(f"`{c}`") for c in csv_df.columns])

                    # Convert all column data types to StringType
                    string_df = renamed_df.select([col(f"`{c}`").cast(StringType()).alias(c) for c in renamed_df.columns])

                    if 'NTT_APPROPRIATION' in file:
                        string_df = get_unpivot_df(string_df, selected_column, date_comptable)
                        selected_column.extend(['category', 'fuel_stock_differences','accountable_date'])

                    #selecting only required columns
                    string_df = string_df.select(*selected_column)

                    # Add metadata
                    final_df = (
                        string_df.withColumn("COUNTRY_CODE", F.lit(country))
                        .withColumn("DATE_COMPTABLE", F.lit(date_comptable))
                    )

                    # Show FINAL DataFrame
                    # final_df.show()
                    print('count of records in  {} csv file is {}'.format(file, final_df.count()))

                    # Write the DataFrame to the table
                    # In overwrite mode, OASIS keeps other countries' rows by unioning them back.
                    # In append mode this union is skipped, otherwise other countries' rows would be duplicated.
                    if 'OASIS' in file and WRITE_MODE == "overwrite":
                        target_df = spark.table(table_name)
                        target_df = target_df.filter(col("COUNTRY_CODE") != country)
                        final_df = final_df.unionByName(target_df)

                    #write to bronze table (WRITE_MODE: append = temporary backlog load, overwrite = normal)
                    final_df.write.format("delta").mode(WRITE_MODE).saveAsTable(table_name)

                    print(f"Completed processing for table: {table_name}")
                    successful_files+=1

                    # Move file to archive
                    move_file_to_archive(file)

                except Exception as e:
                    print(f"FAILED: {file} -> {e}")
                    folder_processed_successfully = False
                    
        except Exception as e:
                    # Log the error and continue with the next table
                    print(f"Error processing table: {table_name}")
                    print(f"Error details: {e}")
                    print(traceback.format_exc())
                    raise       
                    # continue  # Proceed to the next table

print(f"\n\u2705Number of files successfully loaded to bronze = {successful_files}"  )
print(f"\n❌Number of files not found = {files_not_found_counter}")
print(f"files not found = {files_not_found}")
      
