# Databricks notebook source
# MAGIC %md
# MAGIC Dont Delete this section
# MAGIC NOTE For Proper Configaration setup: 
# MAGIC - "sda_table_name" : "sda_stations"
# MAGIC - "codo_table_name" : "codo_stations"
# MAGIC - "coco_table_name" : { "arianeSample": "coco_stations",
# MAGIC                         "conceptFood": "coco_conceptfood",
# MAGIC                         "conceptShop": "coco_conceptshop",
# MAGIC                         "corner": "coco_corner",
# MAGIC                         "etablissement_conceptFood": "coco_stations_conceptfood",
# MAGIC                         "etablissement_conceptShop": "coco_stations_conceptshop",
# MAGIC                         "etablissement_corner": "coco_stations_corner",
# MAGIC                         "etablissement_service": "coco_stations_service",
# MAGIC                         "service": "coco_service"
# MAGIC                     }
# MAGIC - "codo_output_base_path" :  "OASIS/CODO/Base_commerce_codo_v2.csv"
# MAGIC - "sda_output_base_path" :  "OASIS/referential/inputs/SuiviSIS.csv"
# MAGIC - "coco_output_base_path" :  "OASIS/COCO/arianeSample/"
# MAGIC
# MAGIC     

# COMMAND ----------

# DBTITLE 1,IMPORT
from pyspark.sql.functions import col, lit, length, ltrim, rtrim, trim, regexp_replace,lower, substring, upper
import json

# COMMAND ----------

# DBTITLE 1,Utils and IMPORT
# MAGIC %run ../../../shared/common_utils

# COMMAND ----------

# DBTITLE 1,Create Widgets for parameters
"""
=================================
COMMON
==================================
"""

dbutils.widgets.text(
    "sharepoint_source",
    "COCO",
    "Stations source"
)

dbutils.widgets.text(
    "catalog_name",
    "new_mobilities_and_marketing"
)
dbutils.widgets.text(
    "bronze_schema_name",
    "ba_retaildatahub__d__bronze"
)

dbutils.widgets.text(
    "apps_base_path",
    "s3://odp-aws-dls3-eu-central-1-a-apps/rdh/private/",
    "APP Bucket S3 BASE PATH",
)

"""
=================================
SDA
==================================
"""

dbutils.widgets.text(
    "sda_table_name",
    "sda_stations"
)

# dbutils.widgets.text(
#     "codo_output_base_path",
#     "OASIS/referential/inputs/SuiviSIS.csv",
#     "S3 Folder Path",
# )
dbutils.widgets.text(
    "output_base_path",
    "OASIS/referential/inputs/SuiviSIS.csv",
    "S3 Folder Path",
)

"""
=================================
CODO
==================================
"""
dbutils.widgets.text(
    "codo_table_name",
    "codo_stations"
)

dbutils.widgets.text(
    "sheet_name",
    "Base_commerce_codo_v2",
    "Sheet name if required",
)

dbutils.widgets.text(
    "skipRows",
    "11",
    "skipRows if required",
)

# dbutils.widgets.text(
#     "codo_output_base_path",
#     "OASIS/CODO/Base_commerce_codo_v2.csv",
#     "S3 Folder Path",
# )

"""
=================================
COCO
==================================
"""

# dbutils.widgets.text(
#     "coco_output_base_path",
#     "OASIS/COCO/arianeSample/",
#     "S3 Folder Path",
# )

# ALL COCO Tables
coco_file_and_table_name_mapping_values = { "arianeSample": "coco_stations",
                                              "conceptFood": "coco_conceptfood",
                                              "conceptShop": "coco_conceptshop",
                                              "corner": "coco_corner",
                                              "etablissement_conceptFood": "coco_stations_conceptfood",
                                              "etablissement_conceptShop": "coco_stations_conceptshop",
                                              "etablissement_corner": "coco_stations_corner",
                                              "etablissement_service": "coco_stations_service",
                                              "service": "coco_service"
                                          }

coco_file_and_table_name_mapping_json = json.dumps(coco_file_and_table_name_mapping_values)
dbutils.widgets.text(
    "coco_file_and_table_name_mapping",
    coco_file_and_table_name_mapping_json,
    "All Coco File and table Mapping Json")


# COMMAND ----------

sharepoint_source = dbutils.widgets.get("sharepoint_source")
print("Sharepoint Source is :", sharepoint_source)

# COMMAND ----------

# DBTITLE 1,Get values from widgets

##### TABLE Details #########
CATALOG = dbutils.widgets.get("catalog_name")
BRONZE_SCHEMA = dbutils.widgets.get("bronze_schema_name")

#Fully qualified name 
print(f"Table Information loaded")
print(f"  Catalog       : {CATALOG}")
print(f"  Bronze schema : {BRONZE_SCHEMA}")

if sharepoint_source == "SDA":
    TABLE_NAME = dbutils.widgets.get("sda_table_name")
elif sharepoint_source == "CODO":
    TABLE_NAME = dbutils.widgets.get("codo_table_name")
else:
    TABLE_NAME = ""

if TABLE_NAME:
    TABLE_NAME_FULL_BRONZE = f"{CATALOG}.{BRONZE_SCHEMA}.{TABLE_NAME}"
    print(f"  Bronze table : {TABLE_NAME_FULL_BRONZE}")
else:
    FULL_BRONZE_SCHEMA_NAME = f"{CATALOG}.{BRONZE_SCHEMA}"
    print("FULL_BRONZE_SCHEMA_NAME : ",FULL_BRONZE_SCHEMA_NAME)


# File Configuration
apps_base_path =  dbutils.widgets.get("apps_base_path")
output_base_path =  dbutils.widgets.get("output_base_path")

def set_output_file_path():
    folder_path = (
        f"{apps_base_path.rstrip('/')}/"
        f"{output_base_path.rsplit('/', 1)[0]}"
    )

    files = [
        f for f in dbutils.fs.ls(folder_path)
        if not f.isDir()
    ]

    output_file_path = max(files, key=lambda f: f.modificationTime).path
    return output_file_path

if sharepoint_source == "COCO":
    output_file_path = f"{apps_base_path}{output_base_path}"
    print(f" S3 File Path: {output_file_path}")
    print("\n")
    coco_file_and_table_name_mapping = dbutils.widgets.get("coco_file_and_table_name_mapping")
    coco_table_config_string = json.loads(coco_file_and_table_name_mapping)

    import pandas as pd

    df = pd.DataFrame(
        list(coco_table_config_string.items()),
        columns=["File name", "Table Name"]
    )

    display(df)
elif sharepoint_source == "SDA":
    output_file_path = set_output_file_path()
elif sharepoint_source == "CODO":
    sheet_name = dbutils.widgets.get("sheet_name")
    skipRows = dbutils.widgets.get("skipRows")
    output_file_path = set_output_file_path()
else:
    print("Please pass proper sharepoint source")
    pass

print(f" S3 File Path: {output_file_path}")
print("\n") 

# COMMAND ----------

# DBTITLE 1,Read S3 Files
station_data = []
for file in dbutils.fs.ls(f'{output_file_path}'):
    station_data.append(file.path)
print(station_data)

# COMMAND ----------

# DBTITLE 1,Load from s3 to bronze table
if sharepoint_source == "COCO":

    files = dbutils.fs.ls(output_file_path)

    print(f"All Coco file list : {files}")

    print("\n")

    for file in files:
        file_path = file.path
        print("file path is : ", file_path)
        if file_path.endswith(".csv"):
            file_name = file.name
            print("file name is : ", file_name)
            try:
                each_table_name = coco_table_config_string[file_name.replace(".csv", "")]
                table_name = f"{FULL_BRONZE_SCHEMA_NAME}.{each_table_name}"
                print(f"Table name is : {table_name}")
                
                df = spark.read \
                    .option("header", "true") \
                    .option("delimiter", ";") \
                    .option("multiLine", "true") \
                    .option("inferSchema", "true") \
                    .csv(file_path)
                
                display(df)
                print("\nIncoming File Schema:")
                df.printSchema()
                
                df = df.toDF(*[clean_column(c) for c in df.columns])
                df.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable(table_name)
                print(f"SUCCESS: File name is {file.name} for TABLE Name : {table_name}")
            except Exception as e:
                print(f"FAILED: {file.name} -> {str(e)}")
elif sharepoint_source == "CODO":
    for file in station_data:

        # Read CSV file
        df = (
            spark.read.option("header", "true")   
            .option("delimiter", ",")        
            .option("quote", "\"")
            .option("inferSchema", "true") \
            .option("skipRows", skipRows) \
            .option("escape", '"')
            .option("sheetName", sheet_name) \
            .option("multiLine", "true")   # Handles embedded line breaks              
            .csv(file)
        )

        # Clean column names using backtick escaping to handle dots/newlines in names
        df = df.select([col(f"`{c}`").alias(clean_column(c)) for c in df.columns])

        # Remove rows where all columns are null
        df = df.dropna(how="all")

        display(df)

        print("\nIncoming File Schema:")
        df.printSchema()
        # Save valid rows (overwrite to prevent duplicates on re-run)
        df.write.format("delta") \
            .mode("overwrite") \
            .option("mergeSchema", "true") \
            .saveAsTable(TABLE_NAME_FULL_BRONZE)

elif sharepoint_source == "SDA":
    for file in station_data:

        # Read CSV file
        df = (
            spark.read.option("header", "true")   
            .option("delimiter", ",")        
            .option("quote", "\"")
            .option("inferSchema", "true") \
            .option("escape", '"')
            .option("multiLine", "true")   # Handles embedded line breaks              
            .csv(file)
        )

        # Clean column names using backtick escaping to handle dots/newlines in names
        df = df.select([col(f"`{c}`").alias(clean_column(c)) for c in df.columns])

        # Remove rows where all columns are null
        df = df.dropna(how="all")

        display(df)

        print("\nIncoming File Schema:")
        df.printSchema()
        # Save valid rows (overwrite to prevent duplicates on re-run)
        df.write.format("delta") \
            .mode("overwrite") \
            .option("mergeSchema", "true") \
            .saveAsTable(TABLE_NAME_FULL_BRONZE)
else:
    pass            
