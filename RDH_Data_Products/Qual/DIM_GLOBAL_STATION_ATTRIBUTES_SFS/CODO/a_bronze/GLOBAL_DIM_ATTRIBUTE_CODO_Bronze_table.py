# Databricks notebook source
import os
from pyspark.sql.functions import col, lit, length, ltrim, rtrim, trim, regexp_replace,lower
import re
import unicodedata

# COMMAND ----------

file_path = "s3://awss-dataoasis-data-bucket/global_dim_dataproduct/Base_commerce_codo_v2.csv"

# target_table = "new_mobilities_and_marketing.ba_retaildatahub__a__bronze.GLOBAL_DIM_STATION_ATTRIBUTE_CODO_v2"

sheet_name = "Base_commerce_codo_v2"

print(f"Reading file {file_path} and sheet name {sheet_name} ")

# COMMAND ----------

codo_data = []
for file in dbutils.fs.ls(f'{file_path}'):
    codo_data.append(file.path)
print(codo_data)

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS new_mobilities_and_marketing.ba_retaildatahub__a__bronze.GLOBAL_DIM_STATION_ATTRIBUTE_CODO;

# COMMAND ----------

def normalize_col(col_name):
    return re.sub(r'[éèêë]', 'e', col_name.lower())

def clean_column(col_name):
    # remove accents
    col_name = unicodedata.normalize("NFKD", col_name).encode("ascii", "ignore").decode()
    col_name = normalize_col(col_name)
    # replace invalid characters with underscore
    col_name = re.sub(r"[ ,;{}()\n\t=]+", "_", col_name)
    # remove any remaining non-alphanumeric/underscore
    col_name = re.sub(r"[^\w]", "", col_name)
    # remove leading/trailing underscores
    return col_name.strip("_")

for file in codo_data:
    df = spark.read \
        .option("header", "true") \
        .option("skipRows", 11) \
        .option("inferSchema", "true") \
        .option("multiLine", "true") \
        .option("sheetName", sheet_name) \
        .csv(file_path)  \
    #    .select(*required_columns)
    
    # Clean column names using backtick escaping to handle dots/newlines in names
    df = df.select([col(f"`{c}`").alias(clean_column(c)) for c in df.columns])

    # Remove rows where all columns are null
    df = df.dropna(how="all")
    
    display(df)

    print("\nIncoming File Schema:")
    df.printSchema()

    #display(proper_data_df)
    df.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable(f"new_mobilities_and_marketing.ba_retaildatahub__a__bronze.GLOBAL_DIM_STATION_ATTRIBUTE_CODO")

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.GLOBAL_DIM_STATION_ATTRIBUTE_CODO

# COMMAND ----------

# MAGIC %sql
# MAGIC select *  from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.GLOBAL_DIM_STATION_ATTRIBUTE_CODO limit 100;