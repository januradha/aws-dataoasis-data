# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "openpyxl",
# ]
# ///
# MAGIC %pip install openpyxl

# COMMAND ----------

# MAGIC %restart_python

# COMMAND ----------

# DBTITLE 1,read the latest xlsm from managed volume temporarily
import pandas as pd

## the raw file given by the business is uploaded as managed volume file here 
file_path = "/Volumes/new_mobilities_and_marketing/ba_retaildatahub__d__silver/rdh_oasis_adhoc_referntials/Segmentation core OASIS- Aug 2026.xlsm"

df = pd.read_excel(
    file_path,
    sheet_name="Item Hierarchy NMM",
    engine="openpyxl"
)

df['Date'] = pd.to_datetime(df['Date'], errors='coerce')
display(df.head(2))




# COMMAND ----------

df1 = spark.createDataFrame(df)
df1.show(2,truncate=False)



# COMMAND ----------

df1.coalesce(1).write.mode("append").option("header", "true").csv("s3://odp-aws-dls3-eu-central-1-p-apps/rdh/private/OASIS/adhoc/IN/")

# COMMAND ----------

output_path = "s3://odp-aws-dls3-eu-central-1-p-apps/rdh/private/OASIS/adhoc/IN/"

for f in dbutils.fs.ls(output_path):
    if (
        f.name.startswith("_committed_")
        or f.name.startswith("_started_")
        or f.name == "_SUCCESS"
    ):
        dbutils.fs.rm(f.path)

part_file = [
    f.path for f in dbutils.fs.ls(output_path)
    if f.name.startswith("part-") and f.name.endswith(".csv")
][0]

dbutils.fs.mv(
    part_file,
    output_path + "product_segmentation.csv"
)
