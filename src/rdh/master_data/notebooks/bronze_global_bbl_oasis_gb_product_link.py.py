# Databricks notebook source
from pyspark.sql import functions as F

# COMMAND ----------

# DBTITLE 1,Create Widgets for parameters
dbutils.widgets.text("catalog_name","new_mobilities_and_marketing")
dbutils.widgets.text("bronze_schema_name","ba_retaildatahub__d__bronze")
dbutils.widgets.text("table_name","gb_product_segmentation")

# BBL : gb_bbl_product_link
# OASIS : gb_oasis_product_link
# global : gb_product_segmentation

# # file type and name
# bbl_file_location = "/FileStore/tables/BBL_Dim_Product_Segmentation.csv"
# global_file_location = "/FileStore/tables/Global_Dim_Product_Segmentation.csv"
# oasis_file_location = "/FileStore/tables/OASIS_Dim_Product_Segmentation.csv"

dbutils.widgets.text(
    "apps_base_path",
    "s3://odp-aws-dls3-eu-central-1-a-apps/rdh/private/",
    "APP BASE PATH",
)

dbutils.widgets.text(
    "input_base_path",
    # "OASIS/COCO/arianeSample/", 
    #"OASIS/referential/inputs/SuiviSIS.csv", 
    "BBL/GLOBAL_SEGMENATTION/GLOBAL/",
    "INPUT BASE PATH",
)
# dbutils.widgets.text("s3_file_name","Categories_SFS_Mondiale_Goldbuild_English.csv")

# CSV options
dbutils.widgets.text("file_type","csv")
dbutils.widgets.text("infer_schema", "true")
dbutils.widgets.text("header", "true")
dbutils.widgets.text("delimiter", ",")
dbutils.widgets.text("skipRows", "1")

# COMMAND ----------

# DBTITLE 1,Get values from widgets
##### TABLE Details #########
CATALOG = dbutils.widgets.get("catalog_name")
BRONZE_SCHEMA = dbutils.widgets.get("bronze_schema_name")
TABLE_NAME = dbutils.widgets.get("table_name")

#Fully qualified name 
TABLE_NAME_FULL_BRONZE = f"{CATALOG}.{BRONZE_SCHEMA}.{TABLE_NAME}"
print(f"Table name: {TABLE_NAME_FULL_BRONZE}")

file_type = dbutils.widgets.text("file_type", "csv")
infer_schema = dbutils.widgets.get("infer_schema")
header = dbutils.widgets.get("header")
delimiter = dbutils.widgets.get("delimiter")
skipRows = dbutils.widgets.get("skipRows")

# S3 File Path 
apps_base_path = dbutils.widgets.get("apps_base_path")
input_base_path = dbutils.widgets.get("input_base_path")
# s3_file_name = dbutils.widgets.get("s3_file_name")

def set_output_file_path():
    folder_path = (
        f"{apps_base_path.rstrip('/')}/"
        f"{input_base_path.rsplit('/', 1)[0]}"
    )

    files = [
        f for f in dbutils.fs.ls(folder_path)
        if not f.isDir()
    ]

    output_file_path = max(files, key=lambda f: f.modificationTime).path
    return output_file_path
file_path = set_output_file_path()

print("File Path is : ", file_path)

# COMMAND ----------

# The applied options are for CSV files. For other file types, these will be ignored.
df = (
    spark.read.format("csv")
    .option("inferSchema", infer_schema)
    .option("header", header)
    .option("sep", delimiter)
    .option("skipRows", skipRows) 
    .option("encoding", "UTF-8")
    .load(file_path)
)

display(df)

# COMMAND ----------

# DBTITLE 1,Read from s3 bucket
# Replace spaces with underscores in all column names
df = df.toDF(*[c.replace(" ", "_") for c in df.columns])

# Drop columns where all values are null or empty/whitespace
empty_cols = [
    c for c in df.columns
    if df.filter(
        F.col(c).isNotNull() & (F.trim(F.col(c).cast("string")) != "")
    ).limit(1).isEmpty()
]

df = df.drop(*empty_cols)

display(df)

# COMMAND ----------

try:
    # Actual Delta table schema
    spark.table(TABLE_NAME_FULL_BRONZE).printSchema()
    # DataFrame schema
    df.printSchema()
except:
    pass

# COMMAND ----------

# DBTITLE 1,save to bronze table
(
    df.write
    .format("delta")
    .mode("overwrite")   # use "append" if needed
    .saveAsTable(TABLE_NAME_FULL_BRONZE)
)

# COMMAND ----------

# DBTITLE 1,VALIDATION
count = spark.table(TABLE_NAME_FULL_BRONZE).count()

print(f"Count: {count}")

# COMMAND ----------

# DBTITLE 1,VALIDATION
df = spark.table(TABLE_NAME_FULL_BRONZE)

df.show(truncate=False)

# COMMAND ----------

spark.sql(f"select count(*) from {CATALOG}.{BRONZE_SCHEMA}.gb_bbl_product_link")

# COMMAND ----------

spark.sql(f"select count(*) from {CATALOG}.{BRONZE_SCHEMA}.gb_oasis_product_link");

# COMMAND ----------

spark.sql(f"select count(*) from {CATALOG}.{BRONZE_SCHEMA}.gb_product_segmentation");
