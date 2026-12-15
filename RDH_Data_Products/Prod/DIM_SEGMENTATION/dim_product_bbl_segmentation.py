# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC ## Overview
# MAGIC
# MAGIC This notebook will show you how to create and query a table or DataFrame that you uploaded to DBFS. [DBFS](https://docs.databricks.com/user-guide/dbfs-databricks-file-system.html) is a Databricks File System that allows you to store data for querying inside of Databricks. This notebook assumes that you have a file already inside of DBFS that you would like to read from.
# MAGIC
# MAGIC This notebook is written in **Python** so the default cell type is Python. However, you can use different languages by using the `%LANGUAGE` syntax. Python, Scala, SQL, and R are all supported.

# COMMAND ----------

# File location and type
file_location = "/FileStore/tables/BBL_Dim_Product_Segmentation.csv"
file_type = "csv"

# CSV options
infer_schema = "true"
first_row_is_header = "true"
delimiter = ","

# The applied options are for CSV files. For other file types, these will be ignored.
df = spark.read.format(file_type) \
  .option("inferSchema", infer_schema) \
  .option("header", first_row_is_header) \
  .option("sep", delimiter) \
  .load(file_location)

# Replace spaces with underscores in all column names
df = df.toDF(*[c.replace(" ", "_") for c in df.columns])

display(df)

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE new_mobilities_and_marketing.ba_retaildatahub__p__bronze.dim_product_bbl_segmentation

# COMMAND ----------

# Create a view or table

table_name = "new_mobilities_and_marketing.ba_retaildatahub__p__bronze.dim_product_bbl_segmentation"

(
    df.write
    .format("delta")
    .mode("overwrite")  # use "append" if needed
    .saveAsTable(table_name)
)

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC /* Query the created temp table in a SQL cell */
# MAGIC
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__p__bronze.dim_product_bbl_segmentation

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE new_mobilities_and_marketing.ba_retaildatahub__p__silver.dim_product_bbl_segmentation

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE new_mobilities_and_marketing.ba_retaildatahub__p__silver.dim_product_bbl_segmentation
# MAGIC AS
# MAGIC SELECT 
# MAGIC art.CD_ARTICLEINT,
# MAGIC art.CD_GENCODEPRD,
# MAGIC art.LIB_ARTICLEPRD,
# MAGIC art.CD_SEGMENTPRD,
# MAGIC bbl.BN6,
# MAGIC bbl.GN5
# MAGIC FROM 
# MAGIC new_mobilities_and_marketing.ba_retaildatahub__p__silver.bbl_articles art
# MAGIC JOIN new_mobilities_and_marketing.ba_retaildatahub__p__bronze.dim_product_bbl_segmentation bbl ON art.CD_SEGMENTPRD=bbl.BN6

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__p__silver.dim_product_bbl_segmentation
