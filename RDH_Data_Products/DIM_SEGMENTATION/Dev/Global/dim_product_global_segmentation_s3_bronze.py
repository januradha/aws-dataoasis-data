# Databricks notebook source
# MAGIC %md
# MAGIC
# MAGIC ## Overview
# MAGIC
# MAGIC This notebook will show you how to create and query a table or DataFrame that you uploaded to DBFS. [DBFS](https://docs.databricks.com/user-guide/dbfs-databricks-file-system.html) is a Databricks File System that allows you to store data for querying inside of Databricks. This notebook assumes that you have a file already inside of DBFS that you would like to read from.
# MAGIC
# MAGIC This notebook is written in **Python** so the default cell type is Python. However, you can use different languages by using the `%LANGUAGE` syntax. Python, Scala, SQL, and R are all supported.

# COMMAND ----------

# MAGIC %run ../widget_utils.py

# COMMAND ----------

# The applied options are for CSV files. For other file types, these will be ignored.
df = spark.read.format(file_type) \
  .option("inferSchema", infer_schema) \
  .option("header", first_row_is_header) \
  .option("sep", delimiter) \
  .load(global_file_location)

# Replace spaces with underscores in all column names
df = df.toDF(*[c.replace(" ", "_") for c in df.columns])

display(df)

# COMMAND ----------

spark.sql(f"""
DROP TABLE IF EXISTS  {catalog_name}.{rdh_bronze_sechma_table}.dim_product_global_segmentation
""")

# COMMAND ----------

# Create a view or table

table_name = f"{catalog_name}.{rdh_bronze_sechma_table}.dim_product_global_segmentation"

(
    df.write
    .format("delta")
    .mode("overwrite")   # use "append" if needed
    .saveAsTable(table_name)
)

# COMMAND ----------

spark.sql(f"""
select * from {catalog_name}.{rdh_bronze_sechma_table}.dim_product_global_segmentation
""")