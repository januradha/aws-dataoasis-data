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

spark.sql(f"""
DROP TABLE IF EXISTS {catalog_name}.{rdh_silver_sechma_table}.dim_product_bbl_segmentation
""")

# COMMAND ----------

spark.sql(f"""
CREATE TABLE {catalog_name}.{rdh_silver_sechma_table}.dim_product_bbl_segmentation
AS
SELECT 
art.CD_ARTICLEINT,
art.CD_GENCODEPRD,
art.LIB_ARTICLEPRD,
art.CD_SEGMENTPRD,
bbl.BN6,
bbl.GN5
FROM 
{catalog_name}.{rdh_silver_sechma_table}.bbl_articles art
JOIN {catalog_name}.{rdh_bronze_sechma_table}.dim_product_bbl_segmentation bbl ON art.CD_SEGMENTPRD=bbl.BN6
""")

# COMMAND ----------

spark.sql(f"""
select * from {catalog_name}.{rdh_silver_sechma_table}.dim_product_bbl_segmentation
""")

# COMMAND ----------

spark.sql(f"""
SELECT
    CD_ARTICLEINT,BN6,
    COUNT(*) AS duplicate_count
FROM {catalog_name}.{rdh_silver_sechma_table}.dim_product_bbl_segmentation
GROUP BY 1,2
HAVING COUNT(*) > 1
ORDER BY duplicate_count DESC;
-- where CD_ARTICLE_INT
""")
 