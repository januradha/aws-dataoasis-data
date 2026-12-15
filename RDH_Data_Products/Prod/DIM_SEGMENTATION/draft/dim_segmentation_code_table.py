# Databricks notebook source
# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__p__bronze.dim_product_global_segmentation 

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__p__bronze.dim_product_bbl_segmentation 

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__p__bronze.dim_product_oasis_segmentation 

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__p__silver.bbl_articles

# COMMAND ----------

# MAGIC %sql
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
# MAGIC DROP TABLE new_mobilities_and_marketing.ba_retaildatahub__p__silver.dim_product_code_segmentation;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE new_mobilities_and_marketing.ba_retaildatahub__p__silver.dim_product_code_segmentation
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
# MAGIC JOIN new_mobilities_and_marketing.ba_retaildatahub__a__silver.dim_product_bbl_segmentation bbl ON art.CD_SEGMENTPRD=bbl.BN6

# COMMAND ----------

# MAGIC %sql select * from new_mobilities_and_marketing.ba_retaildatahub__p__silver.dim_product_code_segmentation
