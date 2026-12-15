# Databricks notebook source
# MAGIC %sql
# MAGIC use hive_metastore.silver;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO gold.stationdata as trg
# MAGIC USING silver.stationdata as src 
# MAGIC ON 
# MAGIC   trg.sapcode = src.sapcode
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     trg.affiliate = src.affiliate,
# MAGIC     trg.zone = src.zone,
# MAGIC     trg.territorymanager = src.territorymanager,
# MAGIC     trg.subzone = src.subzone,
# MAGIC     trg.managementmode = src.managementmode,
# MAGIC     trg.site = src.site,
# MAGIC     trg.latitude = src.latitude,
# MAGIC     trg.longitude = src.longitude
# MAGIC WHEN NOT MATCHED
# MAGIC   THEN INSERT
# MAGIC     (
# MAGIC       sapcode,
# MAGIC       affiliate,
# MAGIC       zone,
# MAGIC       territorymanager,
# MAGIC       subzone,
# MAGIC       managementmode,
# MAGIC       site,
# MAGIC       latitude,
# MAGIC       longitude
# MAGIC     )
# MAGIC   VALUES
# MAGIC     (
# MAGIC       src.sapcode,
# MAGIC       src.affiliate,
# MAGIC       src.zone,
# MAGIC       src.territorymanager,
# MAGIC       src.subzone,
# MAGIC       src.managementmode,
# MAGIC       src.site,
# MAGIC       src.latitude,
# MAGIC       src.longitude   
# MAGIC     )
# MAGIC ;
# MAGIC
