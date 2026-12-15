# Databricks notebook source
# MAGIC %sql
# MAGIC use new_mobilities_and_marketing.ba_retaildatahub__p__gold;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__p__gold.stationdata as trg
# MAGIC USING new_mobilities_and_marketing.ba_retaildatahub__p__silver.stationdata as src 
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
# MAGIC     trg.sitemail = src.sitemail,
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
# MAGIC       sitemail,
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
# MAGIC       src.sitemail,
# MAGIC       src.latitude,
# MAGIC       src.longitude   
# MAGIC     )
# MAGIC ;
# MAGIC
