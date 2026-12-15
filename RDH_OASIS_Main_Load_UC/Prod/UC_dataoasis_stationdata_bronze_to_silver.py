# Databricks notebook source
# MAGIC %sql
# MAGIC use new_mobilities_and_marketing.ba_retaildatahub__p__silver;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC DROP VIEW IF EXISTS temp_stationdata;
# MAGIC CREATE TEMPORARY VIEW temp_stationdata
# MAGIC AS
# MAGIC SELECT * FROM (
# MAGIC SELECT DISTINCT
# MAGIC       sapcode,
# MAGIC       affiliate,
# MAGIC       territorymanager,
# MAGIC       zone,
# MAGIC       subzone,
# MAGIC       managementmode,
# MAGIC       site,
# MAGIC 	    sitemail,
# MAGIC       latitude,
# MAGIC       longitude,
# MAGIC 	  TRY_TO_TIMESTAMP(created_at, "yyyy-MM-dd'T'HH:mm:ss'Z'") as date_creation,
# MAGIC 	  TRY_TO_TIMESTAMP(modified_at, "yyyy-MM-dd'T'HH:mm:ss'Z'") as date_modification,
# MAGIC 	  row_number() over (partition by sapcode order by TO_TIMESTAMP(modified_at, "yyyy-MM-dd'T'HH:mm:ss'Z'") desc) as rnk
# MAGIC 	  FROM new_mobilities_and_marketing.ba_retaildatahub__p__bronze.stationdata
# MAGIC 	  )
# MAGIC 	  WHERE rnk=1;
# MAGIC 	  
# MAGIC 	  
# MAGIC MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__p__silver.stationdata as trg
# MAGIC USING temp_stationdata as src 
# MAGIC ON 
# MAGIC   trg.sapcode = src.sapcode
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     trg.affiliate = src.affiliate,
# MAGIC     trg.territorymanager = src.territorymanager,
# MAGIC     trg.zone = src.zone,
# MAGIC     trg.subzone = src.subzone,
# MAGIC     trg.managementmode = src.managementmode,
# MAGIC     trg.site = src.site,
# MAGIC 	  trg.sitemail = src.sitemail,
# MAGIC     trg.latitude = src.latitude,
# MAGIC     trg.longitude = src.longitude,
# MAGIC     trg.date_modification = now()
# MAGIC WHEN NOT MATCHED
# MAGIC   THEN INSERT
# MAGIC     (
# MAGIC       sapcode,
# MAGIC       affiliate,
# MAGIC       territorymanager,
# MAGIC       zone,
# MAGIC       subzone,
# MAGIC       managementmode,
# MAGIC       site,
# MAGIC 	    sitemail,
# MAGIC       latitude,
# MAGIC       longitude,
# MAGIC       date_creation,
# MAGIC       date_modification
# MAGIC     )
# MAGIC   VALUES
# MAGIC     (
# MAGIC       src.sapcode,
# MAGIC       src.affiliate,
# MAGIC       src.territorymanager,
# MAGIC       src.zone,
# MAGIC       src.subzone,
# MAGIC       src.managementmode,
# MAGIC       src.site,
# MAGIC 	    src.sitemail,
# MAGIC       src.latitude,
# MAGIC       src.longitude,
# MAGIC       now(),
# MAGIC       now()    
# MAGIC     )
<<<<<<< HEAD:databricks_notebooks/RDH_OASIS_Main_Load_UC/Prod/UC_dataoasis_stationdata_bronze_to_silver.py
# MAGIC ;
# MAGIC
=======
# MAGIC ;
>>>>>>> 0dcc2ff701188a74a5ff1d09b2b33bec556e5592:databricks notebooks/RDH_OASIS_Main_Load_UC/Prod/UC_dataoasis_stationdata_bronze_to_silver.py
