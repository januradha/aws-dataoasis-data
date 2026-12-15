# Databricks notebook source
# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.GLOBAL_DIM_STATION_ATTRIBUTE_CODO;

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from new_mobilities_and_marketing.ba_retaildatahub__a__silver.GLOBAL_DIM_STATION_ATTRIBUTE_CODO;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.GLOBAL_DIM_STATION_ATTRIBUTE_CODO;

# COMMAND ----------

# MAGIC %sql
# MAGIC select 
# MAGIC     sapcode,
# MAGIC     count(sapcode)
# MAGIC  from 
# MAGIC     new_mobilities_and_marketing.ba_retaildatahub__a__bronze.GLOBAL_DIM_STATION_ATTRIBUTE_CODO
# MAGIC where sapcode is null
# MAGIC group by sapcode;
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC     sapcode,
# MAGIC     POI_Type,
# MAGIC     COUNT(*) AS duplicate_count
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.GLOBAL_DIM_STATION_ATTRIBUTE_CODO
# MAGIC GROUP BY sapcode,POI_Type
# MAGIC HAVING COUNT(*) > 1
# MAGIC ORDER BY duplicate_count DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC     location_id,
# MAGIC     POI_Type,
# MAGIC     COUNT(*) AS duplicate_count
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.POI_FINDER
# MAGIC GROUP BY location_id,POI_Type
# MAGIC HAVING COUNT(*) > 1
# MAGIC ORDER BY duplicate_count DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 
# MAGIC     BusinessLeader,
# MAGIC     Owner
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.GLOBAL_DIM_STATION_ATTRIBUTE_CODO

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     Affiliate,
# MAGIC     CountryCode,
# MAGIC     COUNT(*) AS duplicate_count
# MAGIC FROM 
# MAGIC     new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_cododata
# MAGIC --where CountryCode in ('CM', 'DZ', 'EG', 'ET', 'GH', 'ZW') 
# MAGIC group by Affiliate,CountryCode
# MAGIC order by CountryCode
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     Affiliate,
# MAGIC     CountryCode,
# MAGIC     COUNT(*) AS duplicate_count
# MAGIC FROM 
# MAGIC     new_mobilities_and_marketing.ba_retaildatahub__a__bronze.GLOBAL_DIM_STATION_ATTRIBUTE_CODO
# MAGIC --where CountryCode in ('CM', 'DZ', 'EG', 'ET', 'GH', 'ZW') 
# MAGIC group by Affiliate,CountryCode
# MAGIC order by CountryCode