# Databricks notebook source
# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.global_dim_station_attribute_codo_combined

# COMMAND ----------

# MAGIC %sql
# MAGIC select * 
# MAGIC from new_mobilities_and_marketing.ba_retaildatahub__a__silver.global_dim_station_attribute_codo_combined 
# MAGIC where StationCode="NF000337"

# COMMAND ----------

# MAGIC %sql
# MAGIC select * 
# MAGIC from new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder 
# MAGIC where location_id ="NF000337"