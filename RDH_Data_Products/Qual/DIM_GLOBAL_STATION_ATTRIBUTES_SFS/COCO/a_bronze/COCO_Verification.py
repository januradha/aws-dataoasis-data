# Databricks notebook source
# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.arianeSample;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.conceptfood;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.conceptShop;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.corner;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.etablissement_conceptShop;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.etablissement_corner;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.etablissement_conceptFood;

# COMMAND ----------

# MAGIC %sql
# MAGIC     
# MAGIC
# MAGIC SELECT 
# MAGIC     ars.StationCode,
# MAGIC     ars.StationLocationType,
# MAGIC     CAST(NULL AS STRING) AS ShopDevelopmentManager,
# MAGIC     (try_cast(ars.ParkingVL AS INT) + try_cast(ars.ParkingPL AS INT) + try_cast(ars.ParkingPMR AS INT)) AS ParkingArea,
# MAGIC     CAST(NULL AS STRING) AS ParkingPlaces,
# MAGIC     ars.ParkingVL,
# MAGIC     ars.ParkingPL,
# MAGIC     ars.ParkingPMR,
# MAGIC     CAST(NULL AS STRING) AS BayPlaces,
# MAGIC     ars.DoubleEntrance,
# MAGIC     ars.PricingModelSFS,
# MAGIC     ars.StoreType,
# MAGIC     collect_set(c.Libelle) AS Corner,
# MAGIC     ars.MultiEnergies,
# MAGIC     cs.Libelle AS ConceptsShopName,
# MAGIC     "OWNED" AS ConceptsShopType,
# MAGIC     CAST(NULL AS STRING) AS ConceptsShopContract,
# MAGIC     ars.ShopSize,
# MAGIC     collect_set(cf.Libelle) AS ConceptsFoodName,
# MAGIC     "OWNED" AS ConceptsFoodType,
# MAGIC     CAST(NULL AS STRING) AS ConceptsFoodContract,
# MAGIC     "TotalEnergies Wash" AS CarWashBrand,
# MAGIC     CAST(NULL AS STRING) AS ConceptsBayServices,
# MAGIC     ars.Services AS ConceptsOtherServices,
# MAGIC     ars.SurfaceConceptsFood,
# MAGIC     ars.ConceptsHotBeverages,
# MAGIC     "OWNED" AS ConceptsHotBeveragesType
# MAGIC FROM 
# MAGIC     new_mobilities_and_marketing.ba_retaildatahub__a__bronze.arianeSample ars
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__bronze.etablissement_conceptFood ecf 
# MAGIC     ON ecf.Implant = ars.StationCode
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__bronze.etablissement_conceptShop ecs 
# MAGIC     ON ecs.Implant = ars.StationCode
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__bronze.etablissement_corner ec 
# MAGIC     ON ec.Implant = ars.StationCode
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__bronze.conceptFood cf 
# MAGIC     ON cf.EnseigneRestaurationId = ecf.EnseigneRestaurationId
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__bronze.conceptShop cs 
# MAGIC     ON cs.ConceptShopId = ecs.ConceptShopId
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__bronze.corner c 
# MAGIC     ON c.CornerId = ec.CornerId
# MAGIC
# MAGIC GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,14,15,16,17,18,20,21,22,24,25,26

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_coco where StationCode in ("NF080302");

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_coco where StationCode in ("NF088576");

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_coco where StationCode in ("NF006369");

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_coco ;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_coco where StationCode in ("NF006369");

# COMMAND ----------

# DBTITLE 1,Duplicate record shouldn't be there
# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.global_dim_station_attribute_coco where StationCode in ("NF006369");

# COMMAND ----------

# DBTITLE 1,Check Values are "OWNED"
# MAGIC %sql
# MAGIC select 
# MAGIC       ConceptsShopType,
# MAGIC       ConceptsFoodType,
# MAGIC       ConceptsHotBeveragesType
# MAGIC from 
# MAGIC       new_mobilities_and_marketing.ba_retaildatahub__a__silver.global_dim_station_attribute_coco

# COMMAND ----------

# MAGIC %sql
# MAGIC select 
# MAGIC     Corner,
# MAGIC     ConceptsFoodName
# MAGIC from 
# MAGIC     new_mobilities_and_marketing.ba_retaildatahub__a__silver.global_dim_station_attribute_coco 
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select 
# MAGIC     Corner,
# MAGIC     ConceptsFoodName
# MAGIC from 
# MAGIC     new_mobilities_and_marketing.ba_retaildatahub__a__silver.global_dim_station_attribute_coco 
# MAGIC where 
# MAGIC     StationCode in ("NF006369");

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.global_dim_station_attribute_coco where StationCode in ('NF006369','NF080302');