# Databricks notebook source
# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_coco;

# COMMAND ----------

# MAGIC %sql
# MAGIC select 
# MAGIC       StationCode,
# MAGIC       "EOMC" as Zone,
# MAGIC       "France" as SubZone,
# MAGIC       "FR" as CountryCode,
# MAGIC       StationLocationType,
# MAGIC       regexp_replace(regexp_replace(b.NM_DC, '[éèêë]', 'e'),'�', 'e') AS BusinessLeader,-- Liste.Sites.Actifs[CDS]
# MAGIC       regexp_replace(regexp_replace(b.rNM_CVR, '[éèêë]', 'e'),'�', 'e')  AS Owner, -- Liste.Sites.Actifs[CDR]
# MAGIC       ShopDevelopmentManager,
# MAGIC       ParkingArea,
# MAGIC       ParkingPlaces,
# MAGIC       ParkingVL,
# MAGIC       ParkingPL,
# MAGIC       ParkingPMR,
# MAGIC       BayPlaces,
# MAGIC       DoubleEntrance,
# MAGIC       PricingModelSFS,
# MAGIC       StoreType,
# MAGIC       Corner,
# MAGIC       MultiEnergies,
# MAGIC       ConceptsShopName,
# MAGIC       ConceptsShopType,
# MAGIC       ConceptsShopContract,
# MAGIC       ShopSize,
# MAGIC       ConceptsFoodName,
# MAGIC       ConceptsFoodType,
# MAGIC       ConceptsFoodContract,
# MAGIC       CarWashBrand,
# MAGIC       ConceptsBayServices,
# MAGIC       ConceptsOtherServices,
# MAGIC       SurfaceConceptsFood,
# MAGIC       ConceptsHotBeverages,
# MAGIC       ConceptsHotBeveragesType
# MAGIC
# MAGIC from 
# MAGIC     new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_coco c
# MAGIC     left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.bbl_stations b on b.CD_STATIONSAP = c.StationCode;

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE new_mobilities_and_marketing.ba_retaildatahub__a__silver.global_dim_station_attribute_coco;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__silver.global_dim_station_attribute_coco
# MAGIC USING DELTA
# MAGIC AS
# MAGIC
# MAGIC select 
# MAGIC       StationCode,
# MAGIC       "EOMC" as Zone,
# MAGIC       "France" as SubZone,
# MAGIC       "FR" as CountryCode,
# MAGIC       StationLocationType,
# MAGIC       regexp_replace(regexp_replace(b.NM_DC, '[éèêë]', 'e'),'�', 'e') AS BusinessLeader,-- Liste.Sites.Actifs[CDS]
# MAGIC       regexp_replace(regexp_replace(b.rNM_CVR, '[éèêë]', 'e'),'�', 'e') AS Owner, -- Liste.Sites.Actifs[CDR]
# MAGIC       ShopDevelopmentManager,
# MAGIC       ParkingArea,
# MAGIC       ParkingPlaces,
# MAGIC       ParkingVL,
# MAGIC       ParkingPL,
# MAGIC       ParkingPMR,
# MAGIC       BayPlaces,
# MAGIC       DoubleEntrance,
# MAGIC       PricingModelSFS,
# MAGIC       StoreType,
# MAGIC       Corner,
# MAGIC       MultiEnergies,
# MAGIC       ConceptsShopName,
# MAGIC       ConceptsShopType,
# MAGIC       ConceptsShopContract,
# MAGIC       ShopSize,
# MAGIC       ConceptsFoodName, 
# MAGIC       ConceptsFoodType,
# MAGIC       ConceptsFoodContract,
# MAGIC       CarWashBrand,
# MAGIC       ConceptsBayServices,
# MAGIC       ConceptsOtherServices,
# MAGIC       SurfaceConceptsFood,
# MAGIC       ConceptsHotBeverages,
# MAGIC       ConceptsHotBeveragesType
# MAGIC
# MAGIC from 
# MAGIC     new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_coco c
# MAGIC     left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.bbl_stations b on b.CD_STATIONSAP = c.StationCode
# MAGIC     
# MAGIC GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.global_dim_station_attribute_coco;

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_coco where StationCode in ("NF006369");

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.global_dim_station_attribute_coco where StationCode in ("NF006369");