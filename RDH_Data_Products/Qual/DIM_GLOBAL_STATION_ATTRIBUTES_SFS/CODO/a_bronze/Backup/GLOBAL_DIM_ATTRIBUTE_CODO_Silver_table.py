# Databricks notebook source
# MAGIC %sql
# MAGIC DROP TABLE new_mobilities_and_marketing.ba_retaildatahub__a__silver.GLOBAL_DIM_STATION_ATTRIBUTE_CODO;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     sapcode,
# MAGIC     "EOMC" as Zone,
# MAGIC     "France" as SubZone,
# MAGIC     "FR" as CountryCode,
# MAGIC     StationLocationType,
# MAGIC     ParkingPlaces,
# MAGIC     ParkingVL,
# MAGIC     ParkingPL,
# MAGIC     ParkingPMR,
# MAGIC     BayPlaces,
# MAGIC     DoubleEntrance,
# MAGIC     PricingModelSFS,
# MAGIC     StoreType,
# MAGIC     Corner,
# MAGIC     MultiEnergies,
# MAGIC     ConceptsShopName,
# MAGIC     ConceptsShopType,
# MAGIC     ShopSize,
# MAGIC     ConceptsFoodName,
# MAGIC     ConceptsFoodType,
# MAGIC     ConceptsBayServices,
# MAGIC     ConceptsOtherServices,
# MAGIC     SurfaceConceptsFood,
# MAGIC     ConceptsHotBeverages,
# MAGIC     ConceptsHotBeveragesType
# MAGIC FROM
# MAGIC     new_mobilities_and_marketing.ba_retaildatahub__a__bronze.GLOBAL_DIM_STATION_ATTRIBUTE_CODO;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     p.country AS Affiliate,
# MAGIC     p.region AS RegionOrProvince,
# MAGIC     p.location_id AS StationCode,
# MAGIC     p.Point_of_sales_name AS StationName,
# MAGIC     p.SS_Status_Code AS StationStatus,
# MAGIC     p.business_model AS ManagementMode,
# MAGIC     p.brand_name AS Brand,
# MAGIC     p.city AS City,
# MAGIC     p.zip_code AS ZipCode,
# MAGIC     p.street_address AS StreetAddress,
# MAGIC     p.latitude AS Latitude,
# MAGIC     p.longitude AS Longitude,
# MAGIC     p.mobile AS Telephone,
# MAGIC     p.mail AS Mail,
# MAGIC     -- p.OpeningHours AS OpeningHours,
# MAGIC     CASE
# MAGIC       WHEN product_category_label LIKE '%Wash%' THEN
# MAGIC         CASE
# MAGIC           WHEN product_sub_category_label = 'Jetwash' THEN 'HP'
# MAGIC           WHEN product_sub_category_label = 'Rollover' THEN 'MP'
# MAGIC           ELSE NULL
# MAGIC         END
# MAGIC       ELSE NULL
# MAGIC     END AS ConceptsWash,
# MAGIC     CASE
# MAGIC       WHEN product_category_label LIKE '%Wash%' THEN
# MAGIC         CASE
# MAGIC           WHEN product_sub_category_label = 'Jetwash' THEN 'HP'
# MAGIC           WHEN product_sub_category_label = 'Rollover' THEN 'MP'
# MAGIC           ELSE NULL
# MAGIC         END
# MAGIC       ELSE NULL
# MAGIC     END AS ConceptWashAccessories,
# MAGIC     "" AS OpeningHours,
# MAGIC     p.POI_Type
# MAGIC FROM
# MAGIC     new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder p;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     c.sapcode,
# MAGIC     "EOMC" as Zone,
# MAGIC     "France" as SubZone,
# MAGIC     "FR" as CountryCode,
# MAGIC     c.StationLocationType,
# MAGIC     c.ParkingPlaces,
# MAGIC     c.ParkingVL,
# MAGIC     c.ParkingPL,
# MAGIC     c.ParkingPMR,
# MAGIC     c.BayPlaces,
# MAGIC     c.DoubleEntrance,
# MAGIC     c.PricingModelSFS,
# MAGIC     c.StoreType,
# MAGIC     c.Corner,
# MAGIC     c.MultiEnergies,
# MAGIC     c.ConceptsShopName,
# MAGIC     c.ConceptsShopType,
# MAGIC     c.ShopSize,
# MAGIC     c.ConceptsFoodName,
# MAGIC     c.ConceptsFoodType,
# MAGIC     c.ConceptsBayServices,
# MAGIC     c.ConceptsOtherServices,
# MAGIC     c.SurfaceConceptsFood,
# MAGIC     c.ConceptsHotBeverages,
# MAGIC     c.ConceptsHotBeveragesType,
# MAGIC     p.country AS Affiliate,
# MAGIC     p.region AS RegionOrProvince,
# MAGIC     c.sapcode AS StationCode,
# MAGIC     p.Point_of_sales_name AS StationName,
# MAGIC     p.SS_Status_Code AS StationStatus,
# MAGIC     p.business_model AS ManagementMode,
# MAGIC     p.brand_name AS Brand,
# MAGIC     p.city AS City,
# MAGIC     p.zip_code AS ZipCode,
# MAGIC     p.street_address AS StreetAddress,
# MAGIC     p.latitude AS Latitude,
# MAGIC     p.longitude AS Longitude,
# MAGIC     p.mobile AS Telephone,
# MAGIC     p.mail AS Mail,
# MAGIC     -- p.OpeningHours AS OpeningHours,
# MAGIC     CASE
# MAGIC       WHEN product_category_label LIKE '%Wash%' THEN
# MAGIC         CASE
# MAGIC           WHEN product_sub_category_label = 'Jetwash' THEN 'HP'
# MAGIC           WHEN product_sub_category_label = 'Rollover' THEN 'MP'
# MAGIC           ELSE NULL
# MAGIC         END
# MAGIC       ELSE NULL
# MAGIC     END AS ConceptsWash,
# MAGIC     CASE
# MAGIC       WHEN product_category_label LIKE '%Wash%' THEN
# MAGIC         CASE
# MAGIC           WHEN product_sub_category_label = 'Jetwash' THEN 'HP'
# MAGIC           WHEN product_sub_category_label = 'Rollover' THEN 'MP'
# MAGIC           ELSE NULL
# MAGIC         END
# MAGIC       ELSE NULL
# MAGIC     END AS ConceptWashAccessories,
# MAGIC     p.POI_Type,
# MAGIC     "" AS OpeningHours,
# MAGIC     "" AS SARLName,  -- Liste.SiteActifs.[ nom_client]
# MAGIC     "" AS BusinessLeader,-- Liste.Sites.Actifs[CDS]
# MAGIC     "" AS Owner, -- Liste.Sites.Actifs[CDR]
# MAGIC     "" AS ShopDevelopmentManager, -- Liste.Sites.Actifs[SDM]
# MAGIC     current_timestamp() AS created_at,
# MAGIC     current_timestamp() AS modified_at
# MAGIC FROM
# MAGIC     new_mobilities_and_marketing.ba_retaildatahub__a__bronze.GLOBAL_DIM_STATION_ATTRIBUTE_CODO c
# MAGIC     left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder p on p.location_id = c.sapcode
# MAGIC    -- left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.bbl_stations b on b.CD_STATIONSAP = c.sapcode;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     distinct c.sapcode,
# MAGIC     "EOMC" as Zone,
# MAGIC     "France" as SubZone,
# MAGIC     "FR" as CountryCode,
# MAGIC     c.StationLocationType,
# MAGIC     c.ParkingPlaces,
# MAGIC     c.ParkingVL,
# MAGIC     c.ParkingPL,
# MAGIC     c.ParkingPMR,
# MAGIC     c.BayPlaces,
# MAGIC     c.DoubleEntrance,
# MAGIC     c.PricingModelSFS,
# MAGIC     c.StoreType,
# MAGIC     c.Corner,
# MAGIC     c.MultiEnergies,
# MAGIC     c.ConceptsShopName,
# MAGIC     c.ConceptsShopType,
# MAGIC     c.ShopSize,
# MAGIC     c.ConceptsFoodName,
# MAGIC     c.ConceptsFoodType,
# MAGIC     c.ConceptsBayServices,
# MAGIC     c.ConceptsOtherServices,
# MAGIC     c.SurfaceConceptsFood,
# MAGIC     c.ConceptsHotBeverages,
# MAGIC     c.ConceptsHotBeveragesType,
# MAGIC     p.country AS Affiliate,
# MAGIC     p.region AS RegionOrProvince,
# MAGIC     c.sapcode AS StationCode,
# MAGIC     p.Point_of_sales_name AS StationName,
# MAGIC     p.SS_Status_Code AS StationStatus,
# MAGIC     p.business_model AS ManagementMode,
# MAGIC     p.brand_name AS Brand,
# MAGIC     p.city AS City,
# MAGIC     p.zip_code AS ZipCode,
# MAGIC     p.street_address AS StreetAddress,
# MAGIC     p.latitude AS Latitude,
# MAGIC     p.longitude AS Longitude,
# MAGIC     p.mobile AS Telephone,
# MAGIC     p.mail AS Mail,
# MAGIC     -- p.OpeningHours AS OpeningHours,
# MAGIC     CASE
# MAGIC       WHEN product_category_label LIKE '%Wash%' THEN
# MAGIC         CASE
# MAGIC           WHEN product_sub_category_label = 'Jetwash' THEN 'HP'
# MAGIC           WHEN product_sub_category_label = 'Rollover' THEN 'MP'
# MAGIC           ELSE NULL
# MAGIC         END
# MAGIC       ELSE NULL
# MAGIC     END AS ConceptsWash,
# MAGIC     CASE
# MAGIC       WHEN product_category_label LIKE '%Wash%' THEN
# MAGIC         CASE
# MAGIC           WHEN product_sub_category_label = 'Jetwash' THEN 'HP'
# MAGIC           WHEN product_sub_category_label = 'Rollover' THEN 'MP'
# MAGIC           ELSE NULL
# MAGIC         END
# MAGIC       ELSE NULL
# MAGIC     END AS ConceptWashAccessories,
# MAGIC     p.POI_Type,
# MAGIC     "" AS OpeningHours,
# MAGIC     "" AS SARLName,  -- Liste.SiteActifs.[ nom_client]
# MAGIC     regexp_replace(regexp_replace(b.NM_DC, '[éèêë]', 'e'),'�', 'e') AS BusinessLeader,-- Liste.Sites.Actifs[CDS]
# MAGIC     b.rNM_CVR AS Owner, -- Liste.Sites.Actifs[CDR]
# MAGIC     "" AS ShopDevelopmentManager, -- Liste.Sites.Actifs[SDM]
# MAGIC     current_timestamp() AS created_at,
# MAGIC     current_timestamp() AS modified_at
# MAGIC FROM
# MAGIC     new_mobilities_and_marketing.ba_retaildatahub__a__bronze.GLOBAL_DIM_STATION_ATTRIBUTE_CODO c
# MAGIC     left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder p on p.location_id = c.sapcode
# MAGIC     left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.bbl_stations b on b.CD_STATIONSAP = c.sapcode;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS new_mobilities_and_marketing.ba_retaildatahub__a__silver.GLOBAL_DIM_STATION_ATTRIBUTE_CODO
# MAGIC AS
# MAGIC SELECT
# MAGIC     distinct c.sapcode,
# MAGIC     "EOMC" as Zone,
# MAGIC     "France" as SubZone,
# MAGIC     "FR" as CountryCode,
# MAGIC     c.StationLocationType,
# MAGIC     c.ParkingPlaces,
# MAGIC     c.ParkingVL,
# MAGIC     c.ParkingPL,
# MAGIC     c.ParkingPMR,
# MAGIC     c.BayPlaces,
# MAGIC     c.DoubleEntrance,
# MAGIC     c.PricingModelSFS,
# MAGIC     c.StoreType,
# MAGIC     c.Corner,
# MAGIC     c.MultiEnergies,
# MAGIC     c.ConceptsShopName,
# MAGIC     c.ConceptsShopType,
# MAGIC     c.ShopSize,
# MAGIC     c.ConceptsFoodName,
# MAGIC     c.ConceptsFoodType,
# MAGIC     c.ConceptsBayServices,
# MAGIC     c.ConceptsOtherServices,
# MAGIC     c.SurfaceConceptsFood,
# MAGIC     c.ConceptsHotBeverages,
# MAGIC     c.ConceptsHotBeveragesType,
# MAGIC     p.country AS Affiliate,
# MAGIC     p.region AS RegionOrProvince,
# MAGIC     c.sapcode AS StationCode,
# MAGIC     p.Point_of_sales_name AS StationName,
# MAGIC     p.SS_Status_Code AS StationStatus,
# MAGIC     p.business_model AS ManagementMode,
# MAGIC     p.brand_name AS Brand,
# MAGIC     p.city AS City,
# MAGIC     p.zip_code AS ZipCode,
# MAGIC     p.street_address AS StreetAddress,
# MAGIC     p.latitude AS Latitude,
# MAGIC     p.longitude AS Longitude,
# MAGIC     p.mobile AS Telephone,
# MAGIC     p.mail AS Mail,
# MAGIC     -- p.OpeningHours AS OpeningHours,
# MAGIC     CASE
# MAGIC       WHEN product_category_label LIKE '%Wash%' THEN
# MAGIC         CASE
# MAGIC           WHEN product_sub_category_label = 'Jetwash' THEN 'HP'
# MAGIC           WHEN product_sub_category_label = 'Rollover' THEN 'MP'
# MAGIC           ELSE NULL
# MAGIC         END
# MAGIC       ELSE NULL
# MAGIC     END AS ConceptsWash,
# MAGIC     CASE
# MAGIC       WHEN product_category_label LIKE '%Wash%' THEN
# MAGIC         CASE
# MAGIC           WHEN product_sub_category_label = 'Jetwash' THEN 'HP'
# MAGIC           WHEN product_sub_category_label = 'Rollover' THEN 'MP'
# MAGIC           ELSE NULL
# MAGIC         END
# MAGIC       ELSE NULL
# MAGIC     END AS ConceptWashAccessories,
# MAGIC     p.POI_Type,
# MAGIC     "" AS OpeningHours,
# MAGIC     "" AS SARLName,  -- Liste.SiteActifs.[ nom_client]
# MAGIC     regexp_replace(regexp_replace(b.NM_DC, '[éèêë]', 'e'),'�', 'e') AS BusinessLeader,-- Liste.Sites.Actifs[CDS]
# MAGIC     b.rNM_CVR AS Owner, -- Liste.Sites.Actifs[CDR]
# MAGIC     "" AS ShopDevelopmentManager, -- Liste.Sites.Actifs[SDM]
# MAGIC     current_timestamp() AS created_at,
# MAGIC     current_timestamp() AS modified_at
# MAGIC FROM
# MAGIC     new_mobilities_and_marketing.ba_retaildatahub__a__bronze.GLOBAL_DIM_STATION_ATTRIBUTE_CODO c
# MAGIC     left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder p on p.location_id = c.sapcode
# MAGIC     left join new_mobilities_and_marketing.ba_retaildatahub__a__silver.bbl_stations b on b.CD_STATIONSAP = c.sapcode
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from new_mobilities_and_marketing.ba_retaildatahub__a__silver.GLOBAL_DIM_STATION_ATTRIBUTE_CODO

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.GLOBAL_DIM_STATION_ATTRIBUTE_CODO 
# MAGIC where StationCode is NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC select 
# MAGIC     sapcode, 
# MAGIC     count(sapcode) 
# MAGIC from new_mobilities_and_marketing.ba_retaildatahub__a__silver.GLOBAL_DIM_STATION_ATTRIBUTE_CODO
# MAGIC group by sapcode

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.GLOBAL_DIM_STATION_ATTRIBUTE_CODO;