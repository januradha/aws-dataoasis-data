# Databricks notebook source
# MAGIC %sql
# MAGIC     
# MAGIC -- ═══════════════════════════════════════════════════════════════════════
# MAGIC -- Silver Table: dim_global_station_attributes_sfs
# MAGIC -- UAT Fixes Applied (synced from Cell 1):
# MAGIC -- 1. Affiliate: JOIN on CountryCode (always populated) instead of Affiliate
# MAGIC -- 2. StoreType (C43): If ShopActivity='Yes' → 'Boutique', else NULL
# MAGIC -- 3. Corner: Uses gs.ShopConceptPartnerName (actual partner names)
# MAGIC -- 4. OpeningHours: Uses pre-computed opening_hours from poi_finder silver
# MAGIC -- 5. ParkingPlaces: Use gs.ParkingPlaces from SDA source
# MAGIC -- 6. BayPlaces: Set to '1+' when gs.CarServicesActivity = 'Yes', else NULL
# MAGIC -- 7. COCO arrays: NULLIF empty strings to NULL for Corner, ConceptsFoodName, OtherServices
# MAGIC -- 8. StationStatus: Changed from SS_Status_Code to mrn_status_name
# MAGIC -- 9. ConceptsBayServices: If CarServiceConcept contains 'PARTNER' use CarServicesPartnerName, else CarServiceConcept
# MAGIC -- ═══════════════════════════════════════════════════════════════════════
# MAGIC
# MAGIC DROP TABLE IF EXISTS new_mobilities_and_marketing.ba_retaildatahub__a__data_product_silver.dim_global_station_attributes_sfs;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS new_mobilities_and_marketing.ba_retaildatahub__a__data_product_silver.dim_global_station_attributes_sfs
# MAGIC AS
# MAGIC WITH country_map AS (
# MAGIC     SELECT iso_alpha2 AS code, country_name
# MAGIC     FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.rdh_iso_countries
# MAGIC ),
# MAGIC
# MAGIC poi_unified AS (
# MAGIC     SELECT
# MAGIC         location_id,
# MAGIC         MAX(country)              AS country,
# MAGIC         MAX(region)               AS region,
# MAGIC         MAX(Point_of_sales_name)  AS Point_of_sales_name,
# MAGIC         MAX(mrn_status_name)      AS mrn_status_name,
# MAGIC         MAX(business_model)       AS business_model,
# MAGIC         MAX(brand_name)           AS brand_name,
# MAGIC         MAX(city)                 AS city,
# MAGIC         MAX(zip_code)             AS zip_code,
# MAGIC         MAX(street_address)       AS street_address,
# MAGIC         MAX(latitude)             AS latitude,
# MAGIC         MAX(longitude)            AS longitude,
# MAGIC         MAX(mobile)               AS mobile,
# MAGIC         MAX(mail)                 AS mail,
# MAGIC         MAX(opening_hours)        AS opening_hours,
# MAGIC         POI_Type,
# MAGIC         -- CONCAT_WS(',', COLLECT_SET(POI_Type))               AS POI_Type,
# MAGIC         NULLIF(
# MAGIC             CONCAT_WS(', ',
# MAGIC                 COLLECT_SET(
# MAGIC                     CASE
# MAGIC                         WHEN LOWER(product_category_label) LIKE '%wash%'
# MAGIC                          AND product_sub_category_label IN (
# MAGIC                                  'Rollover', 'Jet Wash', 'Manual', 'Other Wash', 'Car Wash'
# MAGIC                              )
# MAGIC                         THEN product_sub_category_label
# MAGIC                     END
# MAGIC                 )
# MAGIC             ), ''
# MAGIC         )                                                   AS ConceptsWash,
# MAGIC         NULLIF(
# MAGIC             CONCAT_WS(', ',
# MAGIC                 COLLECT_SET(
# MAGIC                     CASE
# MAGIC                         WHEN LOWER(product_category_label) LIKE '%wash%'
# MAGIC                          AND product_sub_category_label IN ('Vacuum Cleaner', 'Carwash Card')
# MAGIC                         THEN product_sub_category_label
# MAGIC                     END
# MAGIC                 )
# MAGIC             ), ''
# MAGIC         )                                                   AS ConceptWashAccessories
# MAGIC     FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder
# MAGIC     GROUP BY location_id,POI_Type
# MAGIC ),
# MAGIC
# MAGIC bbl_dedup AS (
# MAGIC     SELECT
# MAGIC         *,
# MAGIC         ROW_NUMBER() OVER (
# MAGIC             PARTITION BY CD_STATIONSAP
# MAGIC             ORDER BY date_modification DESC
# MAGIC         ) AS rn
# MAGIC     FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.bbl_stations
# MAGIC ),
# MAGIC
# MAGIC stationdata_part AS (
# MAGIC     SELECT
# MAGIC         COALESCE(p.location_id, gs.sapcode)                  AS StationCode,
# MAGIC         gs.Zone                                              AS Zone,
# MAGIC         gs.SubZone                                           AS SubZone,
# MAGIC         COALESCE(p.country, gs.CountryCode)                  AS CountryCode,
# MAGIC         gs.affiliate                                         AS Affiliate,
# MAGIC         COALESCE(p.region, gs.RegionOrProvince)              AS RegionOrProvince,
# MAGIC         p.POI_Type                                           AS Poi_type,
# MAGIC         COALESCE(p.Point_of_sales_name, gs.SiteName)         AS StationName,
# MAGIC         CAST(NULL AS STRING)                                 AS SARLName,
# MAGIC         COALESCE(p.mrn_status_name, gs.Status)               AS StationStatus,
# MAGIC         gs.StationLocation                                   AS StationLocationType,
# MAGIC         COALESCE(p.business_model, gs.BusinessModel)         AS ManagementMode,
# MAGIC         gs.TerritoryManager                                  AS TerritoryManager,
# MAGIC         CAST(NULL AS STRING)                                 AS RegionManager,
# MAGIC         CAST(NULL AS STRING)                                 AS ShopDevelopmentManager,
# MAGIC         COALESCE(p.brand_name, gs.Brand)                     AS Brand,
# MAGIC         COALESCE(p.city, gs.Town)                            AS City,
# MAGIC         COALESCE(p.zip_code, gs.ZipCode)                     AS ZipCode,
# MAGIC         COALESCE(p.street_address, gs.Address)               AS StreetAddress,
# MAGIC         COALESCE(p.latitude, gs.GPSLatitude)                AS Latitude,
# MAGIC         COALESCE(p.longitude, gs.GPSLongitude)              AS Longitude,
# MAGIC         COALESCE(p.mobile, gs.SiteTel)                      AS Telephone,
# MAGIC         COALESCE(p.mail, gs.SiteMail)                       AS Mail,
# MAGIC         p.opening_hours                                      AS OpeningHours,
# MAGIC         gs.ParkingPlaces                                     AS ParkingPlaces,
# MAGIC         CAST(NULL AS STRING)                                 AS ParkingVL,
# MAGIC         CAST(NULL AS STRING)                                 AS ParkingPL,
# MAGIC         CAST(NULL AS STRING)                                 AS ParkingPMR,
# MAGIC         CASE WHEN UPPER(gs.CarServicesActivity) = 'YES' THEN '1+' ELSE NULL END AS BayPlaces,
# MAGIC         CAST(NULL AS STRING)                                 AS DoubleEntrance,
# MAGIC         CAST(NULL AS STRING)                                 AS PricingModelSFS,
# MAGIC         CASE WHEN UPPER(gs.ShopActivity) = 'YES' THEN 'Boutique' ELSE NULL END AS StoreType,
# MAGIC         -- NULLIF(gs.ShopConceptPartnerName, 'N/A')             AS Corner,
# MAGIC         gs.ShopConceptPartnerName                            AS Corner,
# MAGIC         CAST(NULL AS STRING)                                 AS MultiEnergies,
# MAGIC         CASE
# MAGIC             WHEN gs.ShopConcept IN ('PARTNER', 'PARTNERS') THEN gs.ShopConcept
# MAGIC             WHEN LOWER(gs.ShopConcept) LIKE '%partner%' THEN gs.ShopConcept
# MAGIC             WHEN LOWER(gs.ShopConcept) LIKE '%bonjour mobility%' THEN 'Bonjour Mobility'
# MAGIC             WHEN LOWER(gs.ShopConcept) LIKE '%bonjour happy sud%' THEN 'Bonjour Happy Sud'
# MAGIC             WHEN LOWER(gs.ShopConcept) LIKE '%bonjour cote sud%' THEN 'Bonjour Cote Sud'
# MAGIC             WHEN LOWER(gs.ShopConcept) LIKE '%not branded%' THEN 'Not Branded'
# MAGIC             WHEN LOWER(gs.ShopConcept) LIKE '%others%' THEN 'Others'
# MAGIC             ELSE gs.ShopConcept
# MAGIC         END                                                 AS ConceptsShopName,
# MAGIC         CASE
# MAGIC             WHEN LOWER(gs.ShopConcept) LIKE '%partner%' AND LOWER(gs.ShopConcept) LIKE '%bonjour%' THEN 'PARTNER & OWNED'
# MAGIC             WHEN LOWER(gs.ShopConcept) LIKE '%bonjour%' AND LOWER(gs.ShopConcept) LIKE '%other%' THEN 'DEALER-OWNED & OWNED'
# MAGIC             WHEN LOWER(gs.ShopConcept) LIKE '%bonjour%' THEN 'OWNED'
# MAGIC             WHEN LOWER(gs.ShopConcept) LIKE '%partner%' THEN 'PARTNER'
# MAGIC             WHEN LOWER(gs.ShopConcept) LIKE '%other%' THEN 'DEALER OWNED'
# MAGIC             ELSE gs.ShopConcept
# MAGIC         END                                                 AS ConceptsShopType,
# MAGIC         gs.ShopConceptContractType                          AS ConceptsShopContract,
# MAGIC         gs.ShopSize,
# MAGIC         CASE
# MAGIC             WHEN gs.FoodServiceConcept IN ('PARTNER', 'PARTNERS')
# MAGIC                 THEN gs.FoodServicePartnerName
# MAGIC
# MAGIC             WHEN lower(gs.FoodServiceConcept) LIKE '%partner%'
# MAGIC                 THEN concat(gs.FoodServiceConcept, gs.FoodServicePartnerName)
# MAGIC
# MAGIC             ELSE gs.FoodServiceConcept
# MAGIC         END                                              AS ConceptsFoodName,
# MAGIC         -- CASE
# MAGIC         --     WHEN gs.FoodServiceConcept IN ('PARTNER', 'PARTNERS') THEN gs.FoodServiceConcept
# MAGIC         --     WHEN LOWER(gs.FoodServiceConcept) LIKE '%partner%' THEN gs.FoodServiceConcept
# MAGIC         --     ELSE gs.FoodServiceConcept
# MAGIC         -- END                                                 AS ConceptsFoodName,
# MAGIC         CASE WHEN LOWER(gs.FoodServiceConcept) LIKE '%partner%' THEN 'PARTNER' ELSE 'OWNED' END AS ConceptsFoodType,
# MAGIC         gs.FoodServiceConceptContractType                   AS ConceptsFoodContract,
# MAGIC         gs.CarWashBrand                                     AS CarWashBrand,
# MAGIC         gs.CarWashConcept                                   AS ConceptsWash,
# MAGIC         gs.WashAccessories                                  AS ConceptWashAccessories,
# MAGIC         CASE
# MAGIC             WHEN gs.CarServiceConcept IS NOT NULL 
# MAGIC              AND UPPER(gs.CarServiceConcept) LIKE '%PARTNER%' 
# MAGIC             THEN gs.CarServicesPartnerName
# MAGIC             ELSE gs.CarServiceConcept
# MAGIC         END                                                 AS ConceptsBayServices,
# MAGIC         gs.ServicesConcept                                  AS ConceptsOtherServices,
# MAGIC         CAST(NULL AS STRING)                                AS SurfaceConceptsFood,
# MAGIC         CASE
# MAGIC             WHEN UPPER(gs.HotBeverageConcept) IN ('PARTNER', 'PARTNERS')
# MAGIC             THEN gs.HotBeverageConceptPartnerName
# MAGIC             WHEN LOWER(gs.HotBeverageConcept) LIKE '%partner%'
# MAGIC             THEN CONCAT(gs.HotBeverageConcept, gs.HotBeverageConceptPartnerName)
# MAGIC             ELSE gs.HotBeverageConcept
# MAGIC         END                                                AS ConceptsHotBeverages,
# MAGIC         CASE
# MAGIC             WHEN LOWER(gs.HotBeverageConcept) LIKE '%partner%' 
# MAGIC             THEN 'PARTNER'
# MAGIC             ELSE 'OWNED'
# MAGIC         END                                                AS ConceptsHotBeveragesType,
# MAGIC         'SDA'                                               AS data_source
# MAGIC     FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_sda gs
# MAGIC     LEFT JOIN poi_unified p ON p.location_id = gs.sapcode
# MAGIC ),
# MAGIC
# MAGIC codo_part AS (
# MAGIC     SELECT
# MAGIC         codo.code_implant                                   AS StationCode,
# MAGIC         'EOMC'                                              AS Zone,
# MAGIC         'France'                                            AS SubZone,
# MAGIC         'FR'                                                AS CountryCode,
# MAGIC         COALESCE(p.country, 'FR')                           AS Affiliate,
# MAGIC         p.region                                            AS RegionOrProvince,
# MAGIC         p.POI_Type                                          AS Poi_type,
# MAGIC         p.Point_of_sales_name                               AS StationName,
# MAGIC         p.Point_of_sales_name                               AS SARLName,
# MAGIC         p.mrn_status_name                                   AS StationStatus,
# MAGIC         codo.archestation                                   AS StationLocationType,
# MAGIC         'CODO'                                              AS ManagementMode,
# MAGIC         -- bbl.CD_DV                                           AS TerritoryManager,
# MAGIC         -- bbl.rCD_CVR                                         AS RegionManager,
# MAGIC         bbl.NM_DC                                           AS TerritoryManager,
# MAGIC         bbl.rNM_CVR                                        AS RegionManager,
# MAGIC         codo.shop_development_manager                       AS ShopDevelopmentManager,
# MAGIC         p.brand_name                                        AS Brand,
# MAGIC         p.city                                              AS City,
# MAGIC         p.zip_code                                          AS ZipCode,
# MAGIC         p.street_address                                    AS StreetAddress,
# MAGIC         p.latitude                                          AS Latitude,
# MAGIC         p.longitude                                         AS Longitude,
# MAGIC         p.mobile                                            AS Telephone,
# MAGIC         p.mail                                              AS Mail,
# MAGIC         p.opening_hours                                     AS OpeningHours,
# MAGIC         CAST(COALESCE(TRY_CAST(codo.nbre_parking_vl AS BIGINT),0)+COALESCE(TRY_CAST(codo.nbre_parking_pl AS BIGINT),0)+COALESCE(TRY_CAST(codo.nbre_parking_pmr AS BIGINT),0) AS STRING) AS ParkingPlaces,
# MAGIC         codo.nbre_parking_vl                                AS ParkingVL,
# MAGIC         codo.nbre_parking_pl                                AS ParkingPL,
# MAGIC         codo.nbre_parking_pmr                               AS ParkingPMR,
# MAGIC         CAST(COALESCE(TRY_CAST(codo.nbre_de_baies_avec_activite_commerciale AS BIGINT), 0) AS STRING) AS BayPlaces,
# MAGIC         codo.alcool_au_frais_2_portes                       AS DoubleEntrance,
# MAGIC         CAST(NULL AS STRING)                                AS PricingModelSFS,
# MAGIC         NULLIF(codo.design_boutique, '#N/A')                AS StoreType,
# MAGIC         NULLIF(codo.corner_la_poste, '#N/A')                AS Corner,
# MAGIC         NULLIF(codo.type_de_distribution_source__sites_actifs, '#N/A') AS MultiEnergies,
# MAGIC         NULLIF(CONCAT_WS(', ', CASE WHEN UPPER(TRIM(codo.carrefour_express)) = 'NON' OR codo.carrefour_express IS NULL THEN NULL WHEN UPPER(TRIM(codo.carrefour_express)) = 'OUI' THEN 'Carrefour Express' ELSE codo.carrefour_express END, CASE WHEN UPPER(TRIM(codo.shop_by_casino)) = 'NON' OR codo.shop_by_casino IS NULL THEN NULL WHEN UPPER(TRIM(codo.shop_by_casino)) = 'OUI' THEN 'Shop by Casino' ELSE codo.shop_by_casino END, CASE WHEN UPPER(TRIM(codo.bonjour_market)) = 'NON' OR codo.bonjour_market IS NULL THEN NULL WHEN UPPER(TRIM(codo.bonjour_market)) = 'OUI' THEN 'Bonjour Market' ELSE codo.bonjour_market END, CASE WHEN UPPER(TRIM(codo.autre_proximite)) = 'NON' OR codo.autre_proximite IS NULL THEN NULL WHEN UPPER(TRIM(codo.autre_proximite)) = 'OUI' THEN 'Autre Proximite' ELSE codo.autre_proximite END), '') AS ConceptsShopName,
# MAGIC         CASE WHEN UPPER(TRIM(codo.bonjour_market)) = 'OUI' THEN 'OWNED' ELSE 'PARTNER' END AS ConceptsShopType,
# MAGIC         CAST(NULL AS STRING)                                AS ConceptsShopContract,
# MAGIC         CAST(codo.m2_boutique AS STRING)                    AS ShopSize,
# MAGIC         NULLIF(CONCAT_WS(', ', CASE WHEN UPPER(TRIM(codo.cuit_sur_place)) = 'NON' OR codo.cuit_sur_place IS NULL THEN NULL WHEN UPPER(TRIM(codo.cuit_sur_place)) = 'OUI' THEN 'Cuit sur Place' ELSE codo.cuit_sur_place END, CASE WHEN UPPER(TRIM(codo.cafe_bonjour_sale__sucre)) = 'NON' OR codo.cafe_bonjour_sale__sucre IS NULL THEN NULL WHEN UPPER(TRIM(codo.cafe_bonjour_sale__sucre)) = 'OUI' THEN 'Cafe Bonjour Sale Sucre' ELSE codo.cafe_bonjour_sale__sucre END, CASE WHEN UPPER(TRIM(codo.cafe_bonjour_100_sucre)) = 'NON' OR codo.cafe_bonjour_100_sucre IS NULL THEN NULL WHEN UPPER(TRIM(codo.cafe_bonjour_100_sucre)) = 'OUI' THEN 'Cafe Bonjour 100% Sucre' ELSE codo.cafe_bonjour_100_sucre END, CASE WHEN UPPER(TRIM(codo.la_croissanterie_sale__sucre)) = 'NON' OR codo.la_croissanterie_sale__sucre IS NULL THEN NULL WHEN UPPER(TRIM(codo.la_croissanterie_sale__sucre)) = 'OUI' THEN 'La Croissanterie' ELSE codo.la_croissanterie_sale__sucre END, CASE WHEN UPPER(TRIM(codo.lc_lunch_grill_sale__sucre__viande)) = 'NON' OR codo.lc_lunch_grill_sale__sucre__viande IS NULL THEN NULL WHEN UPPER(TRIM(codo.lc_lunch_grill_sale__sucre__viande)) = 'OUI' THEN 'LC Lunch Grill' ELSE codo.lc_lunch_grill_sale__sucre__viande END, CASE WHEN UPPER(TRIM(codo.lc_au_pain_chaud_sucre)) = 'NON' OR codo.lc_au_pain_chaud_sucre IS NULL THEN NULL WHEN UPPER(TRIM(codo.lc_au_pain_chaud_sucre)) = 'OUI' THEN 'LC Au Pain Chaud' ELSE codo.lc_au_pain_chaud_sucre END, CASE WHEN UPPER(TRIM(codo.nespresso)) = 'NON' OR codo.nespresso IS NULL THEN NULL WHEN UPPER(TRIM(codo.nespresso)) = 'OUI' THEN 'Nespresso' ELSE codo.nespresso END, CASE WHEN UPPER(TRIM(codo.stratto)) = 'NON' OR codo.stratto IS NULL THEN NULL WHEN UPPER(TRIM(codo.stratto)) = 'OUI' THEN 'Stratto' ELSE codo.stratto END, CASE WHEN UPPER(TRIM(codo.my_pie)) = 'NON' OR codo.my_pie IS NULL THEN NULL WHEN UPPER(TRIM(codo.my_pie)) = 'OUI' THEN 'My Pie' ELSE codo.my_pie END), '') AS ConceptsFoodName,
# MAGIC         CASE WHEN UPPER(TRIM(codo.cafe_bonjour_sale__sucre)) = 'OUI' OR UPPER(TRIM(codo.cafe_bonjour_100_sucre)) = 'OUI' THEN 'OWNED' ELSE 'PARTNER' END AS ConceptsFoodType,
# MAGIC         CAST(NULL AS STRING)                                AS ConceptsFoodContract,
# MAGIC         'TotalEnergies Wash'                                AS CarWashBrand,
# MAGIC         p.ConceptsWash,
# MAGIC         p.ConceptWashAccessories,
# MAGIC         NULLIF(CONCAT_WS(', ', CASE WHEN UPPER(TRIM(codo.carglass)) = 'NON' OR codo.carglass IS NULL THEN NULL WHEN UPPER(TRIM(codo.carglass)) = 'OUI' THEN 'Carglass' ELSE codo.carglass END, CASE WHEN UPPER(TRIM(codo.speedy)) = 'NON' OR codo.speedy IS NULL THEN NULL WHEN UPPER(TRIM(codo.speedy)) = 'OUI' THEN 'Speedy' ELSE codo.speedy END, CASE WHEN UPPER(TRIM(codo.speedy_compact)) = 'NON' OR codo.speedy_compact IS NULL THEN NULL WHEN UPPER(TRIM(codo.speedy_compact)) = 'OUI' THEN 'Speedy Compact' ELSE codo.speedy_compact END, CASE WHEN UPPER(TRIM(codo.baie_blanche)) = 'NON' OR codo.baie_blanche IS NULL THEN NULL WHEN UPPER(TRIM(codo.baie_blanche)) = 'OUI' THEN 'BAIE Blanche' ELSE codo.baie_blanche END, CASE WHEN UPPER(TRIM(codo.doc_biker)) = 'NON' OR codo.doc_biker IS NULL THEN NULL WHEN UPPER(TRIM(codo.doc_biker)) = 'OUI' THEN 'Doc Biker' ELSE codo.doc_biker END), '') AS ConceptsBayServices,
# MAGIC         NULLIF(CONCAT_WS(', ', CASE WHEN UPPER(TRIM(codo.fdj)) = 'NON' OR codo.fdj IS NULL THEN NULL WHEN UPPER(TRIM(codo.fdj)) = 'OUI' THEN 'FDJ' ELSE codo.fdj END, CASE WHEN UPPER(TRIM(codo.pmu)) = 'NON' OR codo.pmu IS NULL THEN NULL WHEN UPPER(TRIM(codo.pmu)) = 'OUI' THEN 'PMU' ELSE codo.pmu END, CASE WHEN UPPER(TRIM(codo.ventes_de_cigarettes_2025_2026)) IN ('NON', 'PAS DE VENTES DE CIGARETTES') OR codo.ventes_de_cigarettes_2025_2026 IS NULL THEN NULL WHEN UPPER(TRIM(codo.ventes_de_cigarettes_2025_2026)) = 'OUI' THEN 'Ventes de Cigarettes' ELSE codo.ventes_de_cigarettes_2025_2026 END, CASE WHEN UPPER(TRIM(codo.caves_a_vin)) = 'NON' OR codo.caves_a_vin IS NULL THEN NULL WHEN UPPER(TRIM(codo.caves_a_vin)) = 'OUI' THEN 'Caves a Vin' ELSE codo.caves_a_vin END, CASE WHEN UPPER(TRIM(codo.caves_a_biere)) = 'NON' OR codo.caves_a_biere IS NULL THEN NULL WHEN UPPER(TRIM(codo.caves_a_biere)) = 'OUI' THEN 'Caves a Biere' ELSE codo.caves_a_biere END, CASE WHEN UPPER(TRIM(codo.alcool_au_frais_2_portes)) = 'NON' OR codo.alcool_au_frais_2_portes IS NULL THEN NULL WHEN UPPER(TRIM(codo.alcool_au_frais_2_portes)) = 'OUI' THEN 'Alcool au Frais 2 Portes' ELSE codo.alcool_au_frais_2_portes END, CASE WHEN UPPER(TRIM(codo.location_voiture)) = 'NON' OR codo.location_voiture IS NULL THEN NULL WHEN UPPER(TRIM(codo.location_voiture)) = 'OUI' THEN 'Location Voiture' ELSE codo.location_voiture END, CASE WHEN UPPER(TRIM(codo.kit_velo)) = 'NON' OR codo.kit_velo IS NULL THEN NULL WHEN UPPER(TRIM(codo.kit_velo)) = 'OUI' THEN 'Kit Velo' ELSE codo.kit_velo END, CASE WHEN UPPER(TRIM(codo.carte_grise)) = 'NON' OR codo.carte_grise IS NULL THEN NULL WHEN UPPER(TRIM(codo.carte_grise)) = 'OUI' THEN 'Carte Grise' ELSE codo.carte_grise END, CASE WHEN UPPER(TRIM(codo.vignette_suisse)) = 'NON' OR codo.vignette_suisse IS NULL THEN NULL WHEN UPPER(TRIM(codo.vignette_suisse)) = 'OUI' THEN 'Vignette Suisse' ELSE codo.vignette_suisse END, CASE WHEN UPPER(TRIM(codo.coden_go)) = 'NON' OR codo.coden_go IS NULL THEN NULL WHEN UPPER(TRIM(codo.coden_go)) = 'OUI' THEN 'Code N Go' ELSE codo.coden_go END, CASE WHEN UPPER(TRIM(codo.tgtg)) = 'NON' OR codo.tgtg IS NULL THEN NULL WHEN UPPER(TRIM(codo.tgtg)) = 'OUI' THEN 'TGTG' ELSE codo.tgtg END, CASE WHEN UPPER(TRIM(codo.ubereat)) = 'NON' OR codo.ubereat IS NULL THEN NULL WHEN UPPER(TRIM(codo.ubereat)) = 'OUI' THEN 'UberEat' ELSE codo.ubereat END, CASE WHEN UPPER(TRIM(codo.da_laverie)) = 'NON' OR codo.da_laverie IS NULL THEN NULL WHEN UPPER(TRIM(codo.da_laverie)) = 'OUI' THEN 'DA Laverie' ELSE codo.da_laverie END, CASE WHEN UPPER(TRIM(codo.da_alimentaire)) = 'NON' OR codo.da_alimentaire IS NULL THEN NULL WHEN UPPER(TRIM(codo.da_alimentaire)) = 'OUI' THEN 'DA Alimentaire' ELSE codo.da_alimentaire END, CASE WHEN UPPER(TRIM(codo.autres_da)) = 'NON' OR codo.autres_da IS NULL THEN NULL WHEN UPPER(TRIM(codo.autres_da)) = 'OUI' THEN 'Autres DA' ELSE codo.autres_da END, CASE WHEN UPPER(TRIM(codo.amazon_lockers)) = 'NON' OR codo.amazon_lockers IS NULL THEN NULL WHEN UPPER(TRIM(codo.amazon_lockers)) = 'OUI' THEN 'Amazon Lockers' ELSE codo.amazon_lockers END, CASE WHEN UPPER(TRIM(codo.lockers_vinted)) = 'NON' OR codo.lockers_vinted IS NULL THEN NULL WHEN UPPER(TRIM(codo.lockers_vinted)) = 'OUI' THEN 'Lockers Vinted' ELSE codo.lockers_vinted END, CASE WHEN UPPER(TRIM(codo.autre_futur_locker)) = 'NON' OR codo.autre_futur_locker IS NULL THEN NULL WHEN UPPER(TRIM(codo.autre_futur_locker)) = 'OUI' THEN 'Autre Futur Locker' ELSE codo.autre_futur_locker END, CASE WHEN UPPER(TRIM(codo.autre_futur_locker_2)) = 'NON' OR codo.autre_futur_locker_2 IS NULL THEN NULL WHEN UPPER(TRIM(codo.autre_futur_locker_2)) = 'OUI' THEN 'Autre Futur Locker 2' ELSE codo.autre_futur_locker_2 END, CASE WHEN UPPER(TRIM(codo.corner_la_poste)) = 'NON' OR codo.corner_la_poste IS NULL THEN NULL WHEN UPPER(TRIM(codo.corner_la_poste)) = 'OUI' THEN 'Corner La Poste' ELSE codo.corner_la_poste END, CASE WHEN UPPER(TRIM(codo.pick_up)) = 'NON' OR codo.pick_up IS NULL THEN NULL WHEN UPPER(TRIM(codo.pick_up)) = 'OUI' THEN 'Pick Up' ELSE codo.pick_up END, CASE WHEN UPPER(TRIM(codo.mondial_relay)) = 'NON' OR codo.mondial_relay IS NULL THEN NULL WHEN UPPER(TRIM(codo.mondial_relay)) = 'OUI' THEN 'Mondial Relay' ELSE codo.mondial_relay END, CASE WHEN UPPER(TRIM(codo.relais_colis)) = 'NON' OR codo.relais_colis IS NULL THEN NULL WHEN UPPER(TRIM(codo.relais_colis)) = 'OUI' THEN 'Relais Colis' ELSE codo.relais_colis END, CASE WHEN UPPER(TRIM(codo.autre_activite_colis)) = 'NON' OR codo.autre_activite_colis IS NULL THEN NULL WHEN UPPER(TRIM(codo.autre_activite_colis)) = 'OUI' THEN 'Autre Activite Colis' ELSE codo.autre_activite_colis END, CASE WHEN UPPER(TRIM(codo.petite_machine_a_jus_dorange)) = 'NON' OR codo.petite_machine_a_jus_dorange IS NULL THEN NULL WHEN UPPER(TRIM(codo.petite_machine_a_jus_dorange)) = 'OUI' THEN 'Petite Machine Jus Orange' ELSE codo.petite_machine_a_jus_dorange END, CASE WHEN UPPER(TRIM(codo.grande_machine_a_jus_dorange)) = 'NON' OR codo.grande_machine_a_jus_dorange IS NULL THEN NULL WHEN UPPER(TRIM(codo.grande_machine_a_jus_dorange)) = 'OUI' THEN 'Grande Machine Jus Orange' ELSE codo.grande_machine_a_jus_dorange END, CASE WHEN UPPER(TRIM(codo.nbre_racks_butagaz)) = 'NON' OR codo.nbre_racks_butagaz IS NULL THEN NULL WHEN UPPER(TRIM(codo.nbre_racks_butagaz)) = 'OUI' THEN 'Racks Butagaz' ELSE codo.nbre_racks_butagaz END, CASE WHEN UPPER(TRIM(codo.nbre_racks_antargaz)) = 'NON' OR codo.nbre_racks_antargaz IS NULL THEN NULL WHEN UPPER(TRIM(codo.nbre_racks_antargaz)) = 'OUI' THEN 'Racks Antargaz' ELSE codo.nbre_racks_antargaz END, CASE WHEN UPPER(TRIM(codo.nbre_racks_primagaz)) = 'NON' OR codo.nbre_racks_primagaz IS NULL THEN NULL WHEN UPPER(TRIM(codo.nbre_racks_primagaz)) = 'OUI' THEN 'Racks Primagaz' ELSE codo.nbre_racks_primagaz END), '') AS ConceptsOtherServices,
# MAGIC         CAST(codo.m2_concept AS STRING)                     AS SurfaceConceptsFood,
# MAGIC         NULLIF(CONCAT_WS(', ', CASE WHEN codo.nbre_lot_1 > 0 THEN CONCAT('Lot 1: ', codo.nbre_lot_1) END, CASE WHEN codo.nbre_lot_4 > 0 THEN CONCAT('Lot 4: ', codo.nbre_lot_4) END, CASE WHEN codo.nbre_lot_5_talia > 0 THEN CONCAT('Lot 5 Talia: ', codo.nbre_lot_5_talia) END, CASE WHEN codo.nbre_lot_5_lavazza_blue > 0 THEN CONCAT('Lot 5 Lavazza Blue: ', codo.nbre_lot_5_lavazza_blue) END), '') AS ConceptsHotBeverages,
# MAGIC         CASE WHEN UPPER(TRIM(codo.cafe_bonjour_sale__sucre)) = 'OUI' OR UPPER(TRIM(codo.cafe_bonjour_100_sucre)) = 'OUI' THEN 'OWNED' ELSE 'PARTNER' END AS ConceptsHotBeveragesType,
# MAGIC         'CODO'                                              AS data_source
# MAGIC     FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_codo codo
# MAGIC     LEFT JOIN bbl_dedup bbl ON UPPER(TRIM(codo.code_implant)) = UPPER(TRIM(bbl.CD_STATIONSAP)) AND bbl.rn = 1
# MAGIC     LEFT JOIN poi_unified p ON UPPER(TRIM(codo.code_implant)) = UPPER(TRIM(p.location_id))
# MAGIC     WHERE codo.code_implant IS NOT NULL AND TRIM(codo.code_implant) != ''
# MAGIC ),
# MAGIC
# MAGIC coco_data AS (
# MAGIC     SELECT
# MAGIC         coco.StationCode                                    AS StationCode,
# MAGIC         'EOMC'                                              AS Zone,
# MAGIC         'France'                                            AS SubZone,
# MAGIC         'FR'                                                AS CountryCode,
# MAGIC         COALESCE(p.country, 'FR')                           AS Affiliate,
# MAGIC         p.region                                            AS RegionOrProvince,
# MAGIC         p.POI_Type                                          AS Poi_type,
# MAGIC         p.Point_of_sales_name                               AS StationName,
# MAGIC         p.Point_of_sales_name                               AS SARLName,
# MAGIC         p.mrn_status_name                                   AS StationStatus,
# MAGIC         coco.StationLocationType                            AS StationLocationType,
# MAGIC         'COCO'                                              AS ManagementMode,
# MAGIC         -- bbl.CD_DV                                           AS TerritoryManager,
# MAGIC         -- bbl.rCD_CVR                                         AS RegionManager,
# MAGIC         bbl.NM_DC                                           AS TerritoryManager,
# MAGIC         bbl.rNM_CVR                                        AS RegionManager,
# MAGIC         coco.ShopDevelopmentManager                         AS ShopDevelopmentManager,
# MAGIC         p.brand_name                                        AS Brand,
# MAGIC         p.city                                              AS City,
# MAGIC         p.zip_code                                          AS ZipCode,
# MAGIC         p.street_address                                    AS StreetAddress,
# MAGIC         p.latitude                                          AS Latitude,
# MAGIC         p.longitude                                         AS Longitude,
# MAGIC         p.mobile                                            AS Telephone,
# MAGIC         p.mail                                              AS Mail,
# MAGIC         p.opening_hours                                     AS OpeningHours,
# MAGIC         CAST(COALESCE(TRY_CAST(coco.ParkingVL AS BIGINT),0)+COALESCE(TRY_CAST(coco.ParkingPL AS BIGINT),0)+COALESCE(TRY_CAST(coco.ParkingPMR AS BIGINT),0) AS STRING) AS TotalParkingPlaces,
# MAGIC         coco.ParkingVL                                      AS ParkingVL,
# MAGIC         coco.ParkingPL                                      AS ParkingPL,
# MAGIC         coco.ParkingPMR                                     AS ParkingPMR,
# MAGIC         coco.BayPlaces                                      AS BayPlaces,
# MAGIC         CAST(coco.DoubleEntrance AS STRING)                 AS DoubleEntrance,
# MAGIC         coco.PricingModelSFS                                AS PricingModelSFS,
# MAGIC         coco.StoreType                                      AS StoreType,
# MAGIC         NULLIF(CONCAT_WS(', ', coco.Corner), '')            AS Corner,
# MAGIC         coco.MultiEnergies                                  AS MultiEnergies,
# MAGIC         coco.ConceptsShopName                               AS ConceptsShopName,
# MAGIC         coco.ConceptsShopType                               AS ConceptsShopType,
# MAGIC         coco.ConceptsShopContract                           AS ConceptsShopContract,
# MAGIC         coco.ShopSize                                       AS ShopSize,
# MAGIC         NULLIF(CONCAT_WS(', ', coco.ConceptsFoodName), '')  AS ConceptsFoodName,
# MAGIC         coco.ConceptsFoodType                               AS ConceptsFoodType,
# MAGIC         coco.ConceptsFoodContract                           AS ConceptsFoodContract,
# MAGIC         coco.CarWashBrand                                   AS CarWashBrand,
# MAGIC         p.ConceptsWash                                      AS ConceptsWash,
# MAGIC         p.ConceptWashAccessories                            AS ConceptWashAccessories,
# MAGIC         coco.ConceptsBayServices                            AS ConceptsBayServices,
# MAGIC         NULLIF(CONCAT_WS(', ', coco.ConceptsOtherServices), '') AS ConceptsOtherServices,
# MAGIC         coco.SurfaceConceptsFood                            AS SurfaceConceptsFood,
# MAGIC         coco.ConceptsHotBeverages                           AS ConceptsHotBeverages,
# MAGIC         coco.ConceptsHotBeveragesType                       AS ConceptsHotBeveragesType,
# MAGIC         'COCO'                                              AS data_source
# MAGIC     FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.global_dim_station_attribute_coco coco
# MAGIC     LEFT JOIN bbl_dedup bbl ON UPPER(TRIM(coco.StationCode)) = UPPER(TRIM(bbl.CD_STATIONSAP)) AND bbl.rn = 1
# MAGIC     LEFT JOIN poi_unified p ON UPPER(TRIM(coco.StationCode)) = UPPER(TRIM(p.location_id))
# MAGIC ),
# MAGIC
# MAGIC combined AS (
# MAGIC     SELECT * FROM stationdata_part
# MAGIC     UNION ALL
# MAGIC     SELECT * FROM codo_part
# MAGIC     UNION ALL
# MAGIC     SELECT * FROM coco_data
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     c.StationCode,
# MAGIC     MAX(c.Zone) AS Zone,
# MAGIC     MAX(c.SubZone) AS SubZone,
# MAGIC     MAX(c.CountryCode) AS CountryCode,
# MAGIC     COALESCE(MAX(cm.country_name), MAX(c.Affiliate)) AS Affiliate,
# MAGIC     MAX(c.RegionOrProvince) AS RegionOrProvince,
# MAGIC     c.Poi_type AS Poi_type,
# MAGIC     -- NULLIF(CONCAT_WS(', ', COLLECT_SET(c.Poi_type)), '') AS Poi_type,
# MAGIC     MAX(c.StationName) AS StationName,
# MAGIC     MAX(c.StationStatus) AS StationStatus,
# MAGIC     MAX(c.StationLocationType) AS StationLocationType,
# MAGIC     MAX(c.ManagementMode) AS ManagementMode,
# MAGIC     MAX(c.TerritoryManager) AS TerritoryManager,
# MAGIC     MAX(c.RegionManager) AS RegionManager,
# MAGIC     MAX(c.ShopDevelopmentManager) AS ShopDevelopmentManager,
# MAGIC     MAX(c.Brand) AS Brand,
# MAGIC     MAX(c.City) AS City,
# MAGIC     MAX(c.ZipCode) AS ZipCode,
# MAGIC     MAX(c.StreetAddress) AS StreetAddress,
# MAGIC     MAX(c.Latitude) AS Latitude,
# MAGIC     MAX(c.Longitude) AS Longitude,
# MAGIC     MAX(c.Telephone) AS Telephone,
# MAGIC     MAX(c.Mail) AS Mail,
# MAGIC     MAX(c.OpeningHours) AS OpeningHours,
# MAGIC     MAX(c.ParkingPlaces) AS ParkingPlaces,
# MAGIC     MAX(c.ParkingVL) AS ParkingVL,
# MAGIC     MAX(c.ParkingPL) AS ParkingPL,
# MAGIC     MAX(c.ParkingPMR) AS ParkingPMR,
# MAGIC     MAX(c.BayPlaces) AS BayPlaces,
# MAGIC     MAX(c.DoubleEntrance) AS DoubleEntrance,
# MAGIC     MAX(c.PricingModelSFS) AS PricingModelSFS,
# MAGIC     MAX(c.StoreType) AS StoreType,
# MAGIC     MAX(c.Corner) AS Corner,
# MAGIC     NULLIF(CONCAT_WS(', ', COLLECT_SET(c.MultiEnergies)), '') AS MultiEnergies,
# MAGIC     NULLIF(CONCAT_WS(', ', COLLECT_SET(c.ConceptsShopName)), '') AS ConceptsShopName,
# MAGIC     NULLIF(CONCAT_WS(', ', COLLECT_SET(c.ConceptsShopType)), '') AS ConceptsShopType,
# MAGIC     MAX(c.ConceptsShopContract) AS ConceptsShopContract,
# MAGIC     MAX(c.ShopSize) AS ShopSize,
# MAGIC     NULLIF(CONCAT_WS(', ', COLLECT_SET(c.ConceptsFoodName)), '') AS ConceptsFoodName,
# MAGIC     NULLIF(CONCAT_WS(', ', COLLECT_SET(c.ConceptsFoodType)), '') AS ConceptsFoodType,
# MAGIC     MAX(c.ConceptsFoodContract) AS ConceptsFoodContract,
# MAGIC     MAX(c.CarWashBrand) AS CarWashBrand,
# MAGIC     NULLIF(CONCAT_WS(', ', COLLECT_SET(c.ConceptsWash)), '') AS ConceptsWash,
# MAGIC     NULLIF(CONCAT_WS(', ', COLLECT_SET(c.ConceptWashAccessories)), '') AS ConceptWashAccessories,
# MAGIC     NULLIF(CONCAT_WS(', ', COLLECT_SET(c.ConceptsBayServices)), '') AS ConceptsBayServices,
# MAGIC     NULLIF(CONCAT_WS(', ', COLLECT_SET(c.ConceptsOtherServices)), '') AS ConceptsOtherServices,
# MAGIC     MAX(c.SurfaceConceptsFood) AS SurfaceConceptsFood,
# MAGIC     NULLIF(CONCAT_WS(', ', COLLECT_SET(c.ConceptsHotBeverages)), '') AS ConceptsHotBeverages,
# MAGIC     NULLIF(CONCAT_WS(', ', COLLECT_SET(c.ConceptsHotBeveragesType)), '') AS ConceptsHotBeveragesType,
# MAGIC     MAX(c.data_source) AS data_source
# MAGIC FROM combined c
# MAGIC LEFT JOIN country_map cm ON cm.code = c.CountryCode
# MAGIC GROUP BY c.StationCode, c.Poi_type ;