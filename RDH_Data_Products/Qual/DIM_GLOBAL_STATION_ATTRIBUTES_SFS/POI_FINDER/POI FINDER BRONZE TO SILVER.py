# Databricks notebook source
# DBTITLE 1,drop table
# MAGIC %sql
# MAGIC drop table if exists new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder;
# MAGIC

# COMMAND ----------

# DBTITLE 1,create silver
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder (
# MAGIC      id STRING,
# MAGIC      country STRING,
# MAGIC      region STRING,
# MAGIC      location_id STRING,
# MAGIC      Point_of_sales_name STRING,
# MAGIC      contractual_name STRING,
# MAGIC      SS_Status_Code STRING,
# MAGIC      business_model STRING,
# MAGIC      brand_name STRING,
# MAGIC      city STRING,
# MAGIC      zip_code STRING,
# MAGIC      street_address STRING,
# MAGIC      latitude STRING,
# MAGIC      longitude STRING,
# MAGIC      mobile STRING,
# MAGIC      mail STRING,
# MAGIC      POI_Type STRING,
# MAGIC      mrn_status_code STRING,
# MAGIC      mrn_status_name STRING,
# MAGIC      product_category_code STRING,
# MAGIC      product_sub_category_code STRING,
# MAGIC      product_category_label STRING,
# MAGIC      product_sub_category_label STRING,
# MAGIC      opening_hours STRING,
# MAGIC      update_date TIMESTAMP
# MAGIC  );

# COMMAND ----------

# DBTITLE 1,latest merge silver
# MAGIC %sql
# MAGIC MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder AS target
# MAGIC USING (
# MAGIC
# MAGIC     WITH opening_hours_agg AS (
# MAGIC         SELECT
# MAGIC             location_id,
# MAGIC             type,
# MAGIC             to_json(
# MAGIC                 transform(
# MAGIC                     array_sort(
# MAGIC                         collect_list(
# MAGIC                             named_struct(
# MAGIC                                 'day_order', day_order,
# MAGIC                                 'day', day_of_week,
# MAGIC                                 'opensAt', opens_at,
# MAGIC                                 'closesAt', closes_at
# MAGIC                             )
# MAGIC                         )
# MAGIC                     ),
# MAGIC                     x -> named_struct('day', x.day, 'opensAt', x.opensAt, 'closesAt', x.closesAt)
# MAGIC                 )
# MAGIC             ) AS OpeningHours
# MAGIC         FROM (
# MAGIC             SELECT DISTINCT
# MAGIC                 location_id,
# MAGIC                 type,
# MAGIC                 business_opening_hours_periods_opening_hours_day_of_week AS day_of_week,
# MAGIC                 business_opening_hours_periods_opening_hours_slots_opens_at AS opens_at,
# MAGIC                 business_opening_hours_periods_opening_hours_slots_closes_at AS closes_at,
# MAGIC                 CASE UPPER(business_opening_hours_periods_opening_hours_day_of_week)
# MAGIC                     WHEN 'MONDAY' THEN 1
# MAGIC                     WHEN 'TUESDAY' THEN 2
# MAGIC                     WHEN 'WEDNESDAY' THEN 3
# MAGIC                     WHEN 'THURSDAY' THEN 4
# MAGIC                     WHEN 'FRIDAY' THEN 5
# MAGIC                     WHEN 'SATURDAY' THEN 6
# MAGIC                     WHEN 'SUNDAY' THEN 7
# MAGIC                     ELSE 8
# MAGIC                 END AS day_order
# MAGIC             FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.point_of_interest
# MAGIC             WHERE business_opening_hours_periods_opening_hours_slots_opens_at IS NOT NULL
# MAGIC         )
# MAGIC         GROUP BY location_id, type
# MAGIC     ),
# MAGIC
# MAGIC     base_ranked AS (
# MAGIC         SELECT
# MAGIC             f.id,
# MAGIC             CASE 
# MAGIC                 WHEN f.country IS NULL OR f.country = '' 
# MAGIC                 THEN SUBSTRING(f.location_id, 1, 2)
# MAGIC                 ELSE f.country
# MAGIC             END AS country,
# MAGIC             f.region,
# MAGIC             f.location_id,
# MAGIC             f.contractual_name AS Point_of_sales_name,
# MAGIC             f.contractual_name,
# MAGIC             f.current_business_opening_status_code AS SS_Status_Code,
# MAGIC             f.business_model_name AS business_model,
# MAGIC             f.brand_name,
# MAGIC             f.city,
# MAGIC             f.zip_code,
# MAGIC             f.street_address,
# MAGIC             f.latitude,
# MAGIC             f.longitude,
# MAGIC             f.mobile,
# MAGIC             f.mail,
# MAGIC             f.type AS POI_Type,
# MAGIC             f.mrn_status_code,
# MAGIC             f.mrn_status_name,
# MAGIC             p.category_code AS product_category_code,
# MAGIC             p.sub_category_code AS product_sub_category_code,
# MAGIC             p.category_label AS product_category_label,
# MAGIC             p.sub_category_label AS product_sub_category_label,
# MAGIC             ROW_NUMBER() OVER (
# MAGIC                 PARTITION BY f.location_id, f.type
# MAGIC                 ORDER BY CAST(f.last_updated_date AS TIMESTAMP) DESC
# MAGIC             ) AS rn
# MAGIC         FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.point_of_interest f
# MAGIC         LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__bronze.poi_products p
# MAGIC             ON f.associated_products_product_id = p.id
# MAGIC     )
# MAGIC
# MAGIC     SELECT 
# MAGIC         b.id,
# MAGIC         b.country,
# MAGIC         b.region,
# MAGIC         b.location_id,
# MAGIC         b.Point_of_sales_name,
# MAGIC         b.contractual_name,
# MAGIC         b.SS_Status_Code,
# MAGIC         b.business_model,
# MAGIC         b.brand_name,
# MAGIC         b.city,
# MAGIC         b.zip_code,
# MAGIC         b.street_address,
# MAGIC         b.latitude,
# MAGIC         b.longitude,
# MAGIC         b.mobile,
# MAGIC         b.mail,
# MAGIC         b.POI_Type,
# MAGIC         b.mrn_status_code,
# MAGIC         b.mrn_status_name,
# MAGIC         b.product_category_code,
# MAGIC         b.product_sub_category_code,
# MAGIC         b.product_category_label,
# MAGIC         b.product_sub_category_label,
# MAGIC         oh.OpeningHours AS opening_hours
# MAGIC     FROM base_ranked b
# MAGIC     LEFT JOIN opening_hours_agg oh 
# MAGIC         ON b.location_id = oh.location_id 
# MAGIC         AND b.POI_Type = oh.type
# MAGIC     WHERE b.rn = 1
# MAGIC
# MAGIC ) AS source
# MAGIC
# MAGIC ON target.location_id = source.location_id
# MAGIC AND target.POI_Type = source.POI_Type
# MAGIC
# MAGIC
# MAGIC WHEN MATCHED THEN 
# MAGIC UPDATE SET
# MAGIC     target.id = source.id,
# MAGIC     target.country = source.country,
# MAGIC     target.region = source.region,
# MAGIC     target.location_id = source.location_id,
# MAGIC     target.Point_of_sales_name = source.Point_of_sales_name,
# MAGIC     target.contractual_name = source.contractual_name,
# MAGIC     target.SS_Status_Code = source.SS_Status_Code,
# MAGIC     target.business_model = source.business_model,
# MAGIC     target.brand_name = source.brand_name,
# MAGIC     target.city = source.city,
# MAGIC     target.zip_code = source.zip_code,
# MAGIC     target.street_address = source.street_address,
# MAGIC     target.latitude = source.latitude,
# MAGIC     target.longitude = source.longitude,
# MAGIC     target.mobile = source.mobile,
# MAGIC     target.mail = source.mail,
# MAGIC     target.POI_Type = source.POI_Type,
# MAGIC     target.mrn_status_code = source.mrn_status_code,
# MAGIC     target.mrn_status_name = source.mrn_status_name,
# MAGIC     target.product_category_code = source.product_category_code,
# MAGIC     target.product_sub_category_code = source.product_sub_category_code,
# MAGIC     target.product_category_label = source.product_category_label,
# MAGIC     target.product_sub_category_label = source.product_sub_category_label,
# MAGIC     target.opening_hours = source.opening_hours,
# MAGIC     target.update_date = current_timestamp()
# MAGIC
# MAGIC
# MAGIC WHEN NOT MATCHED THEN 
# MAGIC INSERT (
# MAGIC     id,
# MAGIC     country,
# MAGIC     region,
# MAGIC     location_id,
# MAGIC     Point_of_sales_name,
# MAGIC     contractual_name,
# MAGIC     SS_Status_Code,
# MAGIC     business_model,
# MAGIC     brand_name,
# MAGIC     city,
# MAGIC     zip_code,
# MAGIC     street_address,
# MAGIC     latitude,
# MAGIC     longitude,
# MAGIC     mobile,
# MAGIC     mail,
# MAGIC     POI_Type,
# MAGIC     mrn_status_code,
# MAGIC     mrn_status_name,
# MAGIC     product_category_code,
# MAGIC     product_sub_category_code,
# MAGIC     product_category_label,
# MAGIC     product_sub_category_label,
# MAGIC     opening_hours,
# MAGIC     update_date
# MAGIC )
# MAGIC VALUES (
# MAGIC     source.id,
# MAGIC     source.country,
# MAGIC     source.region,
# MAGIC     source.location_id,
# MAGIC     source.Point_of_sales_name,
# MAGIC     source.contractual_name,
# MAGIC     source.SS_Status_Code,
# MAGIC     source.business_model,
# MAGIC     source.brand_name,
# MAGIC     source.city,
# MAGIC     source.zip_code,
# MAGIC     source.street_address,
# MAGIC     source.latitude,
# MAGIC     source.longitude,
# MAGIC     source.mobile,
# MAGIC     source.mail,
# MAGIC     source.POI_Type,
# MAGIC     source.mrn_status_code,
# MAGIC     source.mrn_status_name,
# MAGIC     source.product_category_code,
# MAGIC     source.product_sub_category_code,
# MAGIC     source.product_category_label,
# MAGIC     source.product_sub_category_label,
# MAGIC     source.opening_hours,
# MAGIC     current_timestamp()
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC select *
# MAGIC from new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder
# MAGIC where location_id='DO21132113';

# COMMAND ----------

# DBTITLE 1,Validation
# MAGIC %sql
# MAGIC -- Validation: Silver table point_of_interest
# MAGIC
# MAGIC -- 1. Total row count
# MAGIC SELECT 'Total Rows' AS check_name, COUNT(*) AS result
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- 2. Distinct locations
# MAGIC SELECT 'Distinct Locations', COUNT(DISTINCT location_id)
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- 3. Rows with NULL mrn_status_code
# MAGIC SELECT 'NULL mrn_status_code', COUNT(*)
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder
# MAGIC WHERE mrn_status_code IS NULL
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- 4. Rows with NULL mrn_status_name
# MAGIC SELECT 'NULL mrn_status_name', COUNT(*)
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder
# MAGIC WHERE mrn_status_name IS NULL
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- 5. Rows with NULL contractual_name
# MAGIC SELECT 'NULL contractual_name', COUNT(*)
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder
# MAGIC WHERE contractual_name IS NULL
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- 6. Rows with NULL opening_hours
# MAGIC SELECT 'NULL opening_hours', COUNT(*)
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder
# MAGIC WHERE opening_hours IS NULL
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- 7. Rows with NULL update_date
# MAGIC SELECT 'NULL update_date', COUNT(*)
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder
# MAGIC WHERE update_date IS NULL
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- 8. Distinct countries
# MAGIC SELECT 'Distinct Countries', COUNT(DISTINCT country)
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- 9. Distinct POI Types
# MAGIC SELECT 'Distinct POI_Types', COUNT(DISTINCT POI_Type)
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC -- 10. Duplicate check (location_id + POI_Type should be unique)
# MAGIC SELECT 'Duplicate location+POI_Type', COUNT(*)
# MAGIC FROM (
# MAGIC     SELECT location_id, POI_Type, COUNT(*) AS cnt
# MAGIC     FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.poi_finder
# MAGIC     GROUP BY location_id, POI_Type
# MAGIC     HAVING COUNT(*) > 1
# MAGIC );