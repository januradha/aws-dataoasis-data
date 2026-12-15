# Databricks notebook source

# -- RDH GOLD DATA MODEL - Spark SQL / Delta DDL
# -- Source: RDH_Core_Gold_v2.xlsx (latest user-provided model)
# -- Target schema: new_mobilities_and_marketing.ba_retaildatahub__d__gold
# --
# -- IMPORTANT PLATFORM NOTES:
# -- 1) PRIMARY KEY and FOREIGN KEY constraints are declared NOT ENFORCED (metadata only).
# -- 2) Spark SQL / Delta does not enforce SQL UNIQUE constraints. Natural-key uniqueness
# --    requirements are documented as comments and corresponding DQ checks are generated below.
# -- 3) Validate parent natural-key uniqueness and child FK integrity before relying on joins.
# -- 4) xref_stations_geo is marked ON HOLD in the workbook; its DDL is included but
# --    should remain disabled until the model owner approves it.

# -- CREATE SCHEMA IF NOT EXISTS new_mobilities_and_marketing.ba_retaildatahub__d__gold;

#============================================================================
# CREATE GOLD TABLE: dim_product
#============================================================================
TABLE_NAME_FULL_GOLD_DIM_PRODUCT = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_DIM_PRODUCT} (
        product_key INT NOT NULL,
        product_code STRING NOT NULL,
        barcode STRING,
        product_label STRING,
        country_code STRING NOT NULL,
        family_code STRING,
        segment_code STRING,
        is_premium_price_flag BOOLEAN,
        is_national_brand_flag BOOLEAN,
        is_distributor_brand_flag BOOLEAN,
        vat_rate_code STRING,
        product_created_at TIMESTAMP,
        creating_application_code STRING,
        is_generic_product_flag BOOLEAN,
        is_transfer_pricing_flag BOOLEAN,
        euro_data_type_code STRING,
        mnemonic_label STRING,
        conversion_factor DOUBLE,
        is_price_indexed_flag BOOLEAN,
        last_unit_price_incl_tax DOUBLE,
        last_sale_date TIMESTAMP,
        industrial_label STRING,
        capacity_description STRING,
        product_modified_at TIMESTAMP,
        geo_zone_1_code STRING,
        geo_zone_2_code STRING,
        geo_zone_3_code STRING,
        family_group_code STRING,
        modifying_application_code STRING,
        eso_item_id STRING,
        geo_zone_4_code STRING,
        geo_zone_5_code STRING,
        product_status_code STRING,
        status_updated_at TIMESTAMP,
        capacity_unit STRING,
        core_module_code STRING,
        is_essential_flag BOOLEAN,
        is_innovation_flag BOOLEAN,
        is_collection_plan_flag BOOLEAN,
        retail_price_incl_tax DOUBLE,
        collection_plan_year STRING,
        is_technical_flag BOOLEAN,
        daily_export_at TIMESTAMP,
        focus_export_at TIMESTAMP,
        geo_zone_6_code STRING,
        geo_zone_7_code STRING,
        geo_zone_8_code STRING,
        subfamily_code STRING,
        subfamily_label STRING,
        is_consignment_flag BOOLEAN,
        station_code_sap STRING,
        is_local_flag BOOLEAN,
        data_source STRING,
        effective_from_date DATE NOT NULL,
        effective_to_date DATE,
        is_active BOOLEAN NOT NULL,
        CONSTRAINT dim_product_pk PRIMARY KEY (product_key) NOT ENFORCED
    )
    USING DELTA
""")

# -- LOGICAL UNIQUE KEY (not enforceable as a Delta UNIQUE constraint): dim_product(product_code)
print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_DIM_PRODUCT)

#============================================================================
# CREATE GOLD TABLE: dim_product_segmentation
#============================================================================
TABLE_NAME_FULL_GOLD_DIM_PRODUCT_SEGMENTATION = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product_segmentation"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_DIM_PRODUCT_SEGMENTATION} (
        product_segmentation_key INT NOT NULL,
        product_level5_code STRING NOT NULL,
        product_level5_fr STRING,
        product_level5_en STRING,
        product_level4_code STRING NOT NULL,
        product_level4_fr STRING,
        product_level4_en STRING,
        product_level3_code STRING NOT NULL,
        product_level3_fr STRING,
        product_level3_en STRING,
        product_level2_code STRING NOT NULL,
        product_level2_fr STRING,
        product_level2_en STRING,
        product_level1_code STRING NOT NULL,
        product_level1_fr STRING,
        product_level1_en STRING,
        data_source STRING,
        effective_from_date DATE NOT NULL,
        effective_to_date DATE,
        is_active BOOLEAN NOT NULL,
        CONSTRAINT dim_product_segmentation_pk PRIMARY KEY (product_segmentation_key) NOT ENFORCED
    )
    USING DELTA
""")

# -- LOGICAL UNIQUE KEY (not enforceable as a Delta UNIQUE constraint): dim_product_segmentation(product_level5_code)
print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_DIM_PRODUCT_SEGMENTATION)

#============================================================================
# CREATE GOLD TABLE: dim_payment_type
#============================================================================
TABLE_NAME_FULL_GOLD_DIM_PAYMENT_TYPE = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_payment_type"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_DIM_PAYMENT_TYPE} (
        payment_method_key INT NOT NULL,
        payment_method_code STRING NOT NULL,
        payment_method_label STRING,
        payment_method_short_label STRING,
        payment_type_code STRING,
        country_alpha_code STRING NOT NULL,
        data_source STRING,
        effective_from_date DATE NOT NULL,
        effective_to_date DATE,
        is_active BOOLEAN NOT NULL,
        CONSTRAINT dim_payment_type_pk PRIMARY KEY (payment_method_key) NOT ENFORCED,
        CONSTRAINT dim_payment_type_country_alpha_code_fk FOREIGN KEY (country_alpha_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country (country_alpha_code) NOT ENFORCED
    )
    USING DELTA
""")

# -- LOGICAL UNIQUE KEY (not enforceable as a Delta UNIQUE constraint): dim_payment_type(payment_method_code)
print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_DIM_PAYMENT_TYPE)

#============================================================================
# CREATE GOLD TABLE: dim_sales_organization
#============================================================================
TABLE_NAME_FULL_GOLD_DIM_SALES_ORGANIZATION = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_sales_organization"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_DIM_SALES_ORGANIZATION} (
        sales_org_key INT NOT NULL,
        station_code STRING NOT NULL,
        `station_chief (dealer)` STRING,
        territory_manager_code STRING,
        territory_manager_name STRING,
        region_manager_code STRING,
        region_manager_name STRING,
        shop_development_manager STRING,
        commercial_director STRING,
        affiliate_manager STRING,
        data_source STRING,
        effective_from_date DATE NOT NULL,
        effective_to_date DATE,
        is_active BOOLEAN NOT NULL,
        CONSTRAINT dim_sales_organization_pk PRIMARY KEY (sales_org_key) NOT ENFORCED,
        CONSTRAINT dim_sales_organization_station_code_fk FOREIGN KEY (station_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations (station_code) NOT ENFORCED
    )
    USING DELTA
""")

print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_DIM_SALES_ORGANIZATION)

#============================================================================
# CREATE GOLD TABLE: dim_cashier
#============================================================================
TABLE_NAME_FULL_GOLD_DIM_CASHIER = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_cashier"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_DIM_CASHIER} (
        cashier_key INT NOT NULL,
        cashier_id STRING NOT NULL,
        cashier_name STRING,
        station_code STRING NOT NULL,
        country_alpha_code STRING NOT NULL,
        data_source STRING,
        effective_from_date DATE NOT NULL,
        effective_to_date DATE,
        is_active BOOLEAN NOT NULL,
        CONSTRAINT dim_cashier_pk PRIMARY KEY (cashier_key) NOT ENFORCED,
        CONSTRAINT dim_cashier_station_code_fk FOREIGN KEY (station_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations (station_code) NOT ENFORCED,
        CONSTRAINT dim_cashier_country_alpha_code_fk FOREIGN KEY (country_alpha_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country (country_alpha_code) NOT ENFORCED
    )
    USING DELTA
""")

# -- LOGICAL UNIQUE KEY (not enforceable as a Delta UNIQUE constraint): dim_cashier(cashier_id)
print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_DIM_CASHIER)

#============================================================================
# CREATE GOLD TABLE: dim_stations
#============================================================================
TABLE_NAME_FULL_GOLD_DIM_STATIONS = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_DIM_STATIONS} (
        station_key INT NOT NULL,
        station_code STRING NOT NULL,
        country_alpha_code STRING NOT NULL,
        zone STRING,
        sub_zone STRING,
        region_or_province STRING,
        city STRING,
        station_name STRING,
        management_mode STRING,
        telephone STRING,
        mail STRING,
        contractual_opening_hours STRING,
        brand STRING,
        store_type STRING,
        shop_size STRING,
        station_location_type STRING,
        multienergies BOOLEAN,
        total_parking_places INT,
        parking_vl INT,
        parking_pl INT,
        parking_pmr INT,
        parking_area DECIMAL(10,2),
        bay_places STRING,
        double_entrance BOOLEAN,
        pricing_modelsfs STRING,
        zip_code STRING,
        street_address STRING,
        latitude DECIMAL(12,8),
        longitude DECIMAL(12,8),
        data_source STRING,
        effective_from_date DATE NOT NULL,
        effective_to_date DATE,
        is_active BOOLEAN NOT NULL,
        CONSTRAINT dim_stations_pk PRIMARY KEY (station_key) NOT ENFORCED,
        CONSTRAINT dim_stations_country_alpha_code_fk FOREIGN KEY (country_alpha_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country (country_alpha_code) NOT ENFORCED
    )
    USING DELTA
""")

# -- LOGICAL UNIQUE KEY (not enforceable as a Delta UNIQUE constraint): dim_stations(station_code)
print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_DIM_STATIONS)

#============================================================================
# CREATE GOLD TABLE: dim_stations_concept
#============================================================================
TABLE_NAME_FULL_GOLD_DIM_STATIONS_CONCEPT = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations_concept"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_DIM_STATIONS_CONCEPT} (
        station_concept_key INT NOT NULL,
        station_code STRING NOT NULL,
        concept_type STRING NOT NULL,
        concept_class STRING NOT NULL,
        concept_code STRING NOT NULL,
        concept_name STRING NOT NULL,
        concept_category_code STRING,
        concept_category_name STRING,
        concept_subcategory_code STRING,
        concept_subcategory_name STRING,
        partner_name STRING,
        concept_brand STRING,
        ownership_type STRING,
        contract_type STRING,
        commercial_start_date DATE,
        commercial_end_date DATE,
        surface_area DECIMAL(12,2),
        opening_hours_wash STRING,
        service_status STRING,
        data_source STRING NOT NULL,
        effective_from_date DATE NOT NULL,
        effective_to_date DATE,
        is_active BOOLEAN NOT NULL,
        CONSTRAINT dim_stations_concept_pk PRIMARY KEY (station_concept_key) NOT ENFORCED,
        CONSTRAINT dim_stations_concept_station_code_fk FOREIGN KEY (station_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations (station_code) NOT ENFORCED
    )
    USING DELTA
""")

print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_DIM_STATIONS_CONCEPT)

#============================================================================
# CREATE GOLD TABLE: dim_stations_poi_type
#============================================================================
TABLE_NAME_FULL_GOLD_DIM_STATIONS_POI_TYPE = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations_poi_type"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_DIM_STATIONS_POI_TYPE} (
        station_poi_key INT NOT NULL,
        station_code STRING NOT NULL,
        poi_type STRING,
        poi_status STRING,
        data_source STRING,
        effective_from_date DATE NOT NULL,
        effective_to_date DATE,
        is_active BOOLEAN NOT NULL,
        CONSTRAINT dim_stations_poi_type_pk PRIMARY KEY (station_poi_key) NOT ENFORCED,
        CONSTRAINT dim_stations_poi_type_station_code_fk FOREIGN KEY (station_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations (station_code) NOT ENFORCED
    )
    USING DELTA
""")

print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_DIM_STATIONS_POI_TYPE)

#============================================================================
# CREATE GOLD TABLE: dim_calendar
#============================================================================
TABLE_NAME_FULL_GOLD_DIM_CALENDAR = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_calendar"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_DIM_CALENDAR} (
        date_key INT NOT NULL,
        calendar_date DATE NOT NULL,
        day_of_month INT,
        day_of_week INT,
        day_name STRING,
        week_of_year INT,
        week_start_date DATE,
        week_end_date DATE,
        month_number INT,
        month_name STRING,
        quarter_number INT,
        quarter_name STRING,
        year_number INT,
        is_weekend BOOLEAN,
        is_holiday BOOLEAN,
        holiday_name STRING,
        fiscal_year INT,
        fiscal_quarter INT,
        fiscal_month INT,
        CONSTRAINT dim_calendar_pk PRIMARY KEY (date_key) NOT ENFORCED
    )
    USING DELTA
""")

# -- LOGICAL UNIQUE KEY (not enforceable as a Delta UNIQUE constraint): dim_calendar(calendar_date)
print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_DIM_CALENDAR)

#============================================================================
# CREATE GOLD TABLE: dim_time
#============================================================================
TABLE_NAME_FULL_GOLD_DIM_TIME = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_time"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_DIM_TIME} (
        time_key INT NOT NULL,
        time_value STRING NOT NULL,
        hour INT NOT NULL,
        minute INT NOT NULL,
        CONSTRAINT dim_time_pk PRIMARY KEY (time_key) NOT ENFORCED
    )
    USING DELTA
""")

# -- LOGICAL UNIQUE KEY (not enforceable as a Delta UNIQUE constraint): dim_time(time_value)
print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_DIM_TIME)

#============================================================================
# CREATE GOLD TABLE: dim_geography
#============================================================================
TABLE_NAME_FULL_GOLD_DIM_GEOGRAPHY = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_geography"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_DIM_GEOGRAPHY} (
        geo_key INT NOT NULL,
        zone STRING,
        sub_zone STRING,
        region_or_province STRING,
        city STRING,
        country_alpha_code STRING NOT NULL,
        country STRING,
        last_update_date DATE NOT NULL,
        CONSTRAINT dim_geography_pk PRIMARY KEY (geo_key) NOT ENFORCED,
        CONSTRAINT dim_geography_country_alpha_code_fk FOREIGN KEY (country_alpha_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country (country_alpha_code) NOT ENFORCED
    )
    USING DELTA
""")

print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_DIM_GEOGRAPHY)

#============================================================================
# CREATE GOLD TABLE: dim_currency
#============================================================================
TABLE_NAME_FULL_GOLD_DIM_CURRENCY = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_currency"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_DIM_CURRENCY} (
        currency_key INT NOT NULL,
        currency_code STRING NOT NULL,
        currency_name STRING,
        calendar_date DATE NOT NULL,
        country_alpha_code STRING NOT NULL,
        ytd_exchange_rate DOUBLE,
        rate_type STRING,
        effective_from_date DATE NOT NULL,
        effective_to_date DATE,
        is_active BOOLEAN NOT NULL,
        CONSTRAINT dim_currency_pk PRIMARY KEY (currency_key) NOT ENFORCED,
        CONSTRAINT dim_currency_calendar_date_fk FOREIGN KEY (calendar_date) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_calendar (calendar_date) NOT ENFORCED,
        CONSTRAINT dim_currency_country_alpha_code_fk FOREIGN KEY (country_alpha_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country (country_alpha_code) NOT ENFORCED
    )
    USING DELTA
""")

print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_DIM_CURRENCY)

#============================================================================
# CREATE GOLD TABLE: dim_country
#============================================================================
TABLE_NAME_FULL_GOLD_DIM_COUNTRY = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_DIM_COUNTRY} (
        country_key INT NOT NULL,
        country_alpha_code STRING NOT NULL,
        country_name STRING,
        last_update_date DATE NOT NULL,
        CONSTRAINT dim_country_pk PRIMARY KEY (country_key) NOT ENFORCED
    )
    USING DELTA
""")

# -- LOGICAL UNIQUE KEY (not enforceable as a Delta UNIQUE constraint): dim_country(country_alpha_code)
print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_DIM_COUNTRY)

#============================================================================
# CREATE GOLD TABLE: dim_ticket_nature
#============================================================================
TABLE_NAME_FULL_GOLD_DIM_TICKET_NATURE = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_ticket_nature"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_DIM_TICKET_NATURE} (
        ticket_nature_code LONG NOT NULL,
        ticket_nature_label STRING,
        source_ingested_at TIMESTAMP,
        data_source STRING
    )
    USING DELTA
""")

# -- LOGICAL UNIQUE KEY (not enforceable as a Delta UNIQUE constraint): dim_ticket_nature(ticket_nature_code)
print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_DIM_TICKET_NATURE)

#============================================================================
# CREATE GOLD TABLE: xref_segment_to_product
#============================================================================
TABLE_NAME_FULL_GOLD_XREF_SEGMENT_TO_PRODUCT = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.xref_segment_to_product"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_XREF_SEGMENT_TO_PRODUCT} (
        segment_item_key INT NOT NULL,
        product_level5_code STRING NOT NULL,
        product_code STRING NOT NULL,
        last_update_date DATE NOT NULL,
        CONSTRAINT xref_segment_to_product_pk PRIMARY KEY (segment_item_key) NOT ENFORCED,
        CONSTRAINT xref_segment_to_product_product_level5_code_fk FOREIGN KEY (product_level5_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product_segmentation (product_level5_code) NOT ENFORCED,
        CONSTRAINT xref_segment_to_product_product_code_fk FOREIGN KEY (product_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product (product_code) NOT ENFORCED
    )
    USING DELTA
""")

print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_XREF_SEGMENT_TO_PRODUCT)

#============================================================================
# CREATE GOLD TABLE: xref_stations_product
#============================================================================
TABLE_NAME_FULL_GOLD_XREF_STATIONS_PRODUCT = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.xref_stations_product"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_XREF_STATIONS_PRODUCT} (
        station_product_key INT NOT NULL,
        station_code STRING NOT NULL,
        product_level5_code STRING NOT NULL,
        last_update_date DATE,
        CONSTRAINT xref_stations_product_pk PRIMARY KEY (station_product_key) NOT ENFORCED,
        CONSTRAINT xref_stations_product_station_code_fk FOREIGN KEY (station_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations (station_code) NOT ENFORCED,
        CONSTRAINT xref_stations_product_product_level5_code_fk FOREIGN KEY (product_level5_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product_segmentation (product_level5_code) NOT ENFORCED
    )
    USING DELTA
""")

print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_XREF_STATIONS_PRODUCT)

#============================================================================
# CREATE GOLD TABLE: xref_stations_geo
#============================================================================
TABLE_NAME_FULL_GOLD_XREF_STATIONS_GEO = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.xref_stations_geo"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_XREF_STATIONS_GEO} (
        stations_geo_key INT NOT NULL,
        station_code STRING NOT NULL,
        geo_key INT NOT NULL,
        last_update_date DATE,
        CONSTRAINT xref_stations_geo_pk PRIMARY KEY (stations_geo_key) NOT ENFORCED,
        CONSTRAINT xref_stations_geo_station_code_fk FOREIGN KEY (station_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations (station_code) NOT ENFORCED,
        CONSTRAINT xref_stations_geo_geo_key_fk FOREIGN KEY (geo_key) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_geography (geo_key) NOT ENFORCED
    )
    USING DELTA
""")

# -- STATUS: ON HOLD in source workbook; do not deploy until approved.
print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_XREF_STATIONS_GEO)


#============================================================================
# DATA QUALITY VALIDATION - LOGICAL UNIQUE KEYS
# Run after loading data; Spark/Delta does not enforce UNIQUE constraints.
# Any returned rows indicate duplicate key values.
#============================================================================

print("Check uniqueness: dim_product (product_code)")
spark.sql("""SELECT product_code, COUNT(*) AS duplicate_count
FROM new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product
GROUP BY product_code
HAVING COUNT(*) > 1
""").show(truncate=False)

print("Check uniqueness: dim_product_segmentation (product_level5_code)")
spark.sql("""SELECT product_level5_code, COUNT(*) AS duplicate_count
FROM new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product_segmentation
GROUP BY product_level5_code
HAVING COUNT(*) > 1
""").show(truncate=False)

print("Check uniqueness: dim_payment_type (payment_method_code)")
spark.sql("""SELECT payment_method_code, COUNT(*) AS duplicate_count
FROM new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_payment_type
GROUP BY payment_method_code
HAVING COUNT(*) > 1
""").show(truncate=False)

print("Check uniqueness: dim_cashier (cashier_id)")
spark.sql("""SELECT cashier_id, COUNT(*) AS duplicate_count
FROM new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_cashier
GROUP BY cashier_id
HAVING COUNT(*) > 1
""").show(truncate=False)

print("Check uniqueness: dim_stations (station_code)")
spark.sql("""SELECT station_code, COUNT(*) AS duplicate_count
FROM new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations
GROUP BY station_code
HAVING COUNT(*) > 1
""").show(truncate=False)

print("Check uniqueness: dim_calendar (calendar_date)")
spark.sql("""SELECT calendar_date, COUNT(*) AS duplicate_count
FROM new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_calendar
GROUP BY calendar_date
HAVING COUNT(*) > 1
""").show(truncate=False)

print("Check uniqueness: dim_time (time_value)")
spark.sql("""SELECT time_value, COUNT(*) AS duplicate_count
FROM new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_time
GROUP BY time_value
HAVING COUNT(*) > 1
""").show(truncate=False)

print("Check uniqueness: dim_country (country_alpha_code)")
spark.sql("""SELECT country_alpha_code, COUNT(*) AS duplicate_count
FROM new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country
GROUP BY country_alpha_code
HAVING COUNT(*) > 1
""").show(truncate=False)

print("Check uniqueness: dim_ticket_nature (ticket_nature_code)")
spark.sql("""SELECT ticket_nature_code, COUNT(*) AS duplicate_count
FROM new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_ticket_nature
GROUP BY ticket_nature_code
HAVING COUNT(*) > 1
""").show(truncate=False)
