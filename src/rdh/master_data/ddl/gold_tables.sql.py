# Databricks notebook source
# DBTITLE 1,dim_country

# ============================================================
# CREATE GOLD DIM_COUNTRY TABLE
# ============================================================

TABLE_NAME_FULL_GOLD = (
    "new_mobilities_and_marketing."
    "ba_retaildatahub__d__gold."
    "dim_country"
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD} (
        country_key INT NOT NULL,
        country_alpha_code STRING NOT NULL,
        country_name STRING,
        last_update_time DATE NOT NULL,

        CONSTRAINT dim_country_pk
            PRIMARY KEY (country_key) NOT ENFORCED,

        CONSTRAINT dim_country_country_alpha_code_uq
            UNIQUE (country_alpha_code) NOT ENFORCED
    )
    USING DELTA
""")

print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD)


# COMMAND ----------

# DBTITLE 1,dim_geography

# ============================================================
# CREATE GOLD DIM_GEOGRAPHY TABLE
# ============================================================

TABLE_NAME_FULL_GOLD_GEOGRAPHY = (
    "new_mobilities_and_marketing."
    "ba_retaildatahub__d__gold."
    "dim_geography"
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_GEOGRAPHY} (
        geo_key INT NOT NULL,
        zone STRING,
        sub_zone STRING,
        region_or_province STRING,
        city STRING,
        country_alpha_code STRING NOT NULL,
        country STRING,
        last_update_time DATE NOT NULL,

        CONSTRAINT dim_geography_pk
            PRIMARY KEY (geo_key) NOT ENFORCED,

        CONSTRAINT dim_geography_country_alpha_code_fk
            FOREIGN KEY (country_alpha_code)
            REFERENCES
            new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country
            (country_alpha_code)
            NOT ENFORCED
    )
    USING DELTA
""")

print(
    "Gold table created or already exists:",
    TABLE_NAME_FULL_GOLD_GEOGRAPHY
)


# COMMAND ----------

# DBTITLE 1,dim_ticket_nature

# ============================================================
# CREATE GOLD DIM_TICKET_NATURE TABLE
# ============================================================

TABLE_NAME_FULL_GOLD_TICKET_NATURE = (
    "new_mobilities_and_marketing."
    "ba_retaildatahub__d__gold."
    "dim_ticket_nature"
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_TICKET_NATURE}
    (
        ticket_nature_code LONG NOT NULL,
        ticket_nature_label STRING,
        source_ingested_at TIMESTAMP,
        data_source STRING,

        CONSTRAINT pk_dim_ticket_nature
            PRIMARY KEY (ticket_nature_code) NOT ENFORCED
    )
    USING DELTA
""")

print(
    "Gold table created or already exists:",
    TABLE_NAME_FULL_GOLD_TICKET_NATURE
)


# COMMAND ----------

# ============================================================
# SHOW CREATE TABLE - DIM_TICKET_NATURE
# ============================================================

TABLE_NAME_FULL_GOLD_TICKET_NATURE = (
    "new_mobilities_and_marketing."
    "ba_retaildatahub__d__gold."
    "dim_ticket_nature"
)

df_ddl = spark.sql(
    f"SHOW CREATE TABLE {TABLE_NAME_FULL_GOLD_TICKET_NATURE}"
)

display(df_ddl)

# COMMAND ----------

# MAGIC %skip
# MAGIC # ============================================================
# MAGIC # DESCRIBE GOLD DIM_TICKET_NATURE TABLE
# MAGIC # ============================================================
# MAGIC
# MAGIC TABLE_NAME_FULL_GOLD_TICKET_NATURE = (
# MAGIC     "new_mobilities_and_marketing."
# MAGIC     "ba_retaildatahub__d__gold."
# MAGIC     "dim_ticket_nature"
# MAGIC )
# MAGIC
# MAGIC df_schema = spark.sql(
# MAGIC     f"DESCRIBE {TABLE_NAME_FULL_GOLD_TICKET_NATURE}"
# MAGIC )
# MAGIC
# MAGIC display(df_schema)

# COMMAND ----------

# DBTITLE 1,dim_payment_type

# ============================================================
# CREATE GOLD DIM_PAYMENT_TYPE TABLE
# ============================================================

TABLE_NAME_FULL_GOLD_PAYMENT_TYPE = (
    "new_mobilities_and_marketing."
    "ba_retaildatahub__d__gold."
    "dim_payment_type"
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_PAYMENT_TYPE} (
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

        CONSTRAINT dim_payment_type_pk
            PRIMARY KEY (payment_method_key) NOT ENFORCED,

        CONSTRAINT dim_payment_type_payment_method_code_uq
            UNIQUE (payment_method_code) NOT ENFORCED,

        CONSTRAINT dim_payment_type_country_alpha_code_fk
            FOREIGN KEY (country_alpha_code)
            REFERENCES
            new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country
            (country_alpha_code)
            NOT ENFORCED
    )
    USING DELTA
""")

print(
    "Gold table created or already exists:",
    TABLE_NAME_FULL_GOLD_PAYMENT_TYPE
)


# COMMAND ----------

# DBTITLE 1,fact_fuelstock_variance

# ============================================================
# CREATE GOLD FACT_FUELSTOCK_VARIANCE TABLE
# ============================================================

TABLE_NAME_FULL_GOLD_FUELSTOCK_VARIANCE = (
    "new_mobilities_and_marketing."
    "ba_retaildatahub__d__gold."
    "fact_fuelstock_variance"
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_FUELSTOCK_VARIANCE}
    (
        fuelstock_variance_key            LONG NOT NULL,
        accounting_date                   DATE NOT NULL,
        accounting_time                   STRING NOT NULL,
        accounting_datetime               TIMESTAMP NOT NULL,
        station_code_ntt                  STRING NOT NULL,
        station_code                      STRING NOT NULL,
        subfamily_code                    STRING,
        product_code                      STRING NOT NULL,
        tank_number                       STRING,
        initial_stock_qty                 DECIMAL(15,4),
        delivery_before_dipping_qty       DECIMAL(15,4),
        sales_before_dipping_qty          DECIMAL(15,4),
        theoretical_stock_qty             DECIMAL(15,4),
        dipping_qty                       DECIMAL(15,4),
        dipping_recorded_at               TIMESTAMP,
        stock_difference_qty              DECIMAL(15,4),
        sales_difference_qty              DECIMAL(15,4),
        stock_adjusted_with_dipping_qty   DECIMAL(15,4),
        sales_after_dipping_qty           DECIMAL(15,4),
        entries_after_dipping_qty         DECIMAL(15,4),
        total_entries_qty                 DECIMAL(15,4),
        total_outputs_qty                 DECIMAL(15,4),
        theoretical_final_stock_qty       DECIMAL(15,4),
        weighted_average_cost             DECIMAL(15,4),
        weighted_average_cost_usd         DOUBLE,
        weighted_average_cost_eur         DOUBLE,
        theoretical_final_stock_value     DECIMAL(15,4),
        theoretical_final_stock_value_usd DOUBLE,
        theoretical_final_stock_value_eur DOUBLE,
        country_alpha_code                STRING NOT NULL,
        data_source                       STRING,
        last_update_time                  TIMESTAMP NOT NULL,

        CONSTRAINT pk_fact_fuelstock_variance
            PRIMARY KEY (fuelstock_variance_key) NOT ENFORCED,

        CONSTRAINT fk_fsv_accounting_date
            FOREIGN KEY (accounting_date)
            REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_calendar (calendar_date)
            NOT ENFORCED,

        CONSTRAINT fk_fsv_accounting_time
            FOREIGN KEY (accounting_time)
            REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_time (time_value)
            NOT ENFORCED,

        CONSTRAINT fk_fsv_station
            FOREIGN KEY (station_code)
            REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations (station_code)
            NOT ENFORCED,

        CONSTRAINT fk_fsv_product
            FOREIGN KEY (product_code)
            REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product (product_code)
            NOT ENFORCED,

        CONSTRAINT fk_fsv_country
            FOREIGN KEY (country_alpha_code)
            REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country (country_alpha_code)
            NOT ENFORCED
    )
    USING DELTA
""")

print(
    "Gold table created or already exists:",
    TABLE_NAME_FULL_GOLD_FUELSTOCK_VARIANCE
)


# COMMAND ----------

# ============================================================
# DESCRIBE GOLD FACT_FUELSTOCK_VARIANCE TABLE
# ============================================================

TABLE_NAME_FULL_GOLD_FUELSTOCK_VARIANCE = (
    "new_mobilities_and_marketing."
    "ba_retaildatahub__d__gold."
    "fact_fuelstock_variance"
)

df_schema = spark.sql(
    f"DESCRIBE TABLE {TABLE_NAME_FULL_GOLD_FUELSTOCK_VARIANCE}"
)

display(df_schema)

# COMMAND ----------

# ============================================================
# DESCRIBE SILVER OASIS_FUELSTOCKVARIANCE TABLE
# ============================================================

TABLE_NAME_FULL_SILVER_FUELSTOCK_VARIANCE = (
    "new_mobilities_and_marketing."
    "ba_retaildatahub__d__silver."
    "oasis_fuelstockvariance"
)

df_schema = spark.sql(
    f"DESCRIBE TABLE {TABLE_NAME_FULL_SILVER_FUELSTOCK_VARIANCE}"
)

display(df_schema)

# COMMAND ----------

# DBTITLE 1,fact_appropriation

# ============================================================
# CREATE GOLD FACT_APPROPRIATION TABLE
# ============================================================

TABLE_NAME_FULL_GOLD_APPROPRIATION = (
    "new_mobilities_and_marketing."
    "ba_retaildatahub__d__gold."
    "fact_appropriation"
)

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_APPROPRIATION}
    (
        -- Primary Key
        appropriation_key LONG NOT NULL,

        -- Station Information
        station_code STRING NOT NULL,
        site_name STRING,
        fcc_solution_release STRING,
        target_pos_bos_solution STRING,
        pos_installation_date STRING,

        -- Connectivity and Site Status
        is_eft_connected_flag STRING,
        is_atg_active_flag STRING,
        is_active_site_flag STRING,

        -- Shift Closing Metrics
        days_without_shift_closing_qty DECIMAL(15,4),
        days_without_closing_icon_flag STRING,

        -- Dipping Metrics
        days_without_dipping_qty DECIMAL(15,4),
        days_without_dipping_icon_flag STRING,

        -- Accounting Metrics
        accounting_days_without_records_qty DECIMAL(15,4),
        accounting_days_without_records_icon_flag STRING,
        accounting_date DATE,
        account_date DATE NOT NULL,

        -- Connectivity Metrics
        days_with_connection_qty DECIMAL(15,4),
        datatransfer_days_without_data_qty DECIMAL(15,4),
        datatransfer_status STRING,

        -- Country and Fuel Stock
        country_alpha_code STRING NOT NULL,
        category STRING,
        fuel_stock_differences DECIMAL(15,4),

        -- Audit Columns
        data_source STRING,
        last_update_time TIMESTAMP NOT NULL,

        -- Primary Key Constraint
        CONSTRAINT pk_fact_appropriation
            PRIMARY KEY (appropriation_key) NOT ENFORCED,

        -- Foreign Key Constraints
        CONSTRAINT fk_appropriation_station
            FOREIGN KEY (station_code)
            REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations
            (station_code)
            NOT ENFORCED,

        CONSTRAINT fk_appropriation_country
            FOREIGN KEY (country_alpha_code)
            REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country
            (country_alpha_code)
            NOT ENFORCED,

        CONSTRAINT fk_appropriation_account_date
            FOREIGN KEY (account_date)
            REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_calendar
            (calendar_date)
            NOT ENFORCED
    )
    USING DELTA
""")

print(
    "Gold table created or already exists:",
    TABLE_NAME_FULL_GOLD_APPROPRIATION
)


# COMMAND ----------

# ============================================================
# DESCRIBE SILVER OASIS_APPROPRIATION TABLE
# ============================================================

TABLE_NAME_FULL_SILVER_APPROPRIATION = (
    "new_mobilities_and_marketing."
    "ba_retaildatahub__d__silver."
    "oasis_appropriation"
)

df_schema = spark.sql(
    f"DESCRIBE TABLE {TABLE_NAME_FULL_SILVER_APPROPRIATION}"
)

display(df_schema)

# COMMAND ----------

# DBTITLE 1,Dim Cashier
spark.sql(f"""
            CREATE TABLE IF NOT EXISTS `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_cashier` (
              `cashier_key` INT NOT NULL,
              `cashier_id` STRING NOT NULL,
              `cashier_name` STRING,
              `station_code` STRING NOT NULL,
              `country_alpha_code` STRING NOT NULL,
              `data_source` STRING,
              `effective_from_date` DATE NOT NULL,
              `effective_to_date` DATE,
              `is_active` BOOLEAN NOT NULL,
              CONSTRAINT dim_cashier_pk PRIMARY KEY (`cashier_key`) NOT ENFORCED,
              -- CONSTRAINT dim_cashier_cashier_id_uq UNIQUE (`cashier_id`) NOT ENFORCED,
              CONSTRAINT dim_cashier_station_code_fk FOREIGN KEY (`station_code`) REFERENCES `new_mobilities_and_marketing`.            `ba_retaildatahub__d__gold`.`dim_stations` (`station_code`) NOT ENFORCED,
              CONSTRAINT dim_cashier_country_alpha_code_fk FOREIGN KEY (`country_alpha_code`) REFERENCES            `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_country` (`country_alpha_code`) NOT ENFORCED
            )
            USING DELTA;
        """)

# COMMAND ----------

# DBTITLE 1,dim_sales_organization
spark.sql(f"""
            CREATE TABLE IF NOT EXISTS `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_sales_organization` (
              `sales_org_key` INT NOT NULL,
              `station_code` STRING NOT NULL,
              `station_chief` STRING,
              `territory_manager_code` STRING,
              `territory_manager_name` STRING,
              `region_manager_code` STRING,
              `region_manager_name` STRING,
              `shop_development_manager` STRING,
              `commercial_director` STRING,
              `affiliate_manager` STRING,
              `data_source` STRING,
              `effective_from_date` DATE NOT NULL,
              `effective_to_date` DATE,
              `is_active` BOOLEAN NOT NULL,
              CONSTRAINT dim_sales_organization_pk PRIMARY KEY (`sales_org_key`) NOT ENFORCED,
              CONSTRAINT dim_sales_organization_station_code_fk FOREIGN KEY (`station_code`) REFERENCES             `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_stations` (`station_code`) NOT ENFORCED
            )
            USING DELTA;
        """)

# COMMAND ----------

# DBTITLE 1,fact_stock_inventory
spark.sql(f"""
            CREATE TABLE IF NOT EXISTS `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`fact_stock_inventory` (
              `stock_inventory_key` BIGINT NOT NULL,
              `accounting_date` DATE NOT NULL,
              `accounting_time` STRING NOT NULL,
              `accounting_datetime` TIMESTAMP NOT NULL,
              `station_code_ntt` STRING NOT NULL,
              `station_code` STRING NOT NULL,
              `subfamily_code` STRING ,
              `product_code` STRING NOT NULL,
              `initial_stock_qty` DECIMAL(15,4) ,
              `theoretical_stock_qty` DECIMAL(15,4) ,
              `counted_stock_qty` DECIMAL(15,4) ,
              `final_counted_stock_qty` DECIMAL(15,4) ,
              `count_sheet_completion_pct` DECIMAL(15,4) ,
              `stock_difference_qty` DECIMAL(15,4) ,
              `unit_cost` DECIMAL(20,4) ,
              `unit_cost_usd` DOUBLE ,
              `unit_cost_eur` DOUBLE ,
              `stock_difference_value` DECIMAL(20,4) ,
              `stock_difference_value_usd` DOUBLE ,
              `stock_difference_value_eur` DOUBLE ,
              `outcome_after_count_qty` DECIMAL(15,4) ,
              `entries_after_count_qty` DECIMAL(15,4) ,
              `final_theoretical_stock_qty` DECIMAL(15,4) ,
              `country_alpha_code` STRING NOT NULL,
              `data_source` STRING ,
              `last_update_time` TIMESTAMP NOT NULL,
              CONSTRAINT fact_stock_inventory_pk PRIMARY KEY (`stock_inventory_key`) NOT ENFORCED,
              CONSTRAINT fact_stock_inventory_accounting_date_fk FOREIGN KEY (`accounting_date`) REFERENCES             `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_calendar` (`calendar_date`) NOT ENFORCED,
              CONSTRAINT fact_stock_inventory_accounting_time_fk FOREIGN KEY (`accounting_time`) REFERENCES             `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_time` (`time_value`) NOT ENFORCED,
              CONSTRAINT fact_stock_inventory_station_code_fk FOREIGN KEY (`station_code`) REFERENCES           `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_stations` (`station_code`) NOT ENFORCED,
              CONSTRAINT fact_stock_inventory_product_code_fk FOREIGN KEY (`product_code`) REFERENCES           `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_product` (`product_code`) NOT ENFORCED,
              CONSTRAINT fact_stock_inventory_country_alpha_code_fk FOREIGN KEY (`country_alpha_code`) REFERENCES           `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_country` (`country_alpha_code`) NOT ENFORCED
            )
            USING DELTA;
        """)

# COMMAND ----------

# DBTITLE 1,fact_stock_adjustments
spark.sql(f"""
            CREATE TABLE IF NOT EXISTS `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`fact_stock_adjustments` (
              `stock_adjustments_key` BIGINT NOT NULL,
              `accounting_date` DATE NOT NULL,
              `accounting_time` STRING NOT NULL,
              `accounting_datetime` TIMESTAMP NOT NULL,
              `category` STRING ,
              `family` STRING ,
              `subfamily_code` STRING ,
              `station_code_ntt` STRING NOT NULL,
              `station_code` STRING NOT NULL,
              `product_code` STRING NOT NULL,
              `adjustment_reason_code` STRING ,
              `cost_calculation_method` STRING ,
              `unit_cost` DECIMAL(15,4) ,
              `unit_cost_usd` DOUBLE ,
              `unit_cost_eur` DOUBLE ,
              `adjustment_quantity` DECIMAL ,
              `stock_value` DECIMAL(15,4) ,
              `stock_value_usd` DOUBLE,
              `stock_value_eur` DOUBLE,
              `country_alpha_code` STRING NOT NULL,
              `data_source` STRING ,
              `last_update_time` TIMESTAMP NOT NULL,
              CONSTRAINT fact_stock_adjustments_pk PRIMARY KEY (`stock_adjustments_key`) NOT ENFORCED,
              CONSTRAINT fact_stock_adjustments_accounting_date_fk FOREIGN KEY (`accounting_date`) REFERENCES           `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_calendar` (`calendar_date`) NOT ENFORCED,
              CONSTRAINT fact_stock_adjustments_accounting_time_fk FOREIGN KEY (`accounting_time`) REFERENCES           `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_time` (`time_value`) NOT ENFORCED,
              CONSTRAINT fact_stock_adjustments_station_code_fk FOREIGN KEY (`station_code`) REFERENCES             `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_stations` (`station_code`) NOT ENFORCED,
              CONSTRAINT fact_stock_adjustments_product_code_fk FOREIGN KEY (`product_code`) REFERENCES             `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_product` (`product_code`) NOT ENFORCED,
              CONSTRAINT fact_stock_adjustments_country_alpha_code_fk FOREIGN KEY (`country_alpha_code`) REFERENCES             `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_country` (`country_alpha_code`) NOT ENFORCED
            )
            USING DELTA;
        """)

# COMMAND ----------

# DBTITLE 1,fact_transactions_detail
spark.sql(f"""
            CREATE TABLE IF NOT EXISTS `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`fact_transactions_detail` (
              `transactions_detail_key` BIGINT NOT NULL,
              `transaction_id` STRING NOT NULL,
              `transaction_line_number` STRING NOT NULL,
              -- `station_code` STRING NOT NULL,
              `station_code` STRING,
              `transaction_date` DATE NOT NULL,
              `transaction_time` STRING NOT NULL,
              `transaction_datetime` TIMESTAMP NOT NULL,
              `product_code` STRING,
              `product_barcode` STRING,
              `total_amount_incl_tax` DECIMAL(15,4) ,
              `total_amount_incl_tax_usd` DOUBLE ,
              `total_amount_incl_tax_eur` DOUBLE,
              `cashier_id` STRING,
              `transaction_type` STRING ,
              `discount_amount` DECIMAL(15,4) ,
              `discount_amount_usd` DOUBLE,
              `discount_amount_eur` DOUBLE,
              `country_alpha_code` STRING NOT NULL,
              `ticket_number` STRING ,
              `line_count` INT ,
              `fuel_volume_liters` DECIMAL(15,4) ,
              `fuel_amount_incl_tax` DECIMAL(15,4) ,
              `fuel_amount_incl_tax_usd` DOUBLE,
              `fuel_amount_incl_tax_eur` DOUBLE,
              `non_fuel_amount_incl_tax` DECIMAL(15,4) ,
              `non_fuel_amount_incl_tax_usd` DOUBLE,
              `non_fuel_amount_incl_tax_eur` DOUBLE,
              `register_id` STRING ,
              `ticket_nature_code` LONG,
              `payment_method_code` STRING,
              `pump_number` INT ,
              `nozzle_number` INT ,
              `end_of_day_code` INT ,
              `loyalty_card_number` STRING ,
              `mandate_amount` DOUBLE ,
              `mandate_amount_usd` DOUBLE,
              `mandate_amount_eur` DOUBLE,
              `sale_location_code` INT ,
              `pos_id` STRING ,
              `taxable_base` DECIMAL(15,4) ,
              `taxable_base_usd` DOUBLE,
              `taxable_base_eur` DOUBLE,
              `total_tax` DECIMAL(15,4) ,
              `total_tax_usd` DOUBLE,
              `total_tax_eur` DOUBLE,
              `subtotal` DECIMAL(15,4) ,
              `subtotal_usd` DOUBLE,
              `subtotal_eur` DOUBLE,
              `is_paid` BOOLEAN ,
              `origin_transaction_id` STRING ,
              `data_source` STRING ,
              `last_update_time` TIMESTAMP NOT NULL,
              CONSTRAINT fact_transactions_detail_pk PRIMARY KEY (`transactions_detail_key`) NOT ENFORCED,
              CONSTRAINT fact_transactions_detail_nk UNIQUE (`transaction_id`, `transaction_line_number`) NOT ENFORCED,
              -- CONSTRAINT fact_transactions_detail_transaction_id_fk FOREIGN KEY (`transaction_id`) REFERENCES            `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`fact_transactions` (`transaction_id`) NOT ENFORCED,
              CONSTRAINT fact_transactions_detail_station_code_fk FOREIGN KEY (`station_code`) REFERENCES           `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_stations` (`station_code`) NOT ENFORCED,
              CONSTRAINT fact_transactions_detail_transaction_date_fk FOREIGN KEY (`transaction_date`) REFERENCES           `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_calendar` (`calendar_date`) NOT ENFORCED,
              CONSTRAINT fact_transactions_detail_transaction_time_fk FOREIGN KEY (`transaction_time`) REFERENCES           `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_time` (`time_value`) NOT ENFORCED,
              CONSTRAINT fact_transactions_detail_product_code_fk FOREIGN KEY (`product_code`) REFERENCES           `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_product` (`product_code`) NOT ENFORCED,
              CONSTRAINT fact_transactions_detail_cashier_id_fk FOREIGN KEY (`cashier_id`) REFERENCES           `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_cashier` (`cashier_id`) NOT ENFORCED,
              CONSTRAINT fact_transactions_detail_country_alpha_code_fk FOREIGN KEY (`country_alpha_code`) REFERENCES           `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_country` (`country_alpha_code`) NOT ENFORCED,
              CONSTRAINT fact_transactions_detail_ticket_nature_code_fk FOREIGN KEY (`ticket_nature_code`) REFERENCES           `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_ticket_nature` (`ticket_nature_code`) NOT ENFORCED,
              CONSTRAINT fact_transactions_detail_payment_method_code_fk FOREIGN KEY (`payment_method_code`) REFERENCES             `new_mobilities_and_marketing`.`ba_retaildatahub__d__gold`.`dim_payment_type` (`payment_method_code`) NOT ENFORCED
            )
            USING DELTA;
        """)