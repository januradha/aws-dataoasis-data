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


# -- CREATE SCHEMA IF NOT EXISTS new_mobilities_and_marketing.ba_retaildatahub__d__gold;
#============================================================================
# CREATE GOLD TABLE: fact_transactions
#============================================================================
TABLE_NAME_FULL_GOLD_FACT_TRANSACTIONS = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_transactions"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_FACT_TRANSACTIONS} (
        transaction_key BIGINT NOT NULL,
        transaction_id STRING NOT NULL,
        station_code STRING,
        transaction_date DATE NOT NULL,
        transaction_time STRING NOT NULL,
        transaction_datetime TIMESTAMP NOT NULL,
        total_amount_incl_tax DECIMAL(15,4),
        total_amount_incl_tax_usd DOUBLE,
        total_amount_incl_tax_eur DOUBLE,
        cashier_id STRING,
        transaction_type STRING,
        discount_amount DECIMAL(15,4),
        discount_amount_usd DOUBLE,
        discount_amount_eur DOUBLE,
        country_alpha_code STRING NOT NULL,
        ticket_number STRING,
        line_count INT,
        fuel_volume_liters DECIMAL(15,4),
        fuel_amount_incl_tax DECIMAL(15,4),
        fuel_amount_incl_tax_usd DOUBLE,
        fuel_amount_incl_tax_eur DOUBLE,
        non_fuel_amount_incl_tax DECIMAL(15,4),
        non_fuel_amount_incl_tax_usd DOUBLE,
        non_fuel_amount_incl_tax_eur DOUBLE,
        register_id STRING,
        ticket_nature_code LONG,
        payment_method_code STRING,
        pump_number INT,
        nozzle_number INT,
        end_of_day_code INT,
        loyalty_card_number STRING,
        mandate_amount DOUBLE,
        mandate_amount_usd DOUBLE,
        mandate_amount_eur DOUBLE,
        sale_location_code INT,
        pos_id STRING,
        taxable_base DECIMAL(15,4),
        taxable_base_usd DOUBLE,
        taxable_base_eur DOUBLE,
        total_tax DECIMAL(15,4),
        total_tax_usd DOUBLE,
        total_tax_eur DOUBLE,
        subtotal DECIMAL(15,4),
        subtotal_usd DOUBLE,
        subtotal_eur DOUBLE,
        is_paid BOOLEAN,
        origin_transaction_id STRING,
        data_source STRING,
        last_update_time TIMESTAMP NOT NULL,
        CONSTRAINT fact_transactions_pk PRIMARY KEY (transaction_key) NOT ENFORCED,
        CONSTRAINT fact_transactions_station_code_fk FOREIGN KEY (station_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations (station_code) NOT ENFORCED,
        CONSTRAINT fact_transactions_transaction_date_fk FOREIGN KEY (transaction_date) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_calendar (calendar_date) NOT ENFORCED,
        CONSTRAINT fact_transactions_transaction_time_fk FOREIGN KEY (transaction_time) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_time (time_value) NOT ENFORCED,
        CONSTRAINT fact_transactions_cashier_id_fk FOREIGN KEY (cashier_id) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_cashier (cashier_id) NOT ENFORCED,
        CONSTRAINT fact_transactions_country_alpha_code_fk FOREIGN KEY (country_alpha_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country (country_alpha_code) NOT ENFORCED,
        CONSTRAINT fact_transactions_ticket_nature_code_fk FOREIGN KEY (ticket_nature_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_ticket_nature (ticket_nature_code) NOT ENFORCED,
        CONSTRAINT fact_transactions_payment_method_code_fk FOREIGN KEY (payment_method_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_payment_type (payment_method_code) NOT ENFORCED
    )
    USING DELTA
""")

# -- LOGICAL UNIQUE KEY (not enforceable as a Delta UNIQUE constraint): fact_transactions(transaction_id)
print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_FACT_TRANSACTIONS)

#============================================================================
# CREATE GOLD TABLE: fact_transactions_detail
#============================================================================
TABLE_NAME_FULL_GOLD_FACT_TRANSACTIONS_DETAIL = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_transactions_detail"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_FACT_TRANSACTIONS_DETAIL} (
        transactions_detail_key BIGINT NOT NULL,
        transaction_id STRING NOT NULL,
        transaction_line_number STRING NOT NULL,
        station_code STRING,
        transaction_date DATE NOT NULL,
        transaction_time STRING NOT NULL,
        transaction_datetime TIMESTAMP NOT NULL,
        product_code STRING,
        product_barcode STRING,
        total_amount_incl_tax DECIMAL(15,4),
        total_amount_incl_tax_usd DOUBLE,
        total_amount_incl_tax_eur DOUBLE,
        cashier_id STRING,
        transaction_type STRING,
        discount_amount DECIMAL(15,4),
        discount_amount_usd DOUBLE,
        discount_amount_eur DOUBLE,
        country_alpha_code STRING NOT NULL,
        ticket_number STRING,
        line_count INT,
        fuel_volume_liters DECIMAL(15,4),
        fuel_amount_incl_tax DECIMAL(15,4),
        fuel_amount_incl_tax_usd DOUBLE,
        fuel_amount_incl_tax_eur DOUBLE,
        non_fuel_amount_incl_tax DECIMAL(15,4),
        non_fuel_amount_incl_tax_usd DOUBLE,
        non_fuel_amount_incl_tax_eur DOUBLE,
        register_id STRING,
        ticket_nature_code LONG,
        payment_method_code STRING,
        pump_number INT,
        nozzle_number INT,
        end_of_day_code INT,
        loyalty_card_number STRING,
        mandate_amount DOUBLE,
        mandate_amount_usd DOUBLE,
        mandate_amount_eur DOUBLE,
        sale_location_code INT,
        pos_id STRING,
        taxable_base DECIMAL(15,4),
        taxable_base_usd DOUBLE,
        taxable_base_eur DOUBLE,
        total_tax DECIMAL(15,4),
        total_tax_usd DOUBLE,
        total_tax_eur DOUBLE,
        subtotal DECIMAL(15,4),
        subtotal_usd DOUBLE,
        subtotal_eur DOUBLE,
        is_paid BOOLEAN,
        origin_transaction_id STRING,
        data_source STRING,
        last_update_time TIMESTAMP NOT NULL,
        CONSTRAINT fact_transactions_detail_pk PRIMARY KEY (transactions_detail_key) NOT ENFORCED,
        CONSTRAINT fact_transactions_detail_transaction_id_fk FOREIGN KEY (transaction_id) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_transactions (transaction_id) NOT ENFORCED,
        CONSTRAINT fact_transactions_detail_station_code_fk FOREIGN KEY (station_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations (station_code) NOT ENFORCED,
        CONSTRAINT fact_transactions_detail_transaction_date_fk FOREIGN KEY (transaction_date) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_calendar (calendar_date) NOT ENFORCED,
        CONSTRAINT fact_transactions_detail_transaction_time_fk FOREIGN KEY (transaction_time) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_time (time_value) NOT ENFORCED,
        CONSTRAINT fact_transactions_detail_product_code_fk FOREIGN KEY (product_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product (product_code) NOT ENFORCED,
        CONSTRAINT fact_transactions_detail_cashier_id_fk FOREIGN KEY (cashier_id) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_cashier (cashier_id) NOT ENFORCED,
        CONSTRAINT fact_transactions_detail_country_alpha_code_fk FOREIGN KEY (country_alpha_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country (country_alpha_code) NOT ENFORCED,
        CONSTRAINT fact_transactions_detail_ticket_nature_code_fk FOREIGN KEY (ticket_nature_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_ticket_nature (ticket_nature_code) NOT ENFORCED,
        CONSTRAINT fact_transactions_detail_payment_method_code_fk FOREIGN KEY (payment_method_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_payment_type (payment_method_code) NOT ENFORCED
    )
    USING DELTA
""")

# -- LOGICAL UNIQUE KEY (not enforceable as a Delta UNIQUE constraint): fact_transactions_detail(transaction_id, transaction_line_number)
print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_FACT_TRANSACTIONS_DETAIL)

#============================================================================
# CREATE GOLD TABLE: fact_payments
#============================================================================
TABLE_NAME_FULL_GOLD_FACT_PAYMENTS = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_payments"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_FACT_PAYMENTS} (
        payment_key BIGINT NOT NULL,
        payment_id STRING NOT NULL,
        transaction_id STRING NOT NULL,
        payment_method_code STRING NOT NULL,
        payment_amount_incl_tax DECIMAL(15,4),
        payment_amount_incl_tax_usd DOUBLE,
        payment_amount_incl_tax_eur DOUBLE,
        payment_date DATE NOT NULL,
        payment_time STRING NOT NULL,
        payment_datetime TIMESTAMP NOT NULL,
        country_alpha_code STRING NOT NULL,
        station_code STRING,
        register_id STRING,
        card_id STRING,
        authorization_number STRING,
        transaction_number LONG,
        terminal_number LONG,
        transaction_monitored_at TIMESTAMP,
        batch_number LONG,
        record_added_at TIMESTAMP,
        payment_method_name STRING,
        data_source STRING,
        last_update_time TIMESTAMP NOT NULL,
        CONSTRAINT fact_payments_pk PRIMARY KEY (payment_key) NOT ENFORCED,
        CONSTRAINT fact_payments_transaction_id_fk FOREIGN KEY (transaction_id) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_transactions (transaction_id) NOT ENFORCED,
        CONSTRAINT fact_payments_payment_method_code_fk FOREIGN KEY (payment_method_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_payment_type (payment_method_code) NOT ENFORCED,
        CONSTRAINT fact_payments_payment_date_fk FOREIGN KEY (payment_date) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_calendar (calendar_date) NOT ENFORCED,
        CONSTRAINT fact_payments_payment_time_fk FOREIGN KEY (payment_time) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_time (time_value) NOT ENFORCED,
        CONSTRAINT fact_payments_country_alpha_code_fk FOREIGN KEY (country_alpha_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country (country_alpha_code) NOT ENFORCED,
        CONSTRAINT fact_payments_station_code_fk FOREIGN KEY (station_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations (station_code) NOT ENFORCED
    )
    USING DELTA
""")

print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_FACT_PAYMENTS)

#============================================================================
# CREATE GOLD TABLE: fact_product_promotions
#============================================================================
TABLE_NAME_FULL_GOLD_FACT_PRODUCT_PROMOTIONS = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_product_promotions"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_FACT_PRODUCT_PROMOTIONS} (
        product_promotion_key BIGINT NOT NULL,
        promotion_sale_id STRING NOT NULL,
        transaction_id STRING NOT NULL,
        transaction_line_number STRING NOT NULL,
        product_code STRING,
        promotion_name STRING,
        total_discounted_amount DECIMAL(15,4),
        total_discounted_amount_usd DOUBLE,
        total_discounted_amount_eur DOUBLE,
        unit_price_incl_tax DECIMAL(15,4),
        unit_price_incl_tax_usd DOUBLE,
        unit_price_incl_tax_eur DOUBLE,
        products_impacted_qty DECIMAL(15,4),
        country_alpha_code STRING NOT NULL,
        data_source STRING,
        last_update_time TIMESTAMP NOT NULL,
        CONSTRAINT fact_product_promotions_pk PRIMARY KEY (product_promotion_key) NOT ENFORCED,
        CONSTRAINT fact_product_promotions_transaction_id_fk FOREIGN KEY (transaction_id) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_transactions_detail (transaction_id) NOT ENFORCED,
        CONSTRAINT fact_product_promotions_transaction_line_number_fk FOREIGN KEY (transaction_line_number) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_transactions_detail (transaction_line_number) NOT ENFORCED,
        CONSTRAINT fact_product_promotions_product_code_fk FOREIGN KEY (product_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product (product_code) NOT ENFORCED,
        CONSTRAINT fact_product_promotions_country_alpha_code_fk FOREIGN KEY (country_alpha_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country (country_alpha_code) NOT ENFORCED,
        CONSTRAINT fact_product_promotions_transaction_line_fk FOREIGN KEY (transaction_id, transaction_line_number) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_transactions_detail (transaction_id, transaction_line_number) NOT ENFORCED
    )
    USING DELTA
""")

# -- Composite FK is modeled against fact_transactions_detail(transaction_id, transaction_line_number).
# -- Ensure the parent pair is unique before enabling/using this relationship.
print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_FACT_PRODUCT_PROMOTIONS)

#============================================================================
# CREATE GOLD TABLE: fact_stock_inventory
#============================================================================
TABLE_NAME_FULL_GOLD_FACT_STOCK_INVENTORY = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_stock_inventory"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_FACT_STOCK_INVENTORY} (
        stock_inventory_key BIGINT NOT NULL,
        accounting_date DATE NOT NULL,
        accounting_time STRING NOT NULL,
        accounting_datetime TIMESTAMP NOT NULL,
        station_code_ntt STRING NOT NULL,
        station_code STRING NOT NULL,
        subfamily_code STRING,
        product_code STRING NOT NULL,
        initial_stock_qty DECIMAL(15,4),
        theoretical_stock_qty DECIMAL(15,4),
        counted_stock_qty DECIMAL(15,4),
        final_counted_stock_qty DECIMAL(15,4),
        count_sheet_completion_pct DECIMAL(15,4),
        stock_difference_qty DECIMAL(15,4),
        unit_cost DECIMAL(20,4),
        unit_cost_usd DOUBLE,
        unit_cost_eur DOUBLE,
        stock_difference_value DECIMAL(20,4),
        stock_difference_value_usd DOUBLE,
        stock_difference_value_eur DOUBLE,
        outcome_after_count_qty DECIMAL(15,4),
        entries_after_count_qty DECIMAL(15,4),
        final_theoretical_stock_qty DECIMAL(15,4),
        country_alpha_code STRING NOT NULL,
        data_source STRING,
        last_update_time TIMESTAMP NOT NULL,
        CONSTRAINT fact_stock_inventory_pk PRIMARY KEY (stock_inventory_key) NOT ENFORCED,
        CONSTRAINT fact_stock_inventory_accounting_date_fk FOREIGN KEY (accounting_date) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_calendar (calendar_date) NOT ENFORCED,
        CONSTRAINT fact_stock_inventory_accounting_time_fk FOREIGN KEY (accounting_time) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_time (time_value) NOT ENFORCED,
        CONSTRAINT fact_stock_inventory_station_code_fk FOREIGN KEY (station_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations (station_code) NOT ENFORCED,
        CONSTRAINT fact_stock_inventory_product_code_fk FOREIGN KEY (product_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product (product_code) NOT ENFORCED,
        CONSTRAINT fact_stock_inventory_country_alpha_code_fk FOREIGN KEY (country_alpha_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country (country_alpha_code) NOT ENFORCED
    )
    USING DELTA
""")

print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_FACT_STOCK_INVENTORY)

#============================================================================
# CREATE GOLD TABLE: fact_stock_valuation
#============================================================================
TABLE_NAME_FULL_GOLD_FACT_STOCK_VALUATION = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_stock_valuation"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_FACT_STOCK_VALUATION} (
        stock_valuation_key BIGINT NOT NULL,
        accounting_date DATE NOT NULL,
        accounting_time STRING NOT NULL,
        accounting_datetime TIMESTAMP NOT NULL,
        category STRING,
        family STRING,
        subfamily_code STRING,
        station_code_ntt STRING NOT NULL,
        station_code STRING NOT NULL,
        product_code STRING NOT NULL,
        weighted_average_cost DECIMAL(15,4),
        weighted_average_cost_usd DOUBLE,
        weighted_average_cost_eur DOUBLE,
        initial_stock_qty DECIMAL(20,4),
        initial_stock_valuation DECIMAL(20,4),
        initial_stock_valuation_usd DOUBLE,
        initial_stock_valuation_eur DOUBLE,
        positive_inventory_qty DECIMAL(15,4),
        negative_inventory_qty DECIMAL(15,4),
        adjustment_amount STRING,
        adjustment_amount_usd DOUBLE,
        adjustment_amount_eur DOUBLE,
        receivings_qty DECIMAL(15,4),
        purchase_invoices_amount DECIMAL(15,4),
        purchase_invoices_amount_usd DOUBLE,
        purchase_invoices_amount_eur DOUBLE,
        inter_site_movement_entries_qty DECIMAL(15,4),
        pos_returns_qty DECIMAL(15,4),
        deposit_collection_amount DECIMAL(15,4),
        deposit_collection_amount_usd DOUBLE,
        deposit_collection_amount_eur DOUBLE,
        customer_receivings_qty DECIMAL(15,4),
        customer_invoices_amount DECIMAL(15,4),
        customer_invoices_amount_usd DOUBLE,
        customer_invoices_amount_eur DOUBLE,
        returns_to_supplier_qty DECIMAL(15,4),
        inter_site_movement_output_qty DECIMAL(15,4),
        pos_sales_qty DECIMAL(15,4),
        final_theoretical_stock_qty DECIMAL(15,4),
        final_stock_valuation DECIMAL(20,4),
        final_stock_valuation_usd DOUBLE,
        final_stock_valuation_eur DOUBLE,
        stock_difference_qty DECIMAL(15,4),
        stock_difference_valuation DECIMAL(20,4),
        stock_difference_valuation_usd DOUBLE,
        stock_difference_valuation_eur DOUBLE,
        country_alpha_code STRING NOT NULL,
        data_source STRING,
        last_update_time TIMESTAMP NOT NULL,
        CONSTRAINT fact_stock_valuation_pk PRIMARY KEY (stock_valuation_key) NOT ENFORCED,
        CONSTRAINT fact_stock_valuation_accounting_date_fk FOREIGN KEY (accounting_date) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_calendar (calendar_date) NOT ENFORCED,
        CONSTRAINT fact_stock_valuation_accounting_time_fk FOREIGN KEY (accounting_time) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_time (time_value) NOT ENFORCED,
        CONSTRAINT fact_stock_valuation_station_code_fk FOREIGN KEY (station_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations (station_code) NOT ENFORCED,
        CONSTRAINT fact_stock_valuation_product_code_fk FOREIGN KEY (product_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product (product_code) NOT ENFORCED,
        CONSTRAINT fact_stock_valuation_country_alpha_code_fk FOREIGN KEY (country_alpha_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country (country_alpha_code) NOT ENFORCED
    )
    USING DELTA
""")

print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_FACT_STOCK_VALUATION)

#============================================================================
# CREATE GOLD TABLE: fact_margin
#============================================================================
TABLE_NAME_FULL_GOLD_FACT_MARGIN = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_margin"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_FACT_MARGIN} (
        margin_key BIGINT NOT NULL,
        accounting_date DATE NOT NULL,
        accounting_time STRING NOT NULL,
        accounting_datetime TIMESTAMP NOT NULL,
        category STRING,
        family STRING,
        subfamily_code STRING,
        primary_accounting_link STRING,
        financial_account_code STRING,
        secondary_accounting_link STRING,
        station_code_ntt STRING NOT NULL,
        station_code STRING NOT NULL,
        product_code STRING NOT NULL,
        units_sold DECIMAL(15,4),
        weighted_average_cost DECIMAL(20,4),
        weighted_average_cost_usd DOUBLE,
        weighted_average_cost_eur DOUBLE,
        cost_amount DECIMAL(20,4),
        cost_amount_usd DOUBLE,
        cost_amount_eur DOUBLE,
        sales_amount DECIMAL(15,4),
        sales_amount_usd DOUBLE,
        sales_amount_eur DOUBLE,
        inventory_amount DECIMAL(15,4),
        inventory_amount_usd DOUBLE,
        inventory_amount_eur DOUBLE,
        adjustment_amount DECIMAL(15,4),
        adjustment_amount_usd DOUBLE,
        adjustment_amount_eur DOUBLE,
        benefits_amount DECIMAL(20,4),
        benefits_amount_usd DOUBLE,
        benefits_amount_eur DOUBLE,
        purchases_amount DECIMAL(15,4),
        purchases_amount_usd DOUBLE,
        purchases_amount_eur DOUBLE,
        gross_margin_amount DECIMAL(15,4),
        gross_margin_amount_usd DOUBLE,
        gross_margin_amount_eur DOUBLE,
        net_margin_amount DECIMAL(20,4),
        net_margin_amount_usd DOUBLE,
        net_margin_amount_eur DOUBLE,
        net_margin_pct DECIMAL(15,4),
        country_alpha_code STRING NOT NULL,
        data_source STRING,
        last_update_time TIMESTAMP NOT NULL,
        CONSTRAINT fact_margin_pk PRIMARY KEY (margin_key) NOT ENFORCED,
        CONSTRAINT fact_margin_accounting_date_fk FOREIGN KEY (accounting_date) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_calendar (calendar_date) NOT ENFORCED,
        CONSTRAINT fact_margin_accounting_time_fk FOREIGN KEY (accounting_time) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_time (time_value) NOT ENFORCED,
        CONSTRAINT fact_margin_station_code_fk FOREIGN KEY (station_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations (station_code) NOT ENFORCED,
        CONSTRAINT fact_margin_product_code_fk FOREIGN KEY (product_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product (product_code) NOT ENFORCED,
        CONSTRAINT fact_margin_country_alpha_code_fk FOREIGN KEY (country_alpha_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country (country_alpha_code) NOT ENFORCED
    )
    USING DELTA
""")

print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_FACT_MARGIN)

#============================================================================
# CREATE GOLD TABLE: fact_fuelstock_variance
#============================================================================
TABLE_NAME_FULL_GOLD_FACT_FUELSTOCK_VARIANCE = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_fuelstock_variance"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_FACT_FUELSTOCK_VARIANCE} (
        fuelstock_variance_key BIGINT NOT NULL,
        accounting_date DATE NOT NULL,
        accounting_time STRING NOT NULL,
        accounting_datetime TIMESTAMP NOT NULL,
        station_code_ntt STRING NOT NULL,
        station_code STRING NOT NULL,
        subfamily_code STRING,
        product_code STRING NOT NULL,
        tank_number STRING,
        initial_stock_qty DECIMAL(15,4),
        delivery_before_dipping_qty DECIMAL(15,4),
        sales_before_dipping_qty DECIMAL(15,4),
        theoretical_stock_qty DECIMAL(15,4),
        dipping_qty DECIMAL(15,4),
        dipping_recorded_at TIMESTAMP,
        stock_difference_qty DECIMAL(15,4),
        sales_difference_qty DECIMAL(15,4),
        stock_adjusted_with_dipping_qty DECIMAL(15,4),
        sales_after_dipping_qty DECIMAL(15,4),
        entries_after_dipping_qty DECIMAL(15,4),
        total_entries_qty DECIMAL(15,4),
        total_outputs_qty DECIMAL(15,4),
        theoretical_final_stock_qty DECIMAL(15,4),
        weighted_average_cost DECIMAL(15,4),
        weighted_average_cost_usd DOUBLE,
        weighted_average_cost_eur DOUBLE,
        theoretical_final_stock_value DECIMAL(15,4),
        theoretical_final_stock_value_usd DOUBLE,
        theoretical_final_stock_value_eur DOUBLE,
        country_alpha_code STRING NOT NULL,
        data_source STRING,
        last_update_time TIMESTAMP NOT NULL,
        CONSTRAINT fact_fuelstock_variance_pk PRIMARY KEY (fuelstock_variance_key) NOT ENFORCED,
        CONSTRAINT fact_fuelstock_variance_accounting_date_fk FOREIGN KEY (accounting_date) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_calendar (calendar_date) NOT ENFORCED,
        CONSTRAINT fact_fuelstock_variance_accounting_time_fk FOREIGN KEY (accounting_time) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_time (time_value) NOT ENFORCED,
        CONSTRAINT fact_fuelstock_variance_station_code_fk FOREIGN KEY (station_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations (station_code) NOT ENFORCED,
        CONSTRAINT fact_fuelstock_variance_product_code_fk FOREIGN KEY (product_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product (product_code) NOT ENFORCED,
        CONSTRAINT fact_fuelstock_variance_country_alpha_code_fk FOREIGN KEY (country_alpha_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country (country_alpha_code) NOT ENFORCED
    )
    USING DELTA
""")

print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_FACT_FUELSTOCK_VARIANCE)

#============================================================================
# CREATE GOLD TABLE: fact_stock_adjustments
#============================================================================
TABLE_NAME_FULL_GOLD_FACT_STOCK_ADJUSTMENTS = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_stock_adjustments"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_FACT_STOCK_ADJUSTMENTS} (
        stock_adjustments_key BIGINT NOT NULL,
        accounting_date DATE NOT NULL,
        accounting_time STRING NOT NULL,
        accounting_datetime TIMESTAMP NOT NULL,
        category STRING,
        family STRING,
        subfamily_code STRING,
        station_code_ntt STRING NOT NULL,
        station_code STRING NOT NULL,
        product_code STRING NOT NULL,
        adjustment_reason_code STRING,
        cost_calculation_method STRING,
        unit_cost DECIMAL(15,4),
        unit_cost_usd DOUBLE,
        unit_cost_eur DOUBLE,
        adjustment_quantity DECIMAL(15,4),
        stock_value DECIMAL(15,4),
        stock_value_usd DOUBLE,
        stock_value_eur DOUBLE,
        country_alpha_code STRING NOT NULL,
        data_source STRING,
        last_update_time TIMESTAMP NOT NULL,
        CONSTRAINT fact_stock_adjustments_pk PRIMARY KEY (stock_adjustments_key) NOT ENFORCED,
        CONSTRAINT fact_stock_adjustments_accounting_date_fk FOREIGN KEY (accounting_date) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_calendar (calendar_date) NOT ENFORCED,
        CONSTRAINT fact_stock_adjustments_accounting_time_fk FOREIGN KEY (accounting_time) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_time (time_value) NOT ENFORCED,
        CONSTRAINT fact_stock_adjustments_station_code_fk FOREIGN KEY (station_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations (station_code) NOT ENFORCED,
        CONSTRAINT fact_stock_adjustments_product_code_fk FOREIGN KEY (product_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product (product_code) NOT ENFORCED,
        CONSTRAINT fact_stock_adjustments_country_alpha_code_fk FOREIGN KEY (country_alpha_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country (country_alpha_code) NOT ENFORCED
    )
    USING DELTA
""")

print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_FACT_STOCK_ADJUSTMENTS)

#============================================================================
# CREATE GOLD TABLE: fact_appropriation
#============================================================================
TABLE_NAME_FULL_GOLD_FACT_APPROPRIATION = "new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_appropriation"

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {TABLE_NAME_FULL_GOLD_FACT_APPROPRIATION} (
        appropriation_key BIGINT NOT NULL,
        station_code STRING NOT NULL,
        site_name STRING,
        fcc_solution_release STRING,
        target_pos_bos_solution STRING,
        pos_installation_date STRING,
        is_eft_connected_flag STRING,
        is_atg_active_flag STRING,
        is_active_site_flag STRING,
        days_without_shift_closing_qty DECIMAL(15,4),
        days_without_closing_icon_flag STRING,
        days_without_dipping_qty DECIMAL(15,4),
        days_without_dipping_icon_flag STRING,
        accounting_days_without_records_qty DECIMAL(15,4),
        accounting_days_without_records_icon_flag STRING,
        days_with_connection_qty DECIMAL(15,4),
        datatransfer_days_without_data_qty DECIMAL(15,4),
        datatransfer_status STRING,
        country_alpha_code STRING NOT NULL,
        category STRING,
        fuel_stock_differences DECIMAL(15,4),
        accounting_date DATE,
        account_date DATE NOT NULL,
        data_source STRING,
        last_update_time TIMESTAMP NOT NULL,
        CONSTRAINT fact_appropriation_pk PRIMARY KEY (appropriation_key) NOT ENFORCED,
        CONSTRAINT fact_appropriation_station_code_fk FOREIGN KEY (station_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_stations (station_code) NOT ENFORCED,
        CONSTRAINT fact_appropriation_country_alpha_code_fk FOREIGN KEY (country_alpha_code) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_country (country_alpha_code) NOT ENFORCED,
        CONSTRAINT fact_appropriation_account_date_fk FOREIGN KEY (account_date) REFERENCES new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_calendar (calendar_date) NOT ENFORCED
    )
    USING DELTA
""")

print("Gold table created or already exists:", TABLE_NAME_FULL_GOLD_FACT_APPROPRIATION)

#============================================================================
# DATA QUALITY VALIDATION - LOGICAL UNIQUE KEYS
# Run after loading data; Spark/Delta does not enforce UNIQUE constraints.
# Any returned rows indicate duplicate key values.
#============================================================================

print("Check uniqueness: fact_transactions (transaction_id)")
spark.sql("""SELECT transaction_id, COUNT(*) AS duplicate_count
FROM new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_transactions
GROUP BY transaction_id
HAVING COUNT(*) > 1
""").show(truncate=False)

print("Check uniqueness: fact_transactions_detail (transaction_id, transaction_line_number)")
spark.sql("""SELECT transaction_id, transaction_line_number, COUNT(*) AS duplicate_count
FROM new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_transactions_detail
GROUP BY transaction_id, transaction_line_number
HAVING COUNT(*) > 1
""").show(truncate=False)

print("Check parent uniqueness for fact_product_promotions transaction-line relationship")
spark.sql("""SELECT transaction_id, transaction_line_number, COUNT(*) AS duplicate_count
FROM new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_transactions_detail
GROUP BY transaction_id, transaction_line_number
HAVING COUNT(*) > 1
""").show(truncate=False)

