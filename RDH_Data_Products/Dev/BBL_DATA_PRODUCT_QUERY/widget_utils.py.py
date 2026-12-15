# Databricks notebook source
dbutils.widgets.text("catalog", "new_mobilities_and_marketing")
dbutils.widgets.text("rdh_sechma_table", "ba_retaildatahub__d__gold")
dbutils.widgets.text("fact_bbl_ligneticket_table","fact_bbl_ligneticket")
dbutils.widgets.text("dim_bbl_station_info_table", "dim_bbl_station_info")
dbutils.widgets.text("dim_calendar_vw_table", "dim_calendar_vw")
dbutils.widgets.text("dim_bbl_product_details_table", "dim_bbl_product_details")
dbutils.widgets.text("dim_bbl_codepaiement_vw", "dim_bbl_codepaiement_vw")
dbutils.widgets.text("dim_bbl_ticketnature_vw", "dim_bbl_ticketnature_vw")

# Get widget values
catalog = dbutils.widgets.get("catalog")
source_schema = dbutils.widgets.get("rdh_sechma_table")
target_schema = dbutils.widgets.get("rdh_sechma_table")
ligneticket = dbutils.widgets.get("fact_bbl_ligneticket_table")
station_info = dbutils.widgets.get("dim_bbl_station_info_table")
calendar_vw = dbutils.widgets.get("dim_calendar_vw_table")
product_details = dbutils.widgets.get("dim_bbl_product_details_table")
codepaiement_vw = dbutils.widgets.get("dim_bbl_codepaiement_vw")
ticketnature_vw = dbutils.widgets.get("dim_bbl_ticketnature_vw")

dbutils.widgets.text("rdh_bbl_dp_shop_trans_count_vw", "rdh_bbl_dp_shop_trans_count_vw")
rdh_bbl_dp_shop_trans_count_vw = dbutils.widgets.get("rdh_bbl_dp_shop_trans_count_vw")

dbutils.widgets.text("rdh_bbl_dp_food_nonfood_trans_count_vw", "rdh_bbl_dp_food_nonfood_trans_count_vw")
rdh_bbl_dp_food_nonfood_trans_count_vw = dbutils.widgets.get("rdh_bbl_dp_food_nonfood_trans_count_vw")

dbutils.widgets.text("rdh_bbl_dp_fuel_trans_count_vw", "rdh_bbl_dp_fuel_trans_count_vw")
rdh_bbl_dp_fuel_trans_count_vw = dbutils.widgets.get("rdh_bbl_dp_fuel_trans_count_vw")

dbutils.widgets.text("rdh_bbl_dp_sales_trans_count_average_vw", "rdh_bbl_dp_sales_trans_count_average_vw")
rdh_bbl_dp_sales_trans_count_average_vw = dbutils.widgets.get("rdh_bbl_dp_sales_trans_count_average_vw")

dbutils.widgets.text("rdh_bbl_dp_sales_trans_count_vw", "rdh_bbl_dp_sales_trans_count_vw")
rdh_bbl_dp_sales_trans_count_vw = dbutils.widgets.get("rdh_bbl_dp_sales_trans_count_vw")

dbutils.widgets.text("rdh_bbl_dp_shop_trans_count_cashvstpi_vw", "rdh_bbl_dp_shop_trans_count_cashvstpi_vw")
rdh_bbl_dp_shop_trans_count_cashvstpi_vw = dbutils.widgets.get("rdh_bbl_dp_shop_trans_count_cashvstpi_vw")

dbutils.widgets.text("rdh_bbl_dp_shop_trans_ratio_cashvstpi_vw", "rdh_bbl_dp_shop_trans_ratio_cashvstpi_vw")
rdh_bbl_dp_shop_trans_ratio_cashvstpi_vw = dbutils.widgets.get("rdh_bbl_dp_shop_trans_ratio_cashvstpi_vw")

dbutils.widgets.text("rdh_bbl_dp_wash_trans_count_vw", "rdh_bbl_dp_wash_trans_count_vw")
rdh_bbl_dp_wash_trans_count_vw = dbutils.widgets.get("rdh_bbl_dp_wash_trans_count_vw")