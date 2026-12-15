# Databricks notebook source
# MAGIC %sql
# MAGIC DROP VIEW IF EXISTS new_mobilities_and_marketing.ba_retaildatahub__p__appropriation_gold.rdh_appro_tickets_cnt_vw;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW new_mobilities_and_marketing.ba_retaildatahub__p__appropriation_gold.rdh_appro_tickets_cnt_vw AS
# MAGIC SELECT
# MAGIC site_code as sap_profit_centre,
# MAGIC poicodentt as ntt_site_number,
# MAGIC country_code,
# MAGIC sales_date,
# MAGIC total_tickets,
# MAGIC energy_tickets,
# MAGIC non_energy_tickets,
# MAGIC update_date as last_updated_date
# MAGIC from new_mobilities_and_marketing.ba_retaildatahub__p__appropriation_silver.rdh_appro_tickets_cnt;