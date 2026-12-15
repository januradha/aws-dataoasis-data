# Databricks notebook source
# MAGIC %sql
# MAGIC
# MAGIC --drop table if exists new_mobilities_and_marketing.ba_retaildatahub__p__appropriation_silver.rdh_appro_tickets_cnt
# MAGIC
# MAGIC CREATE TABLE new_mobilities_and_marketing.ba_retaildatahub__p__appropriation_silver.rdh_appro_tickets_cnt
# MAGIC (
# MAGIC --IDENTITY SEQUENCE
# MAGIC   rdh_appro_tickets_cnt_sk BIGINT GENERATED ALWAYS AS IDENTITY COMMENT 'Surrogate key – unique sequence',
# MAGIC --DIMENSIONS
# MAGIC   site_code VARCHAR(10),
# MAGIC   poicodentt VARCHAR(10),
# MAGIC   country_code VARCHAR(10),
# MAGIC   sales_date DATE,
# MAGIC --AUDIT
# MAGIC   update_date DATE,
# MAGIC --KPIS
# MAGIC   total_tickets BIGINT,
# MAGIC   energy_tickets BIGINT,
# MAGIC   non_energy_tickets BIGINT
# MAGIC   )
# MAGIC USING DELTA;