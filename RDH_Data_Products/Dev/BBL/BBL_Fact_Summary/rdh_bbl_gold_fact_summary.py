# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE MATERIALIZED VIEW new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_rdh_bbl_summary (
# MAGIC     CD_STATIONSAP VARCHAR(10) COLLATE UTF8_BINARY,
# MAGIC     sale_date DATE,
# MAGIC     fuel_ticket_count BIGINT,
# MAGIC     nonfuel_ticket_count BIGINT,
# MAGIC     mixed_ticket_count BIGINT,
# MAGIC     loyalty_card_count BIGINT,
# MAGIC     Total_NonFuel_HT DECIMAL(10, 2),
# MAGIC     Total_NonFuel_TTC DECIMAL(10, 2),
# MAGIC     Total_Fuel_HT DECIMAL(20, 2),
# MAGIC     Total_Fuel_TTC DECIMAL(20, 2),
# MAGIC     Total_Fuel_Volume DECIMAL(10, 2),
# MAGIC     Total_NonFuel_Quantity DECIMAL(10, 2)
# MAGIC   )
# MAGIC    AS
# MAGIC SELECT
# MAGIC   CD_STATIONSAP,
# MAGIC   sale_date,
# MAGIC   fuel_ticket_count,
# MAGIC   nonfuel_ticket_count,
# MAGIC   mixed_ticket_count,
# MAGIC   loyalty_card_count,
# MAGIC   Total_NonFuel_HT,
# MAGIC   Total_NonFuel_TTC,
# MAGIC   Total_Fuel_HT,
# MAGIC   Total_Fuel_TTC,
# MAGIC   Total_Fuel_Volume,
# MAGIC   Total_NonFuel_Quantity
# MAGIC FROM
# MAGIC   new_mobilities_and_marketing.ba_retaildatahub__d__silver.fact_rdh_bbl_summary

# COMMAND ----------

# MAGIC %sql
# MAGIC REFRESH MATERIALIZED VIEW new_mobilities_and_marketing.ba_retaildatahub__d__gold.fact_rdh_bbl_summary