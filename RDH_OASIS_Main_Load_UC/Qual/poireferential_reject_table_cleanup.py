# Databricks notebook source
# MAGIC %run ./widget_utils.py

# COMMAND ----------

bronze_schema = catalog_name + "." + rdh_bronze_schema_name
bronze_schema

silver_schema = catalog_name + "." + rdh_silver_schema_name
silver_schema

# COMMAND ----------

spark.sql(f"""
DELETE FROM {bronze_schema}.poireferentiel_reject pr
WHERE 
  EXISTS (
    SELECT 1
    FROM {silver_schema}.poireferentiel poi
    WHERE poi.poicodentt = pr.poicodentt
    AND pr.poicodesap != poi.poicodesap
  )
""")
