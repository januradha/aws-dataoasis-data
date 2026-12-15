# Databricks notebook source
# MAGIC %run ./widget_utils.py

# COMMAND ----------

bronze_schema = catalog_name + "." + rdh_bronze_schema_name
bronze_schema

# COMMAND ----------

tables = [
    "article",
    "cashier",
    "poireferentiel",
    "promotionsale",
    "transactionpayment",
    "transactions",
    "transactionheader"
]

for table in tables:
    spark.sql(f"TRUNCATE TABLE {bronze_schema}.{table}")