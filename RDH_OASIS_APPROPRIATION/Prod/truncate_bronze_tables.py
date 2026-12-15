# Databricks notebook source
# Truncate the single consolidated bronze table
table = "new_mobilities_and_marketing.ba_retaildatahub__p__bronze.appropriation_consolidated"

try:
    print(f"Truncating {table} ...")
    spark.sql(f"TRUNCATE TABLE {table}")
    print(f"Successfully truncated {table}")
except Exception as e:
    print(f"Failed to truncate {table}: {e}")