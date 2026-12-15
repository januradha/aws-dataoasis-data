# Databricks notebook source
# =========================
# CONFIG
# =========================

dbutils.widgets.text("catalog_name","new_mobilities_and_marketing")
catalog_name = dbutils.widgets.get("catalog_name")

dbutils.widgets.text("rdh_silver_schema_name","ba_retaildatahub__a__silver")
rdh_silver_schema_name = dbutils.widgets.get("rdh_silver_schema_name")

dbutils.widgets.text("rdh_gold_schema_name","ba_retaildatahub__a__gold")
rdh_gold_schema_name = dbutils.widgets.get("rdh_gold_schema_name")