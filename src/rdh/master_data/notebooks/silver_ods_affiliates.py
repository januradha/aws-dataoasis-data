# Databricks notebook source
# DBTITLE 1,Create widgets for parameters
dbutils.widgets.text("catalog_name","new_mobilities_and_marketing")
dbutils.widgets.text("bronze_schema_name","ba_retaildatahub__d__bronze")
dbutils.widgets.text("silver_schema_name","ba_retaildatahub__d__silver")
dbutils.widgets.text("table_name","ods_affiliates")



# COMMAND ----------

# DBTITLE 1,Get values from widgets
CATALOG = dbutils.widgets.get("catalog_name")
BRONZE_SCHEMA = dbutils.widgets.get("bronze_schema_name")
SILVER_SCHEMA = dbutils.widgets.get("silver_schema_name")
TABLE_NAME = dbutils.widgets.get("table_name")

#Fully qualified name 
TABLE_NAME_FULL_BRONZE = f"{CATALOG}.{BRONZE_SCHEMA}.{TABLE_NAME}"
TABLE_NAME_FULL_SILVER = f"{CATALOG}.{SILVER_SCHEMA}.{TABLE_NAME}"

# COMMAND ----------

# DBTITLE 1,Import Statements
from delta.tables import DeltaTable
from pyspark.sql.functions import current_date

# COMMAND ----------

# DBTITLE 1,read from bronze table
df = spark.table(TABLE_NAME_FULL_BRONZE)

df = df.withColumn("date_insert", current_date()).withColumn("date_modification", current_date())

# COMMAND ----------

# DBTITLE 1,Deduplicate logic
import pyspark.sql.functions as F
from pyspark.sql.window import Window

# Deduplication
df = df.dropDuplicates(["iso_alpha3"])


# COMMAND ----------

# DBTITLE 1,Merge into silver table
delta_table = DeltaTable.forName(spark, TABLE_NAME_FULL_SILVER)

merge_condition = """
    t.iso_alpha3 = s.iso_alpha3
"""
delta_table.alias("t").merge(
    df.alias("s"),
    merge_condition
).whenMatchedUpdate(
    set = {
        "country_name": "s.country_name",
        "iso_alpha2": "s.iso_alpha2",
        "iso_alpha3": "s.iso_alpha3",
        "iso_numeric": "s.iso_numeric",
        "region": "s.region",
        "sub_region": "s.sub_region",
        "french_short_name": "s.french_short_name",
        "nom_court_ne": "s.nom_court_ne",
        "population": "s.population",
        "type_ne": "s.type_ne",
        # "date_insert": "t.date_insert",
        "date_modification": "s.date_modification"
    }
).whenNotMatchedInsertAll(
).execute()

print("Table updated: ", TABLE_NAME_FULL_SILVER)
print("Number of records: ", delta_table.toDF().count())
