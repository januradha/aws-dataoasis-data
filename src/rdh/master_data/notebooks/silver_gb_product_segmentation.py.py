# Databricks notebook source
# DBTITLE 1,Import Statements
from delta.tables import DeltaTable
from pyspark.sql.functions import current_date
import pyspark.sql.functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# DBTITLE 1,Create Widgets for parameters
dbutils.widgets.text("catalog_name","new_mobilities_and_marketing")
dbutils.widgets.text("bronze_schema_name","ba_retaildatahub__d__bronze")
dbutils.widgets.text("silver_schema_name","ba_retaildatahub__d__silver")
dbutils.widgets.text("table_name","gb_product_segmentation")
dbutils.widgets.text("bronze_table_name","gb_product_segmentation")

# COMMAND ----------

# DBTITLE 1,Get values from widgets
##### TABLE Details #########
CATALOG = dbutils.widgets.get("catalog_name")
BRONZE_SCHEMA = dbutils.widgets.get("bronze_schema_name")
SILVER_SCHEMA = dbutils.widgets.get("silver_schema_name")
TABLE_NAME = dbutils.widgets.get("table_name")
BRONZE_TABLE_NAME = dbutils.widgets.get("bronze_table_name")

#Fully qualified name 
TABLE_NAME_FULL_BRONZE = f"{CATALOG}.{BRONZE_SCHEMA}.{BRONZE_TABLE_NAME}"
TABLE_NAME_FULL_SILVER = f"{CATALOG}.{SILVER_SCHEMA}.{TABLE_NAME}"
print(f"BRONZE Table name: {TABLE_NAME_FULL_BRONZE}")
print(f"SILVER Table name: {TABLE_NAME_FULL_SILVER}")

# COMMAND ----------

# DBTITLE 1,read from bronze table
df = spark.table(TABLE_NAME_FULL_BRONZE)

df = df.withColumn("date_insert", current_date()).withColumn("date_modification", current_date())

# COMMAND ----------

# Show all column names
spark.table(TABLE_NAME_FULL_BRONZE).columns

# COMMAND ----------

# DBTITLE 1,Deduplicate logic
# Deduplication
gn_columns = [col_name for col_name in df.columns if col_name.startswith("GN")]

df = df.dropDuplicates(gn_columns)
display(df)


# COMMAND ----------

try:
    # Actual Delta table schema
    spark.table(TABLE_NAME_FULL_SILVER).printSchema()
    # DataFrame schema
    df.printSchema()
except:
    pass

# COMMAND ----------

# DBTITLE 1,Merge into silver table
delta_table = DeltaTable.forName(spark, TABLE_NAME_FULL_SILVER)

# Merge condition using all GN columns
merge_condition = """
    t.GN1 = s.GN1
    AND t.GN2 = s.GN2
    AND t.GN3 = s.GN3
    AND t.GN4 = s.GN4
    AND t.GN5 = s.GN5
"""

# Update non-key columns; preserve original column names
delta_table.alias("t").merge(
    df.alias("s"),
    merge_condition
).whenMatchedUpdate(
    set={
        "Niveau_1_-_FR": "s.`Niveau_1_-_FR`",
        "Leve_1_-_EN": "s.`Leve_1_-_EN`",
        "Niveau_2_-_FR": "s.`Niveau_2_-_FR`",
        "Level_2_-_EN": "s.`Level_2_-_EN`",
        "Niveau_3_-_FR": "s.`Niveau_3_-_FR`",
        "Level_3_-_EN": "s.`Level_3_-_EN`",
        "Niveau_4_-_FR": "s.`Niveau_4_-_FR`",
        "Level_4_-_EN": "s.`Level_4_-_EN`",
        "Niveau_5_-_FR": "s.`Niveau_5_-_FR`",
        "Level_5_-_EN": "s.`Level_5_-_EN`"
    }
).whenNotMatchedInsertAll(
).execute()

print("Table updated: ", TABLE_NAME_FULL_SILVER)
print("Number of records: ", delta_table.toDF().count())

# COMMAND ----------

count = spark.table(TABLE_NAME_FULL_BRONZE).count()

print(f"Count: {count}")

# COMMAND ----------

df = spark.table(TABLE_NAME_FULL_BRONZE)

df.show(truncate=False)

# COMMAND ----------

count = spark.table(TABLE_NAME_FULL_SILVER).count()

print(f"Count: {count}")

# COMMAND ----------

df = spark.table(TABLE_NAME_FULL_SILVER)

df.show(truncate=False)
