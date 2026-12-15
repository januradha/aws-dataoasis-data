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
dbutils.widgets.text("table_name","gb_product_link")
dbutils.widgets.text("bbl_bronze_table_name","gb_bbl_product_link")
dbutils.widgets.text("oasis_bronze_table_name","gb_oasis_product_link")

# COMMAND ----------

# DBTITLE 1,Get values from widgets
##### TABLE Details #########
CATALOG = dbutils.widgets.get("catalog_name")
BRONZE_SCHEMA = dbutils.widgets.get("bronze_schema_name")
SILVER_SCHEMA = dbutils.widgets.get("silver_schema_name")
OASIS_TABLE_NAME = dbutils.widgets.get("oasis_bronze_table_name")
BBL_TABLE_NAME = dbutils.widgets.get("bbl_bronze_table_name")
TABLE_NAME = dbutils.widgets.get("table_name")

#Fully qualified name 
OASIS_TABLE_NAME_FULL_BRONZE = f"{CATALOG}.{BRONZE_SCHEMA}.{OASIS_TABLE_NAME}"
BBL_TABLE_NAME_FULL_BRONZE = f"{CATALOG}.{BRONZE_SCHEMA}.{BBL_TABLE_NAME}"
TABLE_NAME_FULL_SILVER = f"{CATALOG}.{SILVER_SCHEMA}.{TABLE_NAME}"

print(f"OASIS BRONZE Table name: {OASIS_TABLE_NAME_FULL_BRONZE}")
print(f"BBL BRONZE Table name: {BBL_TABLE_NAME_FULL_BRONZE}")
print(f"SILVER Table name: {TABLE_NAME_FULL_SILVER}")

# COMMAND ----------

spark.sql(f"TRUNCATE TABLE {TABLE_NAME_FULL_SILVER}")

# COMMAND ----------

# DBTITLE 1,read from bronze table
df = spark.table(BBL_TABLE_NAME_FULL_BRONZE)

df = df.withColumn("date_insert", current_date()).withColumn("date_modification", current_date())

df = spark.table(OASIS_TABLE_NAME_FULL_BRONZE)

df = df.withColumn("date_insert", current_date()).withColumn("date_modification", current_date())

# COMMAND ----------

# Show all column names
columns = spark.table(OASIS_TABLE_NAME_FULL_BRONZE).columns

print(columns)

# COMMAND ----------

# Show all column names
columns = spark.table(BBL_TABLE_NAME_FULL_BRONZE).columns

print(columns)

# COMMAND ----------

spark.table('OASIS_TABLE_NAME_FULL_BRONZE').describe()

# COMMAND ----------

# DBTITLE 1,Read Source for Merge into silver table
# ============================================================
# 1. READ BRONZE TABLES
# ============================================================

oasis_df = spark.table(OASIS_TABLE_NAME_FULL_BRONZE)
bbl_df = spark.table(BBL_TABLE_NAME_FULL_BRONZE)


# ============================================================
# 2. SELECT AND ALIGN OASIS COLUMNS
# ============================================================

oasis_df = oasis_df.select(
    F.col("GN5").cast("string").alias("GN5"),
    F.col("Niveau_5_-_FR").cast("string").alias("Niveau_5_-_FR"),
    F.col("Level_5_-_EN").cast("string").alias("Level_5_-_EN"),
    F.col("ON3").cast("string").alias("ON3"),
    F.col("O_Niveau_3_-_FR").cast("string").alias("O_Niveau_3_-_FR"),
    F.col("O_Level_3_-_EN").cast("string").alias("O_Level_3_-_EN"),
    F.lit(None).cast("string").alias("BN6"),
    F.lit(None).cast("string").alias("B_Niveau_6")
)


# ============================================================
# 3. SELECT AND ALIGN BBL COLUMNS
# ============================================================

bbl_df = bbl_df.select(
    F.col("GN5").cast("string").alias("GN5"),
    F.col("Niveau_5_-_FR").cast("string").alias("Niveau_5_-_FR"),
    F.col("Level_5_-_EN").cast("string").alias("Level_5_-_EN"),
    F.lit(None).cast("string").alias("ON3"),
    F.lit(None).cast("string").alias("O_Niveau_3_-_FR"),
    F.lit(None).cast("string").alias("O_Level_3_-_EN"),
    F.col("BN6").cast("string").alias("BN6"),
    F.col("B_Niveau_6").cast("string").alias("B_Niveau_6")
)


# ============================================================
# 4. UNION ALL
# ============================================================

df = oasis_df.unionByName(bbl_df)

print("OASIS records:", oasis_df.count())
print("BBL records:", bbl_df.count())
print("Combined records:", df.count())

display(df)



# COMMAND ----------

# DBTITLE 1,Verify column name
try:
    # Actual Delta table schema
    spark.table(TABLE_NAME_FULL_SILVER).printSchema()
    # DataFrame schema
    df.printSchema()
except:
    pass

# COMMAND ----------

# DBTITLE 1,Merge into silver table

# ============================================================
# 1. DEFINE MERGE KEYS AND MAPPING COLUMNS
# ============================================================

merge_keys = [
    "GN5",
    "ON3",
    "BN6"
]

mapping_columns = [
    "ON3",
    "O_Niveau_3_-_FR",
    "O_Level_3_-_EN",
    "BN6",
    "B_Niveau_6"
]

# ============================================================
# 2. CHECK DUPLICATES IN SOURCE
# ============================================================

df_duplicates = (
    df.groupBy(*merge_keys)
      .count()
      .filter(F.col("count") > 1)
)

print("Duplicate source keys:", df_duplicates.count())

# ============================================================
# 3. CONSOLIDATE SOURCE ROWS
#    Keep one row per merge key and preserve non-null mappings
# ============================================================

df_deduplicated = (
    df.groupBy(*merge_keys)
      .agg(
          *[
              F.first(F.col(c), ignorenulls=True).alias(c)
              for c in df.columns
              if c not in merge_keys
          ]
      )
)

print("Source count before:", df.count())
print("Source count after:", df_deduplicated.count())

# ============================================================
# 4. MERGE INTO SILVER DELTA TABLE
# ============================================================

delta_table = DeltaTable.forName(
    spark,
    TABLE_NAME_FULL_SILVER
)

merge_condition = " AND ".join(
    [f"t.`{key}` <=> s.`{key}`" for key in merge_keys]
)

print(merge_condition)

update_set = {
    f"`{c}`": f"coalesce(s.`{c}`, t.`{c}`)"
    for c in mapping_columns
}

(
    delta_table.alias("t")
    .merge(
        df_deduplicated.alias("s"),
        merge_condition
    )
    .whenMatchedUpdate(set=update_set)
    .whenNotMatchedInsertAll()
    .execute()
)

print("Silver table updated:", TABLE_NAME_FULL_SILVER)
print("Silver record count:", delta_table.toDF().count())


# COMMAND ----------

count = spark.table(OASIS_TABLE_NAME_FULL_BRONZE).count()

print(f"Count: {count}")

# COMMAND ----------

# DBTITLE 1,VALIDATION
df = spark.table(OASIS_TABLE_NAME_FULL_BRONZE)

df.show(truncate=False)

# COMMAND ----------

# DBTITLE 1,VALIDATION
count = spark.table(BBL_TABLE_NAME_FULL_BRONZE).count()

print(f"Count: {count}")

# COMMAND ----------

# DBTITLE 1,VALIDATION
df = spark.table(BBL_TABLE_NAME_FULL_BRONZE)

df.show(truncate=False)

# COMMAND ----------

# DBTITLE 1,VALIDATION
count = spark.table(TABLE_NAME_FULL_SILVER).count()

print(f"Count: {count}")

# COMMAND ----------

# DBTITLE 1,VALIDATION
df = spark.table(TABLE_NAME_FULL_SILVER)

df.show(truncate=False)
