# Databricks notebook source
from delta.tables import DeltaTable
from pyspark.sql.functions import current_timestamp, row_number, col
from pyspark.sql.window import Window


catalog = "new_mobilities_and_marketing"
bronze_schema = "ba_retaildatahub__p__appropriation_bronze"
silver_schema = "ba_retaildatahub__p__appropriation_silver"

merge_keys = ["SAP_PROFIT_CENTER", "country_code", "date_comptable"]


#  Get all Bronze tables EXCEPT backup
bronze_tables_df = spark.sql(f"SHOW TABLES IN {catalog}.{bronze_schema}")

bronze_tables = [
    f"{catalog}.{bronze_schema}.{row.tableName}"
    for row in bronze_tables_df.collect()
    if "backup" not in row.tableName.lower()
]

print(f"Found {len(bronze_tables)} bronze tables (excluding backup tables)")


# Merge Function

def merge_bronze_to_silver(bronze_table):

    table_name = bronze_table.split(".")[-1]
    silver_table = f"{catalog}.{silver_schema}.{table_name}"

    print(f"\n🚀 Processing {bronze_table}")

    bronze_df = spark.table(bronze_table)



    window_spec = Window.partitionBy(*merge_keys).orderBy(col("date_comptable").desc())

    bronze_df = (
        bronze_df
        .withColumn("rn", row_number().over(window_spec))
        .filter(col("rn") == 1)
        .drop("rn")
        .withColumn("date_creation", current_timestamp())
        .withColumn("date_modification", current_timestamp())
    )



    if spark.catalog.tableExists(silver_table):

        print(f"Merging into existing table {silver_table}")

        silver_delta = DeltaTable.forName(spark, silver_table)

        condition = " AND ".join([f"t.{k} = s.{k}" for k in merge_keys])

        (
            silver_delta.alias("t")
            .merge(bronze_df.alias("s"), condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

        print(f"Successfully merged into {silver_table}")

    else:
        print(f" Creating new silver table {silver_table}")

        (
            bronze_df
            .write
            .format("delta")
            .mode("overwrite")
            .saveAsTable(silver_table)
        )

        print(f"✅ Created new silver table {silver_table}")




for bronze_table in bronze_tables:
    try:
        merge_bronze_to_silver(bronze_table)
    except Exception as e:
        print(f"Failed for {bronze_table}: {e}")