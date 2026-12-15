# Databricks notebook source
# DBTITLE 1,Consolidate all Appropriation tables with Fuel_Stock_Differences + Category
# Load centralized widgets
%run ./Appropiration_Widgets

from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from functools import reduce

# --- Configuration from Widgets ---
source_schema = dbutils.widgets.get("source_schema")
target_schema = dbutils.widgets.get("target_bronze_schema")
target_table = dbutils.widgets.get("target_bronze_table")
filter_month = dbutils.widgets.get("filter_month")

print(f"Source Schema : {source_schema}")
print(f"Target Table  : {target_table}")
print(f"Filter Month  : {filter_month}")

# --- Get all appropriation country tables ---
tables = spark.sql(f"SHOW TABLES IN {source_schema}").collect()
country_tables = [t.tableName for t in tables 
                  if t.tableName.startswith('appropriation_') 
                  and t.tableName not in ('appropriation_common_table',)]

print(f"\nFound {len(country_tables)} country tables to consolidate")

# --- Define common columns (present in all tables) ---
common_cols = [
    'SAP_PROFIT_CENTER', 'Site_name', 'FCC_solution_Release',
    'Target_POS_BOS_solution', 'POS_Installation_date', 'EFT_connected',
    'ATG_active', 'Active_sites', 'Days_without_shift_closing_Qty',
    'Days_without_closing_Icon', 'Day_without_dipping_Qty',
    'Day_without_dipping_Icon', 'Accounting_days_without_records_Qty',
    'Accounting_days_without_records_Icon', 'Number_of_days_with_connection',
    'DataTransfer_DaysWithoutData', 'DataTransfer_status',
    'country_code', 'date_comptable', 'Accounting_date'
]

# --- Pre-fetch schema for each table ---
table_schemas = {}
for tbl in country_tables:
    full_table = f"{source_schema}.{tbl}"
    table_schemas[tbl] = [f.name for f in spark.table(full_table).schema.fields]

# --- Process each table: unpivot Fuel_Stock columns into Category + Fuel_Stock_Differences ---
all_dfs = []

for tbl in country_tables:
    full_table = f"{source_schema}.{tbl}"
    table_cols = table_schemas[tbl]
    
    # Identify fuel stock columns (the ones to unpivot)
    fuel_cols = [c for c in table_cols if c.startswith('Fuel_Stock_Differences_') and c.endswith('_Qty')]
    
    # Select only common cols that exist in this table
    available_common = [c for c in common_cols if c in table_cols]
    
    # Read and filter for the specified month
    df = spark.table(full_table).filter(F.col("date_comptable").startswith(filter_month))
    
    if df.isEmpty():
        continue
    
    # Extract country code from table name
    country = tbl.replace('appropriation_', '').replace('_table', '').upper()
    
    if fuel_cols:
        # Unpivot: Fuel_Stock_Differences_Gas_Qty -> Category="GAS", Fuel_Stock_Differences=<value>
        stack_exprs = []
        for fc in fuel_cols:
            category = fc.replace('Fuel_Stock_Differences_', '').replace('_Qty', '')
            stack_exprs.append(f"'{category}', `{fc}`")
        
        stack_str = f"stack({len(fuel_cols)}, {', '.join(stack_exprs)}) as (Category, Fuel_Stock_Differences)"
        
        df_unpivoted = df.select(
            *[F.col(c) for c in available_common],
            F.expr(stack_str),
            F.lit(country).alias('Country'),
            F.current_timestamp().alias('Date_inserted')
        )
        
        # Standardize Category: UPPER, replace hyphens, remove accents, clean underscores
        df_unpivoted = df_unpivoted.withColumn(
            "Category",
            F.regexp_replace(
                F.regexp_replace(
                    F.regexp_replace(
                        F.regexp_replace(
                            F.regexp_replace(
                                F.upper(F.col("Category")),
                                "-", "_"),        # hyphen -> underscore
                            "É", "E"),             # accented É -> E
                        "_+", "_"),                # multiple underscores -> single
                    "_$", ""),                     # remove trailing underscore
                "^_", "")                          # remove leading underscore
        )
    else:
        # Tables without fuel columns - include with NULL Category and Fuel_Stock_Differences
        df_unpivoted = df.select(
            *[F.col(c) for c in available_common],
            F.lit(None).cast(StringType()).alias('Category'),
            F.lit(None).cast(StringType()).alias('Fuel_Stock_Differences'),
            F.lit(country).alias('Country'),
            F.current_timestamp().alias('Date_inserted')
        )
    
    # Rename Accounting_date to Accountable_Date
    if 'Accounting_date' in available_common:
        df_unpivoted = df_unpivoted.withColumnRenamed('Accounting_date', 'Accountable_Date')
    
    all_dfs.append(df_unpivoted)

print(f"Processed {len(all_dfs)} tables with data for month {filter_month}")

# --- Union all DataFrames ---
result_df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), all_dfs)

print(f"Total rows (only where Fuel_Stock_Differences has value): {result_df.count()}")
result_df.printSchema()
display(result_df.limit(20))

# COMMAND ----------

# DBTITLE 1,Write consolidated table to Dev bronze schema
# Drop existing table and recreate fresh
spark.sql(f"DROP TABLE IF EXISTS {target_table}")
print(f"❌ Dropped existing table: {target_table}")

# Create table fresh
result_df.write.saveAsTable(target_table)

print(f"✅ Table created successfully: {target_table}")
print(f"   Rows        : {spark.table(target_table).count()}")
print(f"   Countries   : {spark.table(target_table).select('Country').distinct().count()}")
print(f"   Categories  : {spark.table(target_table).select('Category').distinct().count()}")
print(f"   Month       : {filter_month}")

# Show distinct fuel categories
display(spark.table(target_table).select('Category').distinct().orderBy('Category'))