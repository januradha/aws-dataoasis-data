# Databricks notebook source
# DBTITLE 1,Load Widgets
# MAGIC %run ./Appro_Widgets

# COMMAND ----------

# DBTITLE 1,Consolidate Bronze Tables
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from functools import reduce
from delta.tables import DeltaTable

# --- Configuration from Widgets ---
source_schema = dbutils.widgets.get("source_schema")
target_table = dbutils.widgets.get("target_bronze_table")

print(f"Source Schema : {source_schema}")
print(f"Target Table  : {target_table}")

# --- Get all appropriation country tables ---
tables = spark.sql(f"SHOW TABLES IN {source_schema}").collect()
exclude_tables = ('appropriation_common_table', 'rdh_appro_tickets_cnt', 'test_trans_count')
country_tables = [t.tableName for t in tables 
                  if t.tableName.startswith('appropriation_') 
                  and t.tableName not in exclude_tables]

print(f"Found {len(country_tables)} country tables to consolidate")

# --- Define common columns (present in bronze tables) ---
common_cols = [
    'SAP_PROFIT_CENTER', 'Site_name', 'FCC_solution_Release',
    'Target_POS_BOS_solution', 'POS_Installation_date', 'EFT_connected',
    'ATG_active', 'Active_sites', 'Days_without_shift_closing_Qty',
    'Days_without_closing_Icon', 'Day_without_dipping_Qty',
    'Day_without_dipping_Icon', 'Accounting_days_without_records_Qty',
    'Accounting_days_without_records_Icon', 'Number_of_days_with_connection',
    'DataTransfer_DaysWithoutData', 'DataTransfer_status',
    'country_code', 'date_comptable'
]

# --- Pre-fetch schema for each table (once, outside loop) ---
table_schemas = {}
for tbl in country_tables:
    full_table = f"{source_schema}.{tbl}"
    table_schemas[tbl] = [f.name for f in spark.table(full_table).schema.fields]

# --- Process each table: unpivot Fuel_Stock columns into category + fuel_stock_differences ---
all_dfs = []

for tbl in country_tables:
    full_table = f"{source_schema}.{tbl}"
    table_cols = table_schemas[tbl]
    
    # Identify fuel stock columns (the ones to unpivot)
    fuel_cols = [c for c in table_cols if c.startswith('Fuel_Stock_Differences_') and c.endswith('_Qty')]
    
    # Select only common cols that exist in this table
    available_common = [c for c in common_cols if c in table_cols]
    
    # Read ALL data (no month filter)
    df = spark.table(full_table)
    
    if df.isEmpty():
        continue
    
    # Extract country code from table name
    country = tbl.replace('appropriation_', '').replace('_table', '').upper()
    
    if fuel_cols:
        # Unpivot: Fuel_Stock_Differences_Gas_Qty -> category="GAS", fuel_stock_differences=<value>
        stack_exprs = []
        for fc in fuel_cols:
            category = fc.replace('Fuel_Stock_Differences_', '').replace('_Qty', '')
            stack_exprs.append(f"'{category}', `{fc}`")
        
        stack_str = f"stack({len(fuel_cols)}, {', '.join(stack_exprs)}) as (category, fuel_stock_differences)"
        
        df_unpivoted = df.select(
            *[F.col(c) for c in available_common],
            F.expr(stack_str),
            # accountable_date = date_comptable - 1 day (business rule)
            F.date_sub(F.to_date(F.col('date_comptable'), 'yyyyMMdd'), 1).alias('accountable_date'),
            F.current_timestamp().alias('date_inserted')
        )
        
        # Standardize category: UPPER, replace hyphens, remove accents, clean underscores
        df_unpivoted = df_unpivoted.withColumn(
            "category",
            F.regexp_replace(
                F.regexp_replace(
                    F.regexp_replace(
                        F.regexp_replace(
                            F.regexp_replace(
                                F.upper(F.col("category")),
                                "-", "_"),
                            "\u00c9", "E"),
                        "_+", "_"),
                    "_$", ""),
                "^_", "")
        )
    else:
        # Tables without fuel columns - include with NULL category and fuel_stock_differences
        df_unpivoted = df.select(
            *[F.col(c) for c in available_common],
            F.lit(None).cast(StringType()).alias('category'),
            F.lit(None).cast(StringType()).alias('fuel_stock_differences'),
            # accountable_date = date_comptable - 1 day (business rule)
            F.date_sub(F.to_date(F.col('date_comptable'), 'yyyyMMdd'), 1).alias('accountable_date'),
            F.current_timestamp().alias('date_inserted')
        )
    
    all_dfs.append(df_unpivoted)

print(f"\nProcessed {len(all_dfs)} tables with data")

# --- Union all DataFrames ---
result_df = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), all_dfs)

# --- Lowercase ALL column names ---
result_df = result_df.toDF(*[c.lower() for c in result_df.columns])

print(f"Total rows to load: {result_df.count()}")

# --- Load to Bronze: Create or Merge ---
table_exists = spark.catalog.tableExists(target_table)

if not table_exists:
    result_df.write.format("delta").saveAsTable(target_table)
    print(f"\n\u2705 Created (first run): {target_table}")
else:
    delta_target = DeltaTable.forName(spark, target_table)
    match_cols = [c for c in result_df.columns if c not in ('date_comptable', 'date_inserted')]
    merge_condition = " AND ".join(
        [f"target.`{c}` <=> source.`{c}`" for c in match_cols]
    )

    delta_target.alias("target").merge(
        result_df.alias("source"),
        merge_condition
    ).whenMatchedUpdate(
        set={
            "date_comptable": "source.date_comptable",
            "date_inserted": "source.date_inserted"
        }
    ).whenNotMatchedInsertAll().execute()

    print(f"\n\u2705 Merged into: {target_table}")

# --- Stats ---
final_df = spark.table(target_table)
print(f"   Rows      : {final_df.count()}")
print(f"   Countries : {final_df.select('country_code').distinct().count()}")
print(f"   Categories: {final_df.select('category').distinct().count()}")
display(final_df.limit(10))