# Databricks notebook source
# DBTITLE 1,Widgets
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable
import json

dbutils.widgets.text("table_name", "")
# Optional: bronze table name when it differs from the silver table name (empty = same as table_name)
dbutils.widgets.text("bronze_table_name", "")
dbutils.widgets.text("json_file", "")
dbutils.widgets.text("primary_keys", "")
dbutils.widgets.text("catalog_name", "")
dbutils.widgets.text("bronze_schema", "")
dbutils.widgets.text("silver_schema", "")
dbutils.widgets.text("apps_bucket", "")
dbutils.widgets.text("json_folder", "")

# Optional prod-compatibility settings (empty = current behaviour), to reproduce
# /Shared/RDH_OASIS_Main_Load_UC/UC_dataoasis_s3_to_bronze + UC_dataoasis_bronze_to_silver:
# dedup_keys               : columns for the 'latest date_comptable' dedup window (default = primary_keys)
# float_columns            : columns parsed as FLOAT first (prod bronze stores amounts as FloatType)
# round_to_integer_columns : columns cast to DECIMAL(10,0) (prod: TRY_CAST(amount AS NUMERIC))
dbutils.widgets.text("dedup_keys", "")
dbutils.widgets.text("float_columns", "")
dbutils.widgets.text("round_to_integer_columns", "")

# COMMAND ----------

# DBTITLE 1,Read widget values and build table names
table_name = dbutils.widgets.get("table_name")
bronze_table_name = dbutils.widgets.get("bronze_table_name").strip() or table_name
json_file = dbutils.widgets.get("json_file")

primary_keys = [
    key.strip()
    for key in dbutils.widgets.get("primary_keys").split(",")
    if key.strip()
]

catalog_name = dbutils.widgets.get("catalog_name")
bronze_schema = dbutils.widgets.get("bronze_schema")
silver_schema = dbutils.widgets.get("silver_schema")
apps_bucket = dbutils.widgets.get("apps_bucket")
json_folder = dbutils.widgets.get("json_folder")

def _csv_list(name):
    return [c.strip() for c in dbutils.widgets.get(name).split(",") if c.strip()]

dedup_keys = _csv_list("dedup_keys") or primary_keys
float_columns = {c.lower() for c in _csv_list("float_columns")}
round_to_integer_columns = {c.lower() for c in _csv_list("round_to_integer_columns")}

if not table_name:
    raise ValueError("Job parameter 'table_name' is missing or empty.")

if not primary_keys:
    raise ValueError("Job parameter 'primary_keys' is missing or empty.")

bronze_table = f"{catalog_name}.{bronze_schema}.{bronze_table_name}"
silver_table = f"{catalog_name}.{silver_schema}.{table_name}"
json_path = f"{apps_bucket}/{json_folder.rstrip('/')}/{json_file}"

print(f"Table        : {table_name}")
print(f"JSON         : {json_file}")
print(f"Primary Keys : {primary_keys}")
print(f"Dedup Keys   : {dedup_keys}")
print(f"Float cols   : {sorted(float_columns)}")
print(f"Round-0 cols : {sorted(round_to_integer_columns)}")
print(f"Bronze       : {bronze_table}")
print(f"Silver       : {silver_table}")
print(f"JSON Path    : {json_path}")

# COMMAND ----------

# DBTITLE 1,Read bronze and map columns
json_content = spark.read.text(json_path).collect()

config = json.loads(
    "\n".join(row["value"] for row in json_content)
)

column_mapping = config["columns"]

# Optional per-column timestamp formats, e.g.
# {"AccountingDate": "MM/dd/yyyy HH:mm:ss"}
# Columns not listed keep the default try_cast behaviour.
timestamp_formats = {
    k.lower(): v
    for k, v in config.get("timestamp_formats", {}).items()
}

bronze_df = spark.table(bronze_table)
silver_df = spark.table(silver_table)

silver_types = {
    field.name: field.dataType
    for field in silver_df.schema.fields
}

# Select only columns available in Bronze (case-insensitive: some bronze tables use COUNTRY_CODE / DATE_COMPTABLE)
bronze_cols_lc = {c.lower(): c for c in bronze_df.columns}
src_df = bronze_df.select(
    *[
        F.col(f"`{bronze_cols_lc[source_column.lower()]}`").alias(target_column)
        for target_column, source_column in column_mapping.items()
        if source_column.lower() in bronze_cols_lc
    ]
)

# Safely cast according to Silver datatype
for column, data_type in silver_types.items():

    if column not in src_df.columns:
        continue

    target_type = data_type.simpleString()

    if column.lower() in float_columns or column.lower() in round_to_integer_columns:
        # Prod compatibility: value goes through FLOAT (prod bronze FloatType),
        # optionally rounded to a whole number (prod TRY_CAST(... AS NUMERIC) = DECIMAL(10,0)).
        value_expr = f"try_cast(CAST(`{column}` AS STRING) AS FLOAT)"
        if column.lower() in round_to_integer_columns:
            value_expr = f"try_cast({value_expr} AS DECIMAL(10,0))"
        src_df = src_df.withColumn(
            column,
            F.expr(f"try_cast({value_expr} AS {target_type})")
        )

    elif data_type.typeName() in (
        "byte",
        "short",
        "integer",
        "long",
        "float",
        "double"
    ):
        src_df = src_df.withColumn(
            column,
            F.expr(
                f"""
                try_cast(
                    CASE
                        WHEN TRIM(CAST(`{column}` AS STRING)) = '*'
                        THEN '0'
                        ELSE CAST(`{column}` AS STRING)
                    END
                    AS {target_type}
                )
                """
            )
        )

    elif (
        data_type.typeName() == "timestamp"
        and column.lower() in timestamp_formats
    ):
        # Parse string timestamps with explicit format
        # (plain try_cast returns NULL for e.g. 09/19/2026 00:00:00)
        src_df = src_df.withColumn(
            column,
            F.expr(
                f"try_to_timestamp(CAST(`{column}` AS STRING), "
                f"'{timestamp_formats[column.lower()]}')"
            )
        )

    else:
        src_df = src_df.withColumn(
            column,
            F.expr(
                f"try_cast(`{column}` AS {target_type})"
            )
        )

# Remove records with missing primary keys
for key in primary_keys:
    src_df = src_df.filter(
        F.col(key).isNotNull()
    )

# Keep latest record for each primary key
# Auto-detect the existing accounting date column:
#   sales -> date_comptable | stock & margin -> Date_compatable
src_cols_lc = {c.lower(): c for c in src_df.columns}
order_by_column = next(
    (
        src_cols_lc[c]
        for c in ("date_comptable", "date_compatable")
        if c in src_cols_lc
    ),
    None
)

if order_by_column is None:
    raise ValueError(
        "No date_comptable / Date_compatable column found "
        f"in mapped columns: {src_df.columns}"
    )

print(f"Dedup order  : {order_by_column} DESC")

window_spec = Window.partitionBy(
    *dedup_keys
).orderBy(
    F.col(order_by_column).desc()
)

src_df = (
    src_df
    .withColumn("_rn", F.row_number().over(window_spec))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

print(f"Records prepared: {src_df.count()}")

# COMMAND ----------

# DBTITLE 1,Add audit columns and align to silver schema
silver_columns = silver_df.columns

# Resolve audit column names case-insensitively
# (sales: date_creation / S&M: Date_creation)
silver_cols_lc = {c.lower(): c for c in silver_columns}
creation_col = silver_cols_lc.get("date_creation")
modification_col = silver_cols_lc.get("date_modification")

# Add audit columns
if creation_col:
    src_df = src_df.withColumn(
        creation_col,
        F.current_timestamp()
    )

if modification_col:
    src_df = src_df.withColumn(
        modification_col,
        F.current_timestamp()
    )

# Add columns existing in Silver but missing from Bronze/JSON
for column in silver_columns:

    if column not in src_df.columns:

        src_df = src_df.withColumn(
            column,
            F.lit(None).cast(silver_types[column])
        )

# Match Silver column order
src_df = src_df.select(*silver_columns)

print(f"Final records to merge: {src_df.count()}")

# COMMAND ----------

# DBTITLE 1,Merge into silver
delta_table = DeltaTable.forName(
    spark,
    silver_table
)

merge_condition = " AND ".join(
    [
        f"t.`{key}` = s.`{key}`"
        for key in primary_keys
    ]
)

primary_keys_lc = [k.lower() for k in primary_keys]

update_columns = [
    column
    for column in silver_columns
    if column.lower() not in primary_keys_lc
    and column != creation_col
]

update_map = {
    column: f"s.`{column}`"
    for column in update_columns
}

if modification_col:
    update_map[modification_col] = "current_timestamp()"

insert_map = {
    column: f"s.`{column}`"
    for column in silver_columns
}

if creation_col:
    insert_map[creation_col] = "current_timestamp()"

if modification_col:
    insert_map[modification_col] = "current_timestamp()"

(
    delta_table.alias("t")
    .merge(
        src_df.alias("s"),
        merge_condition
    )
    .whenMatchedUpdate(
        set=update_map
    )
    .whenNotMatchedInsert(
        values=insert_map
    )
    .execute()
)

print(f"Successfully merged {table_name} into Silver")