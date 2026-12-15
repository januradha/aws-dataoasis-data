# Databricks notebook source
# DBTITLE 1,IMPORT
from functools import reduce
import unicodedata
import re
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql import types as T

# COMMAND ----------

def normalize_col(col_name):
    return re.sub(r'[éèêë]', 'e', col_name.lower())

def clean_column(col_name):
    # remove accents
    col_name = unicodedata.normalize("NFKD", col_name).encode("ascii", "ignore").decode()
    col_name = normalize_col(col_name)
    # replace invalid characters with underscore
    col_name = re.sub(r"[ ,;{}()\n\t=]+", "_", col_name)
    # remove any remaining non-alphanumeric/underscore
    col_name = re.sub(r"[^\w]", "", col_name)
    # remove leading/trailing underscores
    return col_name.strip("_")

# COMMAND ----------

# DBTITLE 1,Schema and DDL Contract Helpers
def sql_type_for_field(field):
    """Standardize Spark field types into explicit silver SQL types."""
    data_type = field.dataType
    if isinstance(data_type, T.StringType):    return "STRING"
    if isinstance(data_type, T.BooleanType):   return "BOOLEAN"
    if isinstance(data_type, T.TimestampType): return "TIMESTAMP"
    if isinstance(data_type, T.DateType):      return "DATE"
    if isinstance(data_type, (T.ByteType, T.ShortType, T.IntegerType, T.LongType)):
        return "BIGINT"
    if isinstance(data_type, (T.FloatType, T.DoubleType)):
        return "DOUBLE"
    if isinstance(data_type, T.DecimalType):
        return f"DECIMAL({data_type.precision},{data_type.scale})"
    if isinstance(data_type, (T.ArrayType, T.MapType, T.StructType)):
        return data_type.simpleString().upper()
    raise ValueError(f"Unsupported type for silver contract: {field.name} -> {data_type.simpleString()}")


def apply_renames(df, rename_map):
    """Rename columns in a DataFrame according to rename_map."""
    if not rename_map:
        return df
    return df.select(*[
        F.col(f"`{col_name}`").alias(rename_map.get(col_name, col_name))
        for col_name in df.columns
    ])


def get_base_contract_fields(source_fqn, config, columns_to_drop=None):
    """Build the explicit target schema contract from the current source schema,
    excluding specified junk columns."""
    rename_map = config.get("rename_map", {})
    source_schema = spark.table(source_fqn).schema
    columns_to_drop = columns_to_drop or set()

    contract_fields = []
    seen_names = set()
    for field in source_schema.fields:
        if field.name in columns_to_drop:
            continue
        target_name = rename_map.get(field.name, field.name)
        if target_name in seen_names:
            raise ValueError(
                f"Duplicate target column '{target_name}' after rename_map for table '{source_fqn}'."
            )
        seen_names.add(target_name)
        contract_fields.append((target_name, sql_type_for_field(field)))
    return contract_fields


def get_contract_fields(source_fqn, config, columns_to_drop=None, include_rejection_reason=False):
    """Build full silver contract including audit columns."""
    contract_fields = list(get_base_contract_fields(source_fqn, config, columns_to_drop))
    if include_rejection_reason:
        contract_fields.append(("rejection_reason", "STRING"))
    contract_fields.append(("created_date", "TIMESTAMP"))
    contract_fields.append(("updated_date", "TIMESTAMP"))
    return contract_fields


def build_create_table_sql(target_fqn, contract_fields):
    columns_sql = ",\n  ".join([f"`{col_name}` {data_type}" for col_name, data_type in contract_fields])
    return f"CREATE TABLE IF NOT EXISTS {target_fqn} (\n  {columns_sql}\n) USING DELTA"


def actual_table_signature(target_fqn):
    return [(field.name, sql_type_for_field(field)) for field in spark.table(target_fqn).schema.fields]


def ensure_table_matches_contract(target_fqn, contract_fields):
    """Auto-create or validate an existing silver table against the expected contract."""
    expected_signature = [(col_name, data_type.upper()) for col_name, data_type in contract_fields]
    if not spark.catalog.tableExists(target_fqn):
        ddl_sql = build_create_table_sql(target_fqn, contract_fields)
        print(f"  Silver table missing — auto-creating: {target_fqn}")
        spark.sql(ddl_sql)
        return None
    actual_signature = actual_table_signature(target_fqn)
    if actual_signature != expected_signature:
        display(pd.DataFrame(expected_signature, columns=["expected_column", "expected_type"]))
        display(pd.DataFrame(actual_signature, columns=["actual_column", "actual_type"]))
        raise ValueError(
            f"Schema contract mismatch for {target_fqn}. Update the DDL contract explicitly before loading."
        )
    return None


def cast_df_to_contract(df, contract_fields):
    """Cast DataFrame columns to match the silver contract types."""
    source_columns = set(df.columns)
    select_exprs = []
    for col_name, data_type in contract_fields:
        if col_name not in source_columns:
            raise ValueError(f"Required source column '{col_name}' is missing from the prepared bronze DataFrame.")
        select_exprs.append(F.col(f"`{col_name}`").cast(data_type).alias(col_name))
    return df.select(*select_exprs)

# COMMAND ----------

# DBTITLE 1,Data Cleaning Helpers
@F.udf(T.StringType())
def strip_accents(text):
    """Transliterate accented/diacritical characters to ASCII equivalents."""
    if text is None:
        return None
    nfkd = unicodedata.normalize("NFKD", text)
    return "".join(ch for ch in nfkd if not unicodedata.combining(ch))


def transliterate_string_columns(df):
    """Apply accent stripping to every STRING column in the DataFrame."""
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, T.StringType)]
    exprs = {col_name: strip_accents(F.col(f"`{col_name}`")) for col_name in string_cols}
    return df.withColumns(exprs)


def clean_excel_na_values(df):
    """Replace literal '#N/A' and similar strings with NULL across all STRING columns."""
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, T.StringType)]
    exprs = {
        col_name: F.when(
            F.upper(F.trim(F.col(f"`{col_name}`"))).isin("#N/A", "#N/A N/A", "#NA", "#REF!", "#VALUE!", "N/A"),
            F.lit(None).cast(T.StringType()),
        ).otherwise(F.col(f"`{col_name}`"))
        for col_name in string_cols
    }
    return df.withColumns(exprs)


def strip_hidden_whitespace(df):
    """Remove leading/trailing whitespace, newlines, and non-breaking spaces from all STRING columns."""
    string_cols = [f.name for f in df.schema.fields if isinstance(f.dataType, T.StringType)]
    exprs = {}
    for col_name in string_cols:
        cleaned = F.trim(
            F.regexp_replace(
                F.regexp_replace(F.col(f"`{col_name}`"), r"[\r\n]", ""),
                "\u00A0", " ",
            )
        )
        exprs[col_name] = F.when(cleaned == "", F.lit(None).cast(T.StringType())).otherwise(cleaned)
    return df.withColumns(exprs)


def dedup_keep_most_complete(df, merge_keys):
    """For rows sharing the same merge key(s), keep the row with the fewest NULLs."""
    all_cols = df.columns
    null_count_expr = sum(
        F.when(F.col(f"`{c}`").isNull(), F.lit(1)).otherwise(F.lit(0))
        for c in all_cols
    )
    df_ranked = df.withColumn("_null_count", null_count_expr)
    from pyspark.sql.window import Window
    w = Window.partitionBy(*[F.col(f"`{k}`") for k in merge_keys]).orderBy(
        F.col("_null_count").asc(),
        *[F.col(f"`{c}`").asc_nulls_last() for c in all_cols if c != "_null_count"],
    )
    return df_ranked.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") == 1).drop("_null_count", "_rn")

# COMMAND ----------

# DBTITLE 1,Key Validation Helpers
def build_null_key_condition(df, merge_keys):
    """Build a filter condition that matches rows with NULL or blank merge keys."""
    schema_by_name = {field.name: field.dataType for field in df.schema.fields}
    conditions = []
    for key in merge_keys:
        key_condition = F.col(f"`{key}`").isNull()
        if isinstance(schema_by_name[key], T.StringType):
            key_condition = key_condition | (F.trim(F.col(f"`{key}`")) == "")
        conditions.append(key_condition)
    return reduce(lambda left, right: left | right, conditions)


def assert_no_null_keys(df, merge_keys, table_name):
    """Raise ValueError if any merge key is NULL or blank."""
    invalid_df = df.filter(build_null_key_condition(df, merge_keys))
    if invalid_df.limit(1).count() > 0:
        display(invalid_df.limit(20))
        raise ValueError(f"Null or blank merge key detected for table '{table_name}' on keys {merge_keys}.")


def assert_no_duplicate_keys(df, merge_keys, table_name):
    """Raise ValueError if duplicate merge keys exist."""
    duplicate_keys_df = (
        df.groupBy(*[F.col(f"`{key}`") for key in merge_keys])
          .count()
          .filter(F.col("count") > 1)
    )
    if duplicate_keys_df.limit(1).count() > 0:
        display(duplicate_keys_df.limit(20))
        raise ValueError(f"Duplicate merge key detected for table '{table_name}' on keys {merge_keys}.")

# COMMAND ----------

# DBTITLE 1,Merge Upsert Helper
def merge_upsert_to_target(df, target_fqn, merge_keys):
    """
    Upsert merge (no deletes):
      * matched keys   -> updated (created_date preserved, updated_date refreshed)
      * new keys       -> inserted (both created_date and updated_date set to now)
    """
    source_df = df.withColumns({"updated_date": F.current_timestamp()})
    temp_view = f"_tmp_{target_fqn.split('.')[-1]}"
    source_df.createOrReplaceTempView(temp_view)

    source_cols = [c for c in source_df.columns if c not in ("created_date", "updated_date")]

    update_set = ", ".join(
        [f"target.`{c}` = source.`{c}`" for c in source_cols]
        + ["target.`updated_date` = source.`updated_date`"]
    )

    insert_cols = source_cols + ["created_date", "updated_date"]
    insert_col_list = ", ".join([f"`{c}`" for c in insert_cols])
    insert_val_list = ", ".join(
        [f"source.`{c}`" for c in source_cols]
        + ["current_timestamp()", "source.`updated_date`"]
    )

    merge_condition = " AND ".join([f"target.`{k}` = source.`{k}`" for k in merge_keys])
    merge_sql = f"""
    MERGE INTO {target_fqn} AS target
    USING {temp_view} AS source
    ON {merge_condition}
    WHEN MATCHED THEN UPDATE SET {update_set}
    WHEN NOT MATCHED THEN INSERT ({insert_col_list}) VALUES ({insert_val_list})
    """
    spark.sql(merge_sql)
