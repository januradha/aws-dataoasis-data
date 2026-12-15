# Databricks notebook source
# DBTITLE 1,Load Common Utilities
# MAGIC %run ../../../shared/common_utils

# COMMAND ----------

# DBTITLE 1,Widget Parameters
dbutils.widgets.text("catalog_name", "new_mobilities_and_marketing", "Catalog Name")
dbutils.widgets.text("bronze_schema_name", "ba_retaildatahub__d__bronze", "Bronze Schema")
dbutils.widgets.text("silver_schema_name", "ba_retaildatahub__d__silver", "Silver Schema")

# COMMAND ----------

# DBTITLE 1,Configuration
CATALOG = dbutils.widgets.get("catalog_name").strip()
BRONZE_SCHEMA = dbutils.widgets.get("bronze_schema_name").strip()
SILVER_SCHEMA = dbutils.widgets.get("silver_schema_name").strip()

def bronze_fqn(table_name):
    return f"{CATALOG}.{BRONZE_SCHEMA}.{table_name}"

def silver_fqn(table_name):
    return f"{CATALOG}.{SILVER_SCHEMA}.{table_name}"

# CODO: generic CSV overflow columns (c0-c102) + numeric-header columns
_COLUMNS_TO_DROP = {
    *(f"c{i}" for i in range(103)),
    "79", "124", "122", "857", "70", "71", "72", "74",
}

TABLE_CONFIG = {
    "codo_stations": {
        "merge_keys": ["code_implant"],
        "dedup_strategy": "keep_most_complete",  # source CSV has duplicate rows with #N/A vs real values
    },
}

print(f"Bronze schema   : {CATALOG}.{BRONZE_SCHEMA}")
print(f"Silver schema   : {CATALOG}.{SILVER_SCHEMA}")
print(f"Tables to process ({len(TABLE_CONFIG)}):")
for t, cfg in TABLE_CONFIG.items():
    print(f"  - {t}  (merge keys: {cfg['merge_keys']})")

# COMMAND ----------

# DBTITLE 1,Execute Silver Loads
results = []


def process_table(table_name, config):
    current_bronze_fqn = bronze_fqn(table_name)
    current_silver_fqn = silver_fqn(table_name)
    merge_keys = config["merge_keys"]

    print(f"\n{'=' * 80}")
    print(f"Processing bronze source  : {current_bronze_fqn}")
    print(f"Processing silver target  : {current_silver_fqn}")
    print(f"Merge keys               : {merge_keys}")
    print(f"{'=' * 80}")

    bronze_df = spark.table(current_bronze_fqn)
    prepared_df = apply_renames(bronze_df, config.get("rename_map", {}))
    base_contract = get_base_contract_fields(current_bronze_fqn, config, _COLUMNS_TO_DROP)
    prepared_df = cast_df_to_contract(prepared_df, base_contract)

    # ---- Data cleaning pipeline (order matters) ----
    prepared_df = clean_excel_na_values(prepared_df)
    prepared_df = strip_hidden_whitespace(prepared_df)
    prepared_df = transliterate_string_columns(prepared_df)

    # ---- CODO-specific dedup: keep most complete row per merge key ----
    if config.get("dedup_strategy") == "keep_most_complete":
        before_count = prepared_df.count()
        prepared_df = dedup_keep_most_complete(prepared_df, merge_keys)
        after_count = prepared_df.count()
        if before_count != after_count:
            print(f"  Dedup: {before_count} -> {after_count} rows (dropped {before_count - after_count} duplicates)")

    assert_no_null_keys(prepared_df, merge_keys, table_name)
    assert_no_duplicate_keys(prepared_df, merge_keys, table_name)
    ensure_table_matches_contract(current_silver_fqn, get_contract_fields(current_bronze_fqn, config, _COLUMNS_TO_DROP))

    merge_upsert_to_target(prepared_df, current_silver_fqn, merge_keys)
    return [{
        "table": table_name,
        "target": current_silver_fqn,
        "status": "SUCCESS",
        "load_mode": "upsert_merge",
        "notes": "Primary key validated; null/duplicate key checks enforced",
    }]


for tbl_name, tbl_config in TABLE_CONFIG.items():
    try:
        results.extend(process_table(tbl_name, tbl_config))
    except Exception as e:
        error_msg = str(e)
        print(f"FAILED: {tbl_name} -> {error_msg[:500]}")
        results.append({
            "table": tbl_name,
            "target": silver_fqn(tbl_name),
            "status": "FAILED",
            "load_mode": "upsert_merge",
            "notes": error_msg[:500],
        })

# COMMAND ----------

# DBTITLE 1,Summary Report
summary_df = pd.DataFrame(results)

print("\n" + "=" * 80)
print(f"  BRONZE -> SILVER LOAD SUMMARY (CODO)")
print("=" * 80)

succeeded = sum(1 for r in results if r["status"] == "SUCCESS")
failed = sum(1 for r in results if r["status"] == "FAILED")

print(f"  Result rows : {len(results)}")
print(f"  Succeeded   : {succeeded}")
print(f"  Failed      : {failed}")
print("")

display(summary_df)

if failed > 0:
    failed_tables = [r["table"] for r in results if r["status"] == "FAILED"]
    raise RuntimeError(
        f"Load failed for {failed} target(s): {failed_tables}. Review the logs above."
    )

