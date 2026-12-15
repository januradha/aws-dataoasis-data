# Databricks notebook source
# DBTITLE 1,Title
# MAGIC %md
# MAGIC # Bronze to Silver — SDA
# MAGIC
# MAGIC Ingests SDA bronze tables into the silver layer with schema contract enforcement, data quality rules, and sapcode business validation.

# COMMAND ----------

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

# SDA: SharePoint system/compliance fields — confirmed 100% null junk from bronze validation
_COLUMNS_TO_DROP = {
    "edit", "complianceflags", "compliancetag", "compliancetagwrittentime", "compliancetaguserid",
}

TABLE_CONFIG = {
    "sda_stations": {
        "merge_keys": ["id"],
        "rename_map": {"linktitlenomenu": "sapcode"},
        "business_rule_set": "sda_sapcode",
        "reject_table": "reject_sda_stations",
    },
}

print(f"Bronze schema   : {CATALOG}.{BRONZE_SCHEMA}")
print(f"Silver schema   : {CATALOG}.{SILVER_SCHEMA}")
print(f"Tables to process ({len(TABLE_CONFIG)}):")
for t, cfg in TABLE_CONFIG.items():
    print(f"  - {t}  (merge keys: {cfg['merge_keys']}, \n\t business_rule_set : {cfg['business_rule_set']}, \n\t reject_table: {cfg['reject_table']})")


# COMMAND ----------

# DBTITLE 1,SDA Sapcode Business Rules
def split_sda_valid_and_reject(df):
    """Apply SDA sapcode business rules"""
    affiliate_normalized = F.upper(F.trim(F.col("affiliate")))
    sapcode_normalized = F.trim(F.col("sapcode"))

    rejection_reason = (
        F.when((F.col("sapcode").isNull()) | (sapcode_normalized == ""), F.lit("NULL_SAPCODE"))
         .when(
             (affiliate_normalized == "CHINA-TSR")
             & (F.length(sapcode_normalized) > 10),
             F.lit("CHINA_TSR_SAPCODE_GT_10"),
         )
         .when(
             (affiliate_normalized == "SAUDI ARABIA")
             & (F.length(sapcode_normalized) != 10),
             F.lit("SAUDI_ARABIA_INVALID_LENGTH"),
         )
         .when(
             (affiliate_normalized != "CHINA-TSR")
             & (affiliate_normalized != "SAUDI ARABIA")
             & (F.length(sapcode_normalized) != 10),
             F.lit("INVALID_SAPCODE_LENGTH"),
         )
         .when(
             (affiliate_normalized != "CHINA-TSR")
             & (affiliate_normalized != "SAUDI ARABIA")
             & (~sapcode_normalized.rlike(r"^[A-Za-z]{2}[A-Za-z0-9]{8}$")),
             F.lit("INVALID_SAPCODE_PATTERN"),
         )
    )

    evaluated_df = df.withColumns({"rejection_reason": rejection_reason})
    base_valid_df = evaluated_df.filter(F.col("rejection_reason").isNull()).drop("rejection_reason")
    base_reject_df = evaluated_df.filter(F.col("rejection_reason").isNotNull())

    duplicate_sapcodes_df = (
        base_valid_df.filter(F.col("sapcode").isNotNull() & (F.col("sapcode") != ""))
                     .groupBy("sapcode")
                     .count()
                     .filter(F.col("count") > 1)
                     .select("sapcode")
    )

    duplicate_reject_df = (
        base_valid_df.join(duplicate_sapcodes_df, on="sapcode", how="inner")
                     .withColumns({"rejection_reason": F.lit("DUPLICATE_SAPCODE")})
    )

    final_valid_df = base_valid_df.join(duplicate_sapcodes_df, on="sapcode", how="left_anti")
    final_reject_df = base_reject_df.unionByName(duplicate_reject_df.select(*base_reject_df.columns))
    return final_valid_df, final_reject_df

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

    assert_no_null_keys(prepared_df, merge_keys, table_name)
    assert_no_duplicate_keys(prepared_df, merge_keys, table_name)
    ensure_table_matches_contract(current_silver_fqn, get_contract_fields(current_bronze_fqn, config, _COLUMNS_TO_DROP))

    # SDA sapcode business rules
    print(config.get("business_rule_set"))
    if config.get("business_rule_set") == "sda_sapcode":
        valid_df, reject_df = split_sda_valid_and_reject(prepared_df)
        reject_table = config["reject_table"]
        reject_target_fqn = silver_fqn(reject_table)

        ensure_table_matches_contract(
            reject_target_fqn,
            get_contract_fields(current_bronze_fqn, config, _COLUMNS_TO_DROP, include_rejection_reason=True),
        )

        merge_upsert_to_target(valid_df, current_silver_fqn, merge_keys)
        merge_upsert_to_target(reject_df, reject_target_fqn, merge_keys)

        return [
            {
                "table": table_name,
                "target": current_silver_fqn,
                "status": "SUCCESS",
                "load_mode": "upsert_merge",
                "notes": "SDA business validation applied; valid rows only",
            },
            {
                "table": reject_table,
                "target": reject_target_fqn,
                "status": "SUCCESS",
                "load_mode": "upsert_merge",
                "notes": "SDA rejected rows synced with rejection reasons",
            },
        ]

    merge_upsert_to_target(prepared_df, current_silver_fqn, merge_keys)
    return [{
        "table": table_name,
        "target": current_silver_fqn,
        "status": "SUCCESS",
        "load_mode": "upsert_merge",
        "notes": "Primary key validated; null/duplicate key checks enforced",
    }]


print(TABLE_CONFIG.items())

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
print(f"  BRONZE -> SILVER LOAD SUMMARY (SDA)")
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

# COMMAND ----------

from pyspark.sql import functions as F

table_name = (
    "new_mobilities_and_marketing."
    "ba_retaildatahub__d__silver.sda_stations"
)

# Actual schema
actual_df = spark.table(table_name)

print("Actual Silver table schema:")
actual_df.printSchema()

actual_schema = {
    field.name: field.dataType.simpleString()
    for field in actual_df.schema.fields
}

print("Actual columns and data types:")
display(
    spark.createDataFrame(
        [
            (column, data_type)
            for column, data_type in actual_schema.items()
        ],
        ["column_name", "actual_data_type"]
    )
)

