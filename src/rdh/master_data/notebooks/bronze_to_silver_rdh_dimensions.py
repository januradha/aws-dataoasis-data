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

# Optional prod-compatibility setting (empty = primary_keys):
# columns for the 'latest date_comptable' dedup window. Prod UC_dataoasis_bronze_to_silver
# dedups cashier by cashierid only and article by reference only, but merges on the primary keys.
dbutils.widgets.text("dedup_keys", "")

# COMMAND ----------

# DBTITLE 1,Read widget values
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

dedup_keys = [
    key.strip()
    for key in dbutils.widgets.get("dedup_keys").split(",")
    if key.strip()
] or primary_keys
print(f"Primary keys: {primary_keys} | Dedup keys: {dedup_keys}")

# COMMAND ----------

# DBTITLE 1,Build table names and JSON path
bronze_table = f"{catalog_name}.{bronze_schema}.{bronze_table_name}"
silver_table = f"{catalog_name}.{silver_schema}.{table_name}"

json_path = f"{apps_bucket}/{json_folder}/{json_file}"

# COMMAND ----------

# DBTITLE 1,Load JSON mapping and select bronze columns
json_content = spark.read.text(json_path).collect()

config = json.loads(
    "\n".join(row["value"] for row in json_content)
)

column_mapping = config["columns"]

bronze_df = spark.table(bronze_table)
# Derived columns (e.g. dealer, assigned in a later cell) may be absent from bronze
bronze_cols = {c.lower() for c in bronze_df.columns}

src_df = bronze_df.select(
    *[
        F.col(source_column).alias(target_column)
        for target_column, source_column in column_mapping.items()
        if source_column.lower() in bronze_cols
    ]
)

# COMMAND ----------

# DBTITLE 1,Filter nulls and dedup by primary keys
if "COUNTRY_CODE" in [c.upper() for c in src_df.columns]:
    src_df = src_df.filter(
        F.col("COUNTRY_CODE").isNotNull()
        & (F.trim(F.col("COUNTRY_CODE")) != "")
    )

for key in primary_keys:
    src_df = src_df.filter(
        F.col(key).isNotNull()
        & (F.trim(F.col(key).cast("string")) != "")
    )

if "DATE_COMPTABLE" in [c.upper() for c in src_df.columns]:
    window_spec = Window.partitionBy(
        *dedup_keys
    ).orderBy(
        F.col("DATE_COMPTABLE").desc()
    )

    src_df = (
        src_df
        .withColumn("_rn", F.row_number().over(window_spec))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

# COMMAND ----------

# DBTITLE 1,Reject invalid records to silver reject table
# Reject rules per table (moved from bronze to silver).
# Rejected rows go to {silver_schema}.{table_name}_reject and are excluded from the merge.
# Silver reject tables use the same columns as the old bronze reject tables:
#   poireferentiel_reject: poicodentt, poicodesap, country_code, date_comptable, dealer
#   cashier_reject       : cashierid, cashiername, poicodesap, country_code, date_comptable
reject_rules = {
    "poireferentiel": {
        "valid": F.col("poicodesap").isNotNull() & (F.length(F.col("poicodesap")) == 10),
        "reason": "poicodesap is NULL or length != 10",
    },
    "cashier": {
        "valid": F.col("poicodesap").isNotNull() & (F.length(F.col("poicodesap")) == 10),
        "reason": "poicodesap is NULL or length != 10",
    },
    # "article": rule to be defined
}

# Dev (__d__) table names -> same rule; reject table keeps the short name
# (e.g. oasis_poireferential -> {silver_schema}.poireferentiel_reject)
reject_table_aliases = {
    "oasis_poireferential": "poireferentiel",
    "oasis_cashier": "cashier",
}
rule_key = reject_table_aliases.get(table_name, table_name)

if rule_key in reject_rules:
    rule = reject_rules[rule_key]
    reject_table = f"{catalog_name}.{silver_schema}.{rule_key}_reject"

    reject_df = src_df.filter(~rule["valid"])
    src_df = src_df.filter(rule["valid"])

    # Align to the reject table schema (same columns/types as the bronze reject tables).
    # Columns not present in src_df (e.g. dealer, assigned later) are written as NULL.
    reject_schema = spark.table(reject_table).schema
    reject_cols = {c.lower(): c for c in reject_df.columns}
    reject_df = reject_df.select(*[
        F.expr(f"try_cast(`{reject_cols[f.name.lower()]}` AS {f.dataType.simpleString()})").alias(f.name)
        if f.name.lower() in reject_cols
        else F.lit(None).cast(f.dataType).alias(f.name)
        for f in reject_schema.fields
    ])

    reject_count = reject_df.count()
    if reject_count > 0:
        reject_df.write.format("delta").mode("append").saveAsTable(reject_table)

    print(f"Rejected rows written to {reject_table}: {reject_count} (reason: {rule['reason']})")
    print(f"Valid rows proceeding to merge: {src_df.count()}")
else:
    print(f"No reject rule for '{table_name}' - all rows proceed to merge")

# COMMAND ----------

# DBTITLE 1,Assign dealer labels for poireferentiel
# For poireferentiel only: assign sequential dealer labels per poicodesap.
# Each distinct poicodentt within a poicodesap gets "Dealer 1", "Dealer 2", etc.
# (Logic moved from the old UC_dataoasis_s3_to_bronze.py bronze notebook.)
if table_name in ("poireferentiel", "oasis_poireferential"):
    dealer_window = Window.partitionBy("poicodesap").orderBy("poicodentt")

    src_df = (
        src_df
        .withColumn(
            "dealer",
            F.concat(
                F.lit("Dealer "),
                F.dense_rank().over(dealer_window)
            )
        )
    )

    print("Dealer labels assigned to poireferentiel rows")

# COMMAND ----------

delta_table = DeltaTable.forName(spark, silver_table)

update_columns = [
    column
    for column in column_mapping.keys()
    if column not in primary_keys
]

merge_condition = " AND ".join(
    f"t.`{key}` = s.`{key}`"
    for key in primary_keys
)

update_map = {
    column: f"s.`{column}`"
    for column in update_columns
}

update_map["date_modification"] = "current_date()"

insert_map = {
    column: f"s.`{column}`"
    for column in column_mapping.keys()
}

insert_map["date_creation"] = "current_date()"
insert_map["date_modification"] = "current_date()"

(
    delta_table.alias("t")
    .merge(
        src_df.alias("s"),
        merge_condition
    )
    .whenMatchedUpdate(set=update_map)
    .whenNotMatchedInsert(values=insert_map)
    .execute()
)