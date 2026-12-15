# Databricks notebook source
# MAGIC %md
# MAGIC | Silver Source Column | Gold Target Column           | Transformation / Logic                                            |
# MAGIC | -------------------- | ---------------------------- | ----------------------------------------------------------------- |
# MAGIC | `CD_PAIEMENT`        | `payment_method_code`        | `TRIM()`                                                          |
# MAGIC | `LIB_PAIEMENT`       | `payment_method_label`       | `TRIM()`                                                          |
# MAGIC | `LIB_PAIEMENTCOUR`   | `payment_method_short_label` | `TRIM()`                                                          |
# MAGIC | `CD_TYPEPAIMENT`     | `payment_type_code`          | `TRIM()`                                                          |
# MAGIC | `COUNTRY_CODE`       | `country_alpha_code`         | `TRIM()`                                                          |
# MAGIC | —                    | `payment_method_key`         | Existing key retained; new records get `MAX(key) + ROW_NUMBER()`  |
# MAGIC | —                    | `data_source`                | Hardcoded `'BBL'`                                                 |
# MAGIC | —                    | `effective_from_date`        | Existing target date if record exists; otherwise `CURRENT_DATE()` |
# MAGIC | —                    | `effective_to_date`          | `NULL`                                                            |
# MAGIC | —                    | `is_active`                  | Hardcoded `TRUE`                                                  |
# MAGIC

# COMMAND ----------

# DBTITLE 1,Import Statements
from delta.tables import DeltaTable
from datetime import date
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# DBTITLE 1,Create widgets for parameters
dbutils.widgets.text("catalog_name","new_mobilities_and_marketing")
dbutils.widgets.text("silver_schema_name","ba_retaildatahub__d__silver")
dbutils.widgets.text("gold_schema_name","ba_retaildatahub__d__gold")
dbutils.widgets.text("table_name","dim_payment_type")
dbutils.widgets.text("silver_table_name","bbl_codepaiement") # "bbl_payment_types"
current_date = date.today().isoformat()
dbutils.widgets.text("last_update_time", current_date)

# COMMAND ----------

# DBTITLE 1,Get values from widgets
CATALOG = dbutils.widgets.get("catalog_name")
SILVER_SCHEMA = dbutils.widgets.get("silver_schema_name")
GOLD_SCHEMA = dbutils.widgets.get("gold_schema_name")
TABLE_NAME = dbutils.widgets.get("table_name")
SILVER_TABLE_NAME = dbutils.widgets.get("silver_table_name")
RUN_DATE_PARAM = dbutils.widgets.get("last_update_time").strip()

#Fully qualified name 
TABLE_NAME_FULL_SILVER = f"{CATALOG}.{SILVER_SCHEMA}.{SILVER_TABLE_NAME}"
TABLE_NAME_FULL_GOLD = f"{CATALOG}.{GOLD_SCHEMA}.{TABLE_NAME}"

try:
    parsed_date = date.fromisoformat(RUN_DATE_PARAM)
    print(parsed_date)
    print(parsed_date.isoformat() != RUN_DATE_PARAM)
    if parsed_date.isoformat() != RUN_DATE_PARAM:
        raise ValueError("Expected yyyy-MM-dd")
    LOAD_DATE_VALUE = F.lit(parsed_date).cast("date")
except ValueError:
    LOAD_DATE_VALUE = F.current_date()

print(f"Load date: {LOAD_DATE_VALUE}")

# COMMAND ----------

# DBTITLE 1,UPSERT Logic - SCD Type 2

# ============================================================
# 1. Read and clean source
# ============================================================

source_df = (
    spark.table(TABLE_NAME_FULL_SILVER)
    .select(
        F.trim(F.col("CD_PAIEMENT")).alias("payment_method_code"),
        F.trim(F.col("LIB_PAIEMENT")).alias("payment_method_label"),
        F.trim(F.col("LIB_PAIEMENTCOUR")).alias(
            "payment_method_short_label"
        ),
        F.trim(F.col("CD_TYPEPAIMENT")).alias("payment_type_code"),
        F.upper(F.trim(F.col("COUNTRY_CODE"))).alias(
            "country_alpha_code"
        )
    )
    .filter(
        F.col("payment_method_code").isNotNull()
        & (F.col("payment_method_code") != "")
        & F.col("country_alpha_code").isNotNull()
        & (F.col("country_alpha_code") != "")
    )
    .dropDuplicates([
        "payment_method_code",
        "country_alpha_code"
    ])
    .withColumn("data_source", F.lit("BBL"))
)

source_df = source_df.withColumn(
    "payment_method_label",
    F.regexp_replace(
        F.col("payment_method_label"),
        "�",
        ""
    )
)

# Validate source business-key uniqueness.
source_duplicates = (
    source_df
    .groupBy("payment_method_code", "country_alpha_code")
    .count()
    .filter(F.col("count") > 1)
)

if source_duplicates.limit(1).count() > 0:
    display(source_duplicates)
    raise ValueError(
        "Source contains duplicate payment_method_code + "
        "country_alpha_code combinations."
    )


# ============================================================
# 2. Read target and validate active records
# ============================================================

target_df = spark.table(TABLE_NAME_FULL_GOLD)

target = DeltaTable.forName(
    spark, TABLE_NAME_FULL_GOLD
)

active_target = (
    target_df
    .filter(F.col("is_active") == True)
)

existing_active_duplicates = (
    active_target
    .groupBy("payment_method_code", "country_alpha_code")
    .count()
    .filter(F.col("count") > 1)
)

if existing_active_duplicates.limit(1).count() > 0:
    display(existing_active_duplicates)
    raise ValueError(
        "dim_payment_type contains multiple active records "
        "for payment_method_code + country_alpha_code."
    )


# ============================================================
# 3. Compare source with active target records
# ============================================================
#
# Business key:
# payment_method_code + country_alpha_code
#
# Tracked SCD Type 2 attributes:
# payment_method_label
# payment_method_short_label
# payment_type_code
# ============================================================

comparison = (
    source_df.alias("s")
    .join(
        active_target.alias("t"),
        (
            F.col("s.payment_method_code")
            == F.col("t.payment_method_code")
        )
        & (
            F.col("s.country_alpha_code")
            == F.col("t.country_alpha_code")
        ),
        "left"
    )
    .select(
        "s.*",
        F.col("t.payment_method_key").alias("_existing_key"),
        F.col("t.effective_from_date").alias(
            "_old_effective_from_date"
        ),
        F.col("t.payment_method_label").alias("_old_label"),
        F.col("t.payment_method_short_label").alias(
            "_old_short_label"
        ),
        F.col("t.payment_type_code").alias("_old_type_code")
    )
    .withColumn(
        "_changed",
        F.col("_existing_key").isNotNull()
        & ~(
            F.col("payment_method_label").eqNullSafe(
                F.col("_old_label")
            )
            & F.col("payment_method_short_label").eqNullSafe(
                F.col("_old_short_label")
            )
            & F.col("payment_type_code").eqNullSafe(
                F.col("_old_type_code")
            )
        )
    )
)


# ============================================================
# 4. Identify new rows and changed records
# ============================================================

new_rows = comparison.filter(
    F.col("_existing_key").isNull()
)

same_day_changes = comparison.filter(
    F.col("_changed")
    & (
        F.col("_old_effective_from_date")
        == LOAD_DATE_VALUE
    )
)

later_changes = comparison.filter(
    F.col("_changed")
    & (
        F.col("_old_effective_from_date")
        < LOAD_DATE_VALUE
    )
)


# ============================================================
# 5. Same-day changes: update existing version in place
# ============================================================

same_day_updates = same_day_changes.select(
    F.col("_existing_key").alias("payment_method_key"),
    "payment_method_label",
    "payment_method_short_label",
    "payment_type_code",
    "data_source"
)

if same_day_updates.limit(1).count() > 0:
    (
        target.alias("t")
        .merge(
            same_day_updates.alias("s"),
            """
            t.payment_method_key = s.payment_method_key
            AND t.is_active = true
            """
        )
        .whenMatchedUpdate(
            set={
                "payment_method_label":
                    F.col("s.payment_method_label"),
                "payment_method_short_label":
                    F.col("s.payment_method_short_label"),
                "payment_type_code":
                    F.col("s.payment_type_code"),
                "data_source":
                    F.col("s.data_source")
            }
        )
        .execute()
    )


# ============================================================
# 6. Later-day changes: expire old active versions
# ============================================================

later_keys = (
    later_changes
    .select(
        F.col("_existing_key").alias("payment_method_key")
    )
    .dropDuplicates()
)

if later_keys.limit(1).count() > 0:
    (
        target.alias("t")
        .merge(
            later_keys.alias("s"),
            """
            t.payment_method_key = s.payment_method_key
            AND t.is_active = true
            """
        )
        .whenMatchedUpdate(
            set={
                "effective_to_date":
                    F.date_sub(F.lit(LOAD_DATE_VALUE).cast("date"), 1),

                "is_active":
                    F.lit(False)
            }
        )
        .execute()
    )


# ============================================================
# 7. Prepare new rows and new SCD Type 2 versions
# ============================================================

to_insert = (
    new_rows.select(
        "payment_method_code",
        "payment_method_label",
        "payment_method_short_label",
        "payment_type_code",
        "country_alpha_code",
        "data_source"
    )
    .unionByName(
        later_changes.select(
            "payment_method_code",
            "payment_method_label",
            "payment_method_short_label",
            "payment_type_code",
            "country_alpha_code",
            "data_source"
        )
    )
    .dropDuplicates([
        "payment_method_code",
        "country_alpha_code"
    ])
)


# ============================================================
# 8. Generate sequential surrogate keys and insert
# ============================================================

if to_insert.limit(1).count() > 0:

    max_key = (
        spark.table(TABLE_NAME_FULL_GOLD)
        .agg(
            F.coalesce(
                F.max("payment_method_key"),
                F.lit(0)
            ).alias("max_key")
        )
        .first()["max_key"]
    )

    key_window = Window.orderBy(
        "payment_method_code",
        "country_alpha_code"
    )

    inserts = (
        to_insert
        .withColumn(
            "payment_method_key",
            (
                F.row_number().over(key_window)
                + F.lit(max_key)
            ).cast("int")
        )
        .withColumn(
            "effective_from_date",
            LOAD_DATE_VALUE
        )
        .withColumn(
            "effective_to_date",
            F.lit(None).cast("date")
        )
        .withColumn(
            "is_active",
            F.lit(True)
        )
        .select(
            "payment_method_key",
            "payment_method_code",
            "payment_method_label",
            "payment_method_short_label",
            "payment_type_code",
            "country_alpha_code",
            "data_source",
            "effective_from_date",
            "effective_to_date",
            "is_active"
        )
    )

    (
        inserts.write
        .format("delta")
        .mode("append")
        .saveAsTable(TABLE_NAME_FULL_GOLD)
    )


# ============================================================
# 8. Validate final target
# ============================================================

df_gold = spark.table(TABLE_NAME_FULL_GOLD)

duplicate_active = (
    df_gold
    .filter(F.col("is_active") == True)
    .groupBy(
        "payment_method_code",
        "country_alpha_code"
    )
    .count()
    .filter(F.col("count") > 1)
)

if duplicate_active.limit(1).count() > 0:
    display(duplicate_active)
    raise ValueError(
        "Multiple active records found for "
        "payment_method_code + country_alpha_code."
    )

print(
    f"SCD Type 2 load completed successfully: "
    f"{TABLE_NAME_FULL_GOLD}"
)

display(
    df_gold
    .orderBy(
        "payment_method_code",
        "country_alpha_code",
        "effective_from_date"
    )
)

# COMMAND ----------

# DBTITLE 1,DATA VLIADATION
count = spark.table(TABLE_NAME_FULL_SILVER).count()

print(f"Count: {count}")

# COMMAND ----------

# DBTITLE 1,DATA VLIADATION
count = spark.table(TABLE_NAME_FULL_GOLD).count()

print(f"Count: {count}")

# COMMAND ----------

# DBTITLE 1,DATA VLIADATION
df = spark.table(TABLE_NAME_FULL_SILVER)

df.printSchema()

# COMMAND ----------

# DBTITLE 1,DATA VLIADATION
df = spark.table(TABLE_NAME_FULL_GOLD)

df.printSchema()

# COMMAND ----------

# DBTITLE 1,DATA VLIADATION
df = spark.table(TABLE_NAME_FULL_GOLD)

df.show(truncate=False)

# COMMAND ----------

# DBTITLE 1,DATA VLIADATION
df = spark.table(TABLE_NAME_FULL_SILVER)

df.show(truncate=False)
