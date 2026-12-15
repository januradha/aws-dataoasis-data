# Databricks notebook source
# DBTITLE 1,Imports and Configuration
from pyspark.sql import functions as F
from pyspark.sql.types import *
from delta.tables import DeltaTable

# --------------- widgets ---------------
dbutils.widgets.text("catalog_name",   "new_mobilities_and_marketing")
dbutils.widgets.text("silver_schema",  "ba_retaildatahub__d__silver")
dbutils.widgets.text("gold_schema",    "ba_retaildatahub__d__gold")
dbutils.widgets.text("load_start_date", "2026-01-01")

catalog   = dbutils.widgets.get("catalog_name")
silver    = dbutils.widgets.get("silver_schema")
gold      = dbutils.widgets.get("gold_schema")
load_start_date = dbutils.widgets.get("load_start_date")  # payments on/after this date are loaded

# Fully-qualified table names
oasis_payment_tbl  = f"{catalog}.{silver}.transactionpayment"
oasis_header_tbl   = f"{catalog}.{silver}.transactionheader"
bbl_payment_tbl    = f"{catalog}.{silver}.bbl_paiements"
gold_fact_tbl      = f"{catalog}.{gold}.fact_payments"

print(f"OASIS payment : {oasis_payment_tbl}")
print(f"OASIS header  : {oasis_header_tbl}")
print(f"BBL payment   : {bbl_payment_tbl}")
print(f"Gold target   : {gold_fact_tbl}")
print(f"Load from     : {load_start_date}")

# COMMAND ----------

# DBTITLE 1,OASIS source – transactionpayment + transactionheader
# OASIS: transactionpayment LEFT JOIN transactionheader

tp = spark.table(oasis_payment_tbl).alias("tp")
th = spark.table(oasis_header_tbl).alias("th")

oasis_df = (
    tp.join(
        th,
        (F.col("tp.transactionid") == F.col("th.transactionid"))
        & (F.col("tp.country_code") == F.col("th.country_code")),
        "left",
    )
    .filter(F.col("tp.datepayment") >= F.to_timestamp(F.lit(load_start_date)))
    .select(
        F.col("tp.paymentid").alias("payment_id"),
        F.col("tp.transactionid").alias("transaction_id"),
        F.col("tp.meanspaymentid").alias("payment_method_code"),
        F.col("tp.amount").cast("double").alias("payment_amount_incl_tax"),
        F.col("tp.amount_usd").cast("double").alias("payment_amount_incl_tax_usd"),
        F.col("tp.amount_eur").cast("double").alias("payment_amount_incl_tax_eur"),
        F.col("tp.datepayment").cast("date").alias("payment_date"),
        F.date_format("tp.datepayment", "HH:mm:ss").alias("payment_time"),
        F.col("tp.datepayment").alias("payment_datetime"),
        F.col("tp.country_code").alias("country_alpha_code"),
        F.col("th.poicodentt").alias("station_code"),
        F.col("th.posid").alias("register_id"),
        F.lit(None).cast("string").alias("card_id"),
        F.lit(None).cast("string").alias("authorization_number"),
        F.lit(None).cast("long").alias("transaction_number"),
        F.lit(None).cast("long").alias("terminal_number"),
        F.lit(None).cast("timestamp").alias("transaction_monitored_at"),
        F.lit(None).cast("long").alias("batch_number"),
        F.col("tp.date_creation").alias("record_added_at"),
        F.col("tp.meanspaymentname").alias("payment_method_name"),
        F.lit("OASIS").alias("data_source"),
        F.col("tp.date_modification").alias("last_update_time"),
    )
)

print(f"OASIS records: {oasis_df.count()}")

# COMMAND ----------

# DBTITLE 1,BBL source – bbl_paiements
# BBL: bbl_paiements

bbl = spark.table(bbl_payment_tbl)

bbl_df = bbl.filter(F.col("DT_TICKETVTE") >= F.to_timestamp(F.lit(load_start_date))).select(
    F.col("CLE").alias("payment_id"),
    F.col("CD_TICKET").alias("transaction_id"),
    F.col("CD_PAIEMENT").alias("payment_method_code"),
    F.col("MT_PAIEMENT_TTC").cast("double").alias("payment_amount_incl_tax"),
    F.col("MT_PAIEMENT_TTC_usd").cast("double").alias("payment_amount_incl_tax_usd"),
    F.col("MT_PAIEMENT_TTC_eur").cast("double").alias("payment_amount_incl_tax_eur"),
    F.col("DT_TICKETVTE").cast("date").alias("payment_date"),
    F.date_format("DT_TICKETVTE", "HH:mm:ss").alias("payment_time"),
    F.col("DT_TICKETVTE").alias("payment_datetime"),
    F.col("COUNTRY_CODE").alias("country_alpha_code"),
    F.col("CD_STATIONSAP").alias("station_code"),
    F.col("CD_IDCAISSE").alias("register_id"),
    F.col("CD_CARDID").alias("card_id"),
    F.col("CD_NUM_AUTORISATION").alias("authorization_number"),
    F.col("CD_NUM_TRANSACTION").alias("transaction_number"),
    F.col("CD_NUM_TERMINAL").alias("terminal_number"),
    F.col("DT_TRANSACTION_MON").alias("transaction_monitored_at"),
    F.col("CD_NUM_LOT").alias("batch_number"),
    F.col("DT_AJOUT").alias("record_added_at"),
    F.lit(None).cast("string").alias("payment_method_name"),
    F.lit("BBL").alias("data_source"),
    F.col("date_modification").alias("last_update_time"),
)

print(f"BBL records: {bbl_df.count()}")

# COMMAND ----------

# DBTITLE 1,Union sources and enforce NOT NULL constraints

# Union OASIS + BBL and enforce NOT NULL constraints

union_df = oasis_df.unionByName(bbl_df)

# Filter out rows that violate NOT NULL requirements
not_null_cols = [
    "payment_id",
    "transaction_id",
    "payment_method_code",
    "payment_date",
    "payment_time",
    "payment_datetime",
    "country_alpha_code",
    "station_code",
    "last_update_time",
]

filter_cond = F.lit(True)
for col_name in not_null_cols:
    filter_cond = filter_cond & F.col(col_name).isNotNull()

fact_df = union_df.filter(filter_cond)

total   = union_df.count()
valid   = fact_df.count()
dropped = total - valid

print(f"Total rows after union : {total:,}")
print(f"Valid rows             : {valid:,}")
print(f"Dropped (NULL in NOT-NULL col): {dropped:,}")

# COMMAND ----------

# DBTITLE 1,Write to Gold fact_payments table
# Write to Gold – MERGE on payment_id + data_source

target_columns = [
    "payment_id", "transaction_id", "payment_method_code",
    "payment_amount_incl_tax", "payment_amount_incl_tax_usd",
    "payment_amount_incl_tax_eur",
    "payment_date", "payment_time", "payment_datetime",
    "country_alpha_code", "station_code",
    "register_id", "card_id", "authorization_number",
    "transaction_number", "terminal_number",
    "transaction_monitored_at", "batch_number",
    "record_added_at", "payment_method_name",
    "data_source", "last_update_time",
]

fact_df = fact_df.select(*target_columns)

# Truncate and reload (full overwrite, no duplicates on re-run)
# payment_key is IDENTITY – auto-generated on insert, so we exclude it
spark.sql(f"TRUNCATE TABLE {gold_fact_tbl}")

fact_df.createOrReplaceTempView("_fact_payments_staging")
cols = ", ".join(target_columns)
spark.sql(f"INSERT INTO {gold_fact_tbl} ({cols}) SELECT * FROM _fact_payments_staging")

row_count = spark.table(gold_fact_tbl).count()
print(f"Full overwrite completed into {gold_fact_tbl}")
print(f"Total rows loaded: {row_count:,}")