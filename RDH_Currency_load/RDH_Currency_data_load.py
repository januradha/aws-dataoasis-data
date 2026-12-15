# Databricks notebook source
# DBTITLE 1,Configuration — Widgets & Parameters
import importlib
import rdh_currency_config
importlib.reload(rdh_currency_config)
from rdh_currency_config import *

# --- Compute date filter (last N months from today, inclusive) ---
from datetime import date
from dateutil.relativedelta import relativedelta

today = date.today()
start_date = (today - relativedelta(months=MONTHS_BACK - 1)).replace(day=1)
DATE_FILTER_INT = int(start_date.strftime("%Y%m%d"))



# COMMAND ----------

# DBTITLE 1,Prepare FX Rates — Unpivot & Fallback
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# =============================================================================
# Step 1: Read the wide-format FX rates table and unpivot to long format
# =============================================================================
# Columns: currency_code, year, rate_type, january..december
# We need: currency_code, year, rate_type, month (int), ytd_monthly_rate (double)
# =============================================================================

df_fx_raw = spark.table(FX_TABLE_FULL)

# Filter to relevant rate types only
df_fx_raw = df_fx_raw.filter(F.col("rate_type").isin("Moyennes Euro", "Moyennes USD"))

# Unpivot: wide → long (month columns → rows)
month_columns = [
    ("january", 1), ("february", 2), ("march", 3), ("april", 4),
    ("may", 5), ("june", 6), ("july", 7), ("august", 8),
    ("september", 9), ("october", 10), ("november", 11), ("december", 12)
]

# Build the unpivot using stack()
stack_expr = f"stack({len(month_columns)}, " + ", ".join(
    [f"{m_num}, CAST({m_col} AS DOUBLE)" for m_col, m_num in month_columns]
) + ") AS (month, ytd_monthly_rate)"

df_fx_long = df_fx_raw.select(
    "currency_code",
    F.col("year").cast("int").alias("year"),
    "rate_type",
    F.expr(stack_expr)
)

# =============================================================================
# Step 2: Apply fallback — if current month rate is NULL, use previous month
# =============================================================================
window_rate = Window.partitionBy("currency_code", "rate_type").orderBy("year", "month")

df_fx = df_fx_long.withColumn(
    "ytd_monthly_rate",
    F.coalesce(
        F.col("ytd_monthly_rate"),
        F.lag("ytd_monthly_rate", 1).over(window_rate)
    )
).filter(F.col("ytd_monthly_rate").isNotNull())

# Split into EUR and USD rate DataFrames for joining
df_fx_eur = df_fx.filter(F.col("rate_type") == "Moyennes Euro") \
    .select(
        F.col("currency_code").alias("fx_currency_code"),
        F.col("year").alias("fx_year"),
        F.col("month").alias("fx_month"),
        F.col("ytd_monthly_rate").alias("rate_EUR")
    )

df_fx_usd = df_fx.filter(F.col("rate_type") == "Moyennes USD") \
    .select(
        F.col("currency_code").alias("fx_currency_code"),
        F.col("year").alias("fx_year"),
        F.col("month").alias("fx_month"),
        F.col("ytd_monthly_rate").alias("rate_USD")
    )

# =============================================================================
# Step 3: Read country → currency mapping
# =============================================================================
df_cc = spark.table(CC_TABLE_FULL).select(
    F.col("Country_Code").alias("cc_country_code"),
    F.col("Currency_Code").alias("cc_currency_code")
)



# COMMAND ----------

# DBTITLE 1,Load transactions → transaction_update_usd_eur
# =============================================================================
# Load transactions — Last 4 months, KE & JM, with EUR/USD currency columns
# =============================================================================

# --- Read source and filter ---
df_txn = spark.table(SOURCE_TXN) \
    .filter(
        (F.col("country_code").isin(COUNTRIES)) &
        (F.col("date_comptable") >= DATE_FILTER_INT)
    )

# --- Parse date_comptable (INT yyyyMMdd) to proper date for year/month extraction ---
df_txn = df_txn.withColumn(
    "sale_date_parsed",
    F.to_date(F.col("date_comptable").cast("string"), "yyyyMMdd")
)

# --- Join country → currency mapping ---
df_txn = df_txn.join(df_cc, df_txn["country_code"] == df_cc["cc_country_code"], "left")

# --- Join EUR rates on currency_code + year + month ---
df_txn = df_txn.join(
    df_fx_eur,
    (F.col("cc_currency_code") == df_fx_eur["fx_currency_code"]) &
    (F.year("sale_date_parsed") == df_fx_eur["fx_year"]) &
    (F.month("sale_date_parsed") == df_fx_eur["fx_month"]),
    "left"
)

# --- Join USD rates on currency_code + year + month ---
df_txn = df_txn.join(
    df_fx_usd,
    (F.col("cc_currency_code") == df_fx_usd["fx_currency_code"]) &
    (F.year("sale_date_parsed") == df_fx_usd["fx_year"]) &
    (F.month("sale_date_parsed") == df_fx_usd["fx_month"]),
    "left"
)

# =============================================================================
# Add _EUR and _USD columns for all monetary fields
# Conversion formula: local_amount / ytd_monthly_rate
# =============================================================================
monetary_cols_txn = [
    "saleprice", "taxablebase", "amountdiscount", "purchansingcostitem",
    "weightedaveragecost", "amounttaxes", "salesamount", "realsalesprice",
    "loyaltybenefitamount"
]

currency_exprs = {}
for col_name in monetary_cols_txn:
    currency_exprs[f"{col_name}_eur"] = F.round(F.col(col_name).cast("double") / F.col("rate_EUR"), 6).cast("decimal(25,6)")
    currency_exprs[f"{col_name}_usd"] = F.round(F.col(col_name).cast("double") / F.col("rate_USD"), 6).cast("decimal(25,6)")

df_txn = df_txn.withColumns(currency_exprs)

# --- Select final columns: original + EUR/USD pairs + rate audit columns ---
original_cols = [
    "transactionid", "transactionlinenumber", "reference", "quantity",
    "saleprice", "saleprice_eur", "saleprice_usd",
    "taxablebase", "taxablebase_eur", "taxablebase_usd",
    "discount",
    "amountdiscount", "amountdiscount_eur", "amountdiscount_usd",
    "purchansingcostitem", "purchansingcostitem_eur", "purchansingcostitem_usd",
    "weightedaveragecost", "weightedaveragecost_eur", "weightedaveragecost_usd",
    "tax",
    "amounttaxes", "amounttaxes_eur", "amounttaxes_usd",
    "salesamount", "salesamount_eur", "salesamount_usd",
    "realsalesprice", "realsalesprice_eur", "realsalesprice_usd",
    "loyalty",
    "loyaltybenefitamount", "loyaltybenefitamount_eur", "loyaltybenefitamount_usd",
    "loyaltycustomerid", "manualdiscountapplied", "promotionapplied",
    "country_code", "date_comptable", "sale_date_parsed",
    "date_creation", "date_modification",
    "rate_EUR", "rate_USD"
]

df_txn_final = df_txn.select(*original_cols) \
    .withColumnRenamed("rate_EUR", "rate_eur_applied") \
    .withColumnRenamed("rate_USD", "rate_usd_applied")

# --- Write to target table ---
df_txn_final.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(TARGET_TXN_FULL)



# COMMAND ----------

# DBTITLE 1,Load transactionheader → transactionheader_update_usd_eur
# =============================================================================
# Load transactionheader — Last 4 months, KE & JM, with EUR/USD currency columns
# =============================================================================

# --- Read source and filter ---
df_txh = spark.table(SOURCE_TXH) \
    .filter(
        (F.col("country_code").isin(COUNTRIES)) &
        (F.col("date_comptable") >= DATE_FILTER_INT)
    )

# --- Parse date_comptable (INT yyyyMMdd) to proper date ---
df_txh = df_txh.withColumn(
    "sale_date_parsed",
    F.to_date(F.col("date_comptable").cast("string"), "yyyyMMdd")
)

# --- Join country → currency mapping ---
df_txh = df_txh.join(df_cc, df_txh["country_code"] == df_cc["cc_country_code"], "left")

# --- Join EUR rates ---
df_txh = df_txh.join(
    df_fx_eur,
    (F.col("cc_currency_code") == df_fx_eur["fx_currency_code"]) &
    (F.year("sale_date_parsed") == df_fx_eur["fx_year"]) &
    (F.month("sale_date_parsed") == df_fx_eur["fx_month"]),
    "left"
)

# --- Join USD rates ---
df_txh = df_txh.join(
    df_fx_usd,
    (F.col("cc_currency_code") == df_fx_usd["fx_currency_code"]) &
    (F.year("sale_date_parsed") == df_fx_usd["fx_year"]) &
    (F.month("sale_date_parsed") == df_fx_usd["fx_month"]),
    "left"
)

# =============================================================================
# Add _EUR and _USD columns for all monetary fields in transactionheader
# =============================================================================
monetary_cols_txh = [
    "taxablebase", "totaltax", "subtotal", "discountamount", "totalamount"
]

currency_exprs_h = {}
for col_name in monetary_cols_txh:
    currency_exprs_h[f"{col_name}_eur"] = F.round(F.col(col_name).cast("double") / F.col("rate_EUR"), 6).cast("decimal(25,6)")
    currency_exprs_h[f"{col_name}_usd"] = F.round(F.col(col_name).cast("double") / F.col("rate_USD"), 6).cast("decimal(25,6)")

df_txh = df_txh.withColumns(currency_exprs_h)

# --- Select final columns: original + EUR/USD pairs + rate audit columns ---
header_cols = [
    "transactionid", "cashierid", "poicodentt", "posid", "datesale",
    "taxablebase", "taxablebase_eur", "taxablebase_usd",
    "totaltax", "totaltax_eur", "totaltax_usd",
    "subtotal", "subtotal_eur", "subtotal_usd",
    "discountamount", "discountamount_eur", "discountamount_usd",
    "totalamount", "totalamount_eur", "totalamount_usd",
    "ispaid", "origintransactionid", "typetransaction",
    "country_code", "date_comptable", "sale_date_parsed",
    "date_creation", "date_modification",
    "rate_EUR", "rate_USD"
]

df_txh_final = df_txh.select(*header_cols) \
    .withColumnRenamed("rate_EUR", "rate_eur_applied") \
    .withColumnRenamed("rate_USD", "rate_usd_applied")

# --- Write to target table ---
df_txh_final.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable(TARGET_TXH_FULL)

