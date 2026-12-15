# Databricks notebook source
# DBTITLE 1,RDH Gold Fact Transactions - Production Daily Loader
# RDH Data Product | fact_transactions | Daily Silver-to-Gold MERGE
# Production release candidate: review deployment settings and run an idempotency test.
# Run using Databricks Workflows with load_mode=INCREMENTAL, lookback_days=60,
# source_selection=BOTH; ensure only one writer to the IDENTITY Gold table.
# The window is [processing_date - 59 days, processing_date + 1 day) for 60 days.
# Source timestamps are station-local; align Spark session timezone with data contract.
# Note: Source date filters do not capture OASIS corrections older than the window.

# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# Based on the validated RDH fact_transactions implementation.
# Default: INCREMENTAL, rolling 60 calendar days including today.
# HISTORY remains available for controlled manual backfill.
# Each MERGE commits independently; reruns use the same natural key and update only changes.

from datetime import date, timedelta
from pyspark.sql import functions as F
from delta.tables import DeltaTable

# COMMAND ----------

# DBTITLE 1,1 - Widgets and execution configuration
def ensure_widget(name, default, choices=None):
    try:
        dbutils.widgets.get(name)
    except Exception:
        if choices:
            dbutils.widgets.dropdown(name, default, choices)
        else:
            dbutils.widgets.text(name, default)

ensure_widget("catalog", "new_mobilities_and_marketing")
ensure_widget("silver_schema", "ba_retaildatahub__d__silver")
ensure_widget("gold_schema", "ba_retaildatahub__d__gold")
ensure_widget("bbl_source_table", "bbl_tickets")
ensure_widget("oasis_source_table", "oasis_transactionheader")
ensure_widget("poi_source_table", "oasis_poireferential")
ensure_widget("target_table", "fact_transactions")
ensure_widget("load_mode", "INCREMENTAL", ["HISTORY", "INCREMENTAL"])
ensure_widget("start_date", "2026-02-01")
ensure_widget("end_date", "2026-08-23")
ensure_widget("lookback_days", "60")
ensure_widget("fail_on_empty_source", "true", ["true", "false"])
ensure_widget("source_selection", "BOTH", ["BOTH", "BBL", "OASIS"])

catalog = dbutils.widgets.get("catalog")
silver_schema = dbutils.widgets.get("silver_schema")
gold_schema = dbutils.widgets.get("gold_schema")
load_mode = dbutils.widgets.get("load_mode").upper()
source_selection = dbutils.widgets.get("source_selection").upper()
lookback_days = int(dbutils.widgets.get("lookback_days"))
fail_on_empty_source = dbutils.widgets.get("fail_on_empty_source").lower() == "true"
if source_selection not in ("BOTH", "BBL", "OASIS"):
    raise ValueError("Invalid source_selection")

bbl_table = f"{catalog}.{silver_schema}.{dbutils.widgets.get('bbl_source_table')}"
oasis_table = f"{catalog}.{silver_schema}.{dbutils.widgets.get('oasis_source_table')}"
poi_table = f"{catalog}.{silver_schema}.{dbutils.widgets.get('poi_source_table')}"
target_table = f"{catalog}.{gold_schema}.{dbutils.widgets.get('target_table')}"

if load_mode == "HISTORY":
    range_start = date.fromisoformat(dbutils.widgets.get("start_date"))
    range_end_exclusive = date.fromisoformat(dbutils.widgets.get("end_date")) + timedelta(days=1)
    if range_start >= range_end_exclusive:
        raise ValueError("Invalid HISTORY range")
elif load_mode == "INCREMENTAL":
    if not 1 <= lookback_days <= 365:
        raise ValueError("lookback_days must be between 1 and 365")
    processing_date = spark.sql("SELECT current_date() AS d").first()["d"]
    range_start = processing_date - timedelta(days=lookback_days - 1)
    range_end_exclusive = processing_date + timedelta(days=1)
else:
    raise ValueError(f"Unsupported load_mode: {load_mode}")

# Derive casts from the existing Gold DDL; never insert the IDENTITY column.
gold_fields = [f for f in spark.table(target_table).schema.fields if f.name != "transaction_key"]
field_names = [f.name for f in gold_fields]
if "last_update_time" not in field_names or "poicodentt" not in field_names:
    raise ValueError("Gold target schema is missing required fields")

print(f"Mode: {load_mode} | Sources: {source_selection} | Range: {range_start} to {range_end_exclusive} (exclusive)")
print("Spark session timezone:", spark.conf.get("spark.sql.session.timeZone"))
print("Empty source is an error:", fail_on_empty_source)
print(f"BBL: {bbl_table} | OASIS: {oasis_table} | POI: {poi_table}")
print(f"Gold: {target_table}")

# COMMAND ----------

# DBTITLE 1,2 -  Silver to Gold mappings
bbl_mapping = {
    "transaction_id": "CLE",
    "station_code": "CD_STATIONSAP",
    "transaction_datetime": "DT_TICKETVTE",
    "total_amount_incl_tax": "MT_TICKET_TTC",
    "cashier_id": "CD_CAISSIER",
    "transaction_type": "CD_TYPETICKET",
    "discount_amount": "MT_REMISE_HORSCARB_TTC",
    "country_alpha_code": "COUNTRY_CODE",
    "ticket_number": "CD_TICKET",
    "line_count": "NB_LIGNES",
    "fuel_volume_liters": "VOL_CARBURANT_L",
    "fuel_amount_incl_tax": "MT_CARBURANT_TTC",
    "non_fuel_amount_incl_tax": "MT_HORSCARB_TTC",
    "register_id": "CD_IDCAISSE",
    "ticket_nature_code": "CD_NATURETICKET",
    "payment_method_code": "CD_PAIEMENT",
    "pump_number": "CD_NO_POMPE",
    "nozzle_number": "CD_NO_PISTOLET",
    "end_of_day_code": "CD_EOD",
    "loyalty_card_number": "CD_CARTEFID",
    "mandate_amount": "MT_MANDAT_TTC",
    "sale_location_code": "CD_LIEUVENTE"
}

# Local / USD / EUR monetary mappings
for gold_column, silver_column in [
    ("total_amount_incl_tax", "MT_TICKET_TTC"),
    ("discount_amount", "MT_REMISE_HORSCARB_TTC"),
    ("fuel_amount_incl_tax", "MT_CARBURANT_TTC"),
    ("non_fuel_amount_incl_tax", "MT_HORSCARB_TTC"),
    ("mandate_amount", "MT_MANDAT_TTC")
]:
    for currency in ("usd", "eur"):
        bbl_mapping[f"{gold_column}_{currency}"] = (
            f"{silver_column}_{currency}"
        )

oasis_mapping = {
    "transaction_id": "transactionid",
    "station_code": "gold_station_code",
    "poicodentt": "poicodentt",
    "transaction_datetime": "datesale",
    "total_amount_incl_tax": "totalamount",
    "cashier_id": "cashierid",
    "transaction_type": "typetransaction",
    "discount_amount": "discountamount",
    "country_alpha_code": "country_code",
    "ticket_number": "transactionid",
    "pos_id": "posid",
    "taxable_base": "taxablebase",
    "total_tax": "totaltax",
    "subtotal": "subtotal",
    "is_paid": "ispaid",
    "origin_transaction_id": "origintransactionid"
}

for gold_base, silver_base in [
    ("total_amount_incl_tax", "totalamount"),
    ("discount_amount", "discountamount"),
    ("taxable_base", "taxablebase"),
    ("total_tax", "totaltax"),
    ("subtotal", "subtotal")
]:
    for currency in ("usd", "eur"):
        oasis_mapping[f"{gold_base}_{currency}"] = (
            f"{silver_base}_{currency}"
        )

# COMMAND ----------

# DBTITLE 1,3 - Transform, validate, and MERGE functions
CONFLICTING_BBL_CLE = "4505901TL7141892022-09-11 18:36:29.000"
MANDATORY_COLUMNS = [
    "transaction_id", "transaction_date", "transaction_time",
    "transaction_datetime", "country_alpha_code", "ticket_number", "data_source"
]

def next_month_start(d):
    return date(d.year + (d.month == 12), (d.month % 12) + 1, 1)


def execution_windows():
    if load_mode == "INCREMENTAL":
        return [(range_start, range_end_exclusive)]
    windows = []
    start = range_start
    while start < range_end_exclusive:
        end = min(next_month_start(start), range_end_exclusive)
        windows.append((start, end))
        start = end
    return windows


def prepare_poi_mapping():
    # Preserve unmapped OASIS transactions. Fail on ambiguous POI -> SAP mappings.
    mapping = (
        spark.table(poi_table)
        .select(
            F.col("poicodentt").cast("string").alias("poi_id"),
            F.col("poicodesap").cast("string").alias("sap_station_code")
        )
        .dropDuplicates()
    )
    ambiguous = mapping.groupBy("poi_id").count().filter(F.col("count") > 1)
    if ambiguous.limit(1).count():
        raise ValueError("Conflicting POI -> SAP mappings; stopping before MERGE")
    return mapping


def to_gold(source_df, mapping, sale_column, source_name):
    missing = sorted(set(mapping.values()) - set(source_df.columns))
    if missing:
        raise ValueError(f"{source_name}: missing Silver columns: {missing}")
    sale_timestamp = F.col(sale_column).cast("timestamp")
    expressions = []
    for field in gold_fields:
        name = field.name
        if name == "transaction_date":
            expr = F.to_date(sale_timestamp)
        elif name == "transaction_time":
            expr = F.date_format(sale_timestamp, "HH:mm:00")
        elif name == "data_source":
            expr = F.lit(source_name)
        elif name == "last_update_time":
            expr = F.current_timestamp()
        elif name in mapping:
            expr = F.col(mapping[name])
        else:
            expr = F.lit(None)
        expressions.append(expr.cast(field.dataType).alias(name))
    return source_df.select(*expressions)


def build_source(source_name, start, end, poi_mapping):
    lower = F.lit(start.isoformat()).cast("timestamp")
    upper = F.lit(end.isoformat()).cast("timestamp")
    if source_name == "BBL":
        silver = (
            spark.table(bbl_table)
            .filter((F.col("DT_TICKETVTE") >= lower) & (F.col("DT_TICKETVTE") < upper))
            .filter(F.col("CLE").isNotNull())
            .filter(F.col("CLE") != CONFLICTING_BBL_CLE)
        )
        return to_gold(silver, bbl_mapping, "DT_TICKETVTE", "BBL")
    if source_name == "OASIS":
        silver = spark.table(oasis_table).filter(
            (F.col("datesale") >= lower) & (F.col("datesale") < upper)
        )
        mapped = (
            silver.alias("o")
            .join(poi_mapping.alias("p"),
                  F.col("o.poicodentt").cast("string") == F.col("p.poi_id"), "left")
            .select("o.*", F.col("p.sap_station_code").alias("gold_station_code"))
        )
        return to_gold(mapped, oasis_mapping, "datesale", "OASIS")
    raise ValueError(f"Unknown source: {source_name}")


def validate_source(df, source_name, start, end):
    # These are blocking checks; no write occurs if validation fails.
    duplicate = (
        df.groupBy("data_source", "transaction_id")
        .count().filter(F.col("count") > 1).limit(1).count()
    )
    if duplicate:
        raise ValueError(f"{source_name} {start}: duplicate MERGE business keys")
    null_exprs = [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(c)
                  for c in MANDATORY_COLUMNS]
    checks = df.agg(F.count("*").alias("rows"), *null_exprs).first().asDict()
    if checks["rows"] == 0 and fail_on_empty_source:
        raise ValueError(f"{source_name} {start}: no Silver transactions in window")
    if any(checks[c] for c in MANDATORY_COLUMNS):
        raise ValueError(f"{source_name} {start}: mandatory NULLs: {checks}")
    # Orphan station_code is permitted for OASIS; original POI must remain populated.
    if source_name == "OASIS":
        missing_poi = df.filter(
            F.col("station_code").isNull() & F.col("poicodentt").isNull()
        ).limit(1).count()
        if missing_poi:
            raise ValueError(f"OASIS {start}: orphan transaction missing original POI")
    print(f"Validated {source_name} {start} to {end}: {checks['rows']:,} rows; no duplicate keys or mandatory NULLs")
    return checks["rows"]


def merge_source(df, source_name, start, end):
    business_columns = [c for c in df.columns if c not in ("transaction_key", "last_update_time")]
    update_columns = [c for c in business_columns if c not in ("data_source", "transaction_id")]
    change_condition = " OR ".join(
        f"NOT (t.`{c}` <=> s.`{c}`)" for c in update_columns
    )
    update_set = {c: f"s.`{c}`" for c in update_columns}
    update_set["last_update_time"] = "current_timestamp()"
    insert_values = {c: f"s.`{c}`" for c in business_columns}
    insert_values["last_update_time"] = "current_timestamp()"

    # Do not filter target by transaction_date: corrected dates must match the old key.
    (
        DeltaTable.forName(spark, target_table).alias("t")
        .merge(df.alias("s"),
               "t.data_source = s.data_source AND t.transaction_id = s.transaction_id")
        .whenMatchedUpdate(condition=change_condition, set=update_set)
        .whenNotMatchedInsert(values=insert_values)
        .execute()
    )
    row = spark.sql(f"DESCRIBE HISTORY {target_table} LIMIT 1").select(
        "version", "timestamp", "operation", "operationMetrics"
    ).first()
    if row["operation"] != "MERGE":
        raise RuntimeError("Expected MERGE as latest Delta operation; check concurrent writers")
    metrics = row["operationMetrics"] or {}
    if int(metrics.get("numSourceRows", -1)) < 0:
        raise RuntimeError("MERGE metrics missing source row count")
    print(f"MERGE OK | {source_name} | {start}..{end} | version={row['version']} "
          f"| inserted={metrics.get('numTargetRowsInserted')} "
          f"| updated={metrics.get('numTargetRowsUpdated')} "
          f"| source={metrics.get('numSourceRows')}")
    return {"window_start": str(start), "window_end_exclusive": str(end),
            "source": source_name, "version": row["version"],
            "source_rows": metrics.get("numSourceRows"),
            "inserted": metrics.get("numTargetRowsInserted"),
            "updated": metrics.get("numTargetRowsUpdated")}

# COMMAND ----------

# DBTITLE 1,4 - Execute monthly windows sequentially (automatic)
windows = execution_windows()
sources = ["BBL", "OASIS"] if source_selection == "BOTH" else [source_selection]
print("Planned windows:")
for start, end in windows:
    print(f"  {start} to {end} (exclusive) -> {', '.join(sources)}")

# The POI mapping is checked once per notebook run, before any writes.
poi_mapping = prepare_poi_mapping() if "OASIS" in sources else None

results = []
for start, end in windows:
    for source_name in sources:
        print("=" * 70)
        print(f"Processing {source_name}: {start} to {end} (exclusive)")
        df = build_source(source_name, start, end, poi_mapping)
        validate_source(df, source_name, start, end)
        # Sequential MERGEs are important for IDENTITY column allocation.
        result = merge_source(df, source_name, start, end)
        results.append(result)
        # No silent skip: any exception stops the job. Restart with the same
        # date range; committed windows are matched by natural key.

print("All requested windows completed successfully.")
display(spark.createDataFrame(results))

# Production scheduling is configured in Databricks Workflows, not inside this notebook.
# Schedule once daily; maximum concurrent runs = 1; retry failed runs only after review.
# For rolling windows, repeated runs are safe when source values are unchanged.
# OASIS corrections older than lookback_days are NOT captured by this job.
