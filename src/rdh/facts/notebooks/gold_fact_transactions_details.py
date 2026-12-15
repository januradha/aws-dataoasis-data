# Databricks notebook source
# DBTITLE 1,set widgets for parameters
dbutils.widgets.text("catalog","new_mobilities_and_marketing")
dbutils.widgets.text("silver_schema","ba_retaildatahub__d__silver")
dbutils.widgets.text("gold_schema","ba_retaildatahub__d__gold")
dbutils.widgets.text("bbl_lignetcket_source_table","bbl_ligneticket")
dbutils.widgets.text("bbl_tickets_source_table","bbl_tickets")
dbutils.widgets.text("oasis_transactions_source_table","oasis_transactionlines")
dbutils.widgets.text("oasis_header_source_table","oasis_transactionheader")
dbutils.widgets.text("oasis_poi_source_table","poireferentiel")
dbutils.widgets.text("dim_product_source_table","dim_product")
dbutils.widgets.text("target_table","fact_transactions_detail")

# COMMAND ----------

# DBTITLE 1,get parameter values from widgets
catalog = dbutils.widgets.get("catalog")
silver_schema = dbutils.widgets.get("silver_schema")
gold_schema = dbutils.widgets.get("gold_schema")
bbl_lignetcket_source_table = dbutils.widgets.get("bbl_lignetcket_source_table")
bbl_tickets_source_table = dbutils.widgets.get("bbl_tickets_source_table")
oasis_transactions_source_table = dbutils.widgets.get("oasis_transactions_source_table")
oasis_header_source_table = dbutils.widgets.get("oasis_header_source_table")
oasis_poi_source_table = dbutils.widgets.get("oasis_poi_source_table")
dim_product_source_table = dbutils.widgets.get("dim_product_source_table")
target_table = dbutils.widgets.get("target_table")

bbl_lignetcket_source_table = f"{catalog}.{silver_schema}.{bbl_lignetcket_source_table}"
bbl_tickets_source_table = f"{catalog}.{silver_schema}.{bbl_tickets_source_table}"
oasis_transactions_source_table = f"{catalog}.{silver_schema}.{oasis_transactions_source_table}"
oasis_header_source_table = f"{catalog}.{silver_schema}.{oasis_header_source_table}"
oasis_poi_source_table = f"{catalog}.{silver_schema}.{oasis_poi_source_table}"
dim_product_source_table = f"{catalog}.{gold_schema}.{dim_product_source_table}"
target_table = f"{catalog}.{gold_schema}.{target_table}"

print("bbl_lignetcket_source_table: ",bbl_lignetcket_source_table)
print("bbl_tickets_source_table:", bbl_tickets_source_table)
print("oasis_transactions_source_table:", oasis_transactions_source_table)
print("oasis_header_source_table:", oasis_header_source_table)
print("oasis_poi_source_table:", oasis_poi_source_table)
print("dim_product_source_table:", dim_product_source_table)
print("target_table:", target_table)


# COMMAND ----------

# DBTITLE 1,Process BBL data
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import DecimalType

# ─────────────────────────────────────────────────────────────────────────────
# 1. BBL source
# ─────────────────────────────────────────────────────────────────────────────

# Read source tables
bbl_ligneticket = spark.table(bbl_lignetcket_source_table).filter(F.col("DT_TICKETVTE") >= F.date_sub(F.current_date(), 60))
# display(bbl_ligneticket)
bbl_tickets = spark.table(bbl_tickets_source_table)

# Join ligneticket with tickets on CD_TICKET
bbl_joined = bbl_ligneticket.alias("lt").join(
    bbl_tickets.alias("t"),
    (F.col("lt.CD_TICKET") == F.col("t.CD_TICKET")) & (F.col("t.DT_TICKETVTE") == F.col("lt.DT_TICKETVTE")) & (F.col("t.CD_STATIONSAP") == F.col("lt.CD_STATIONSAP")),
    "left"
)

bbl_fact = bbl_joined.select(
    F.col("lt.CD_TICKET").cast("string").alias("transaction_id"),
    F.col("lt.CLE").cast("string").alias("transaction_line_number"),
    F.col("lt.CD_STATIONSAP").cast("string").alias("station_code"),
    F.to_date(F.col("lt.DT_TICKETVTE")).alias("transaction_date"),
    F.date_format(F.col("lt.DT_TICKETVTE"), "HH:mm:ss").cast("string").alias("transaction_time"),
    F.col("lt.DT_TICKETVTE").cast("timestamp").alias("transaction_datetime"),
    F.col("lt.CD_ARTICLEINT").cast("string").alias("product_code"),
    F.col("lt.CD_GENCODEPRD").cast("string").alias("product_barcode"),
    F.col("lt.MT_LGNTICKET_TTC").cast(DecimalType(15,4)).alias("total_amount_incl_tax"),
    F.col("lt.MT_LGNTICKET_TTC_usd").cast("double").alias("total_amount_incl_tax_usd"),
    F.col("lt.MT_LGNTICKET_TTC_eur").cast("double").alias("total_amount_incl_tax_eur"),
    F.col("t.CD_CAISSIER").cast("string").alias("cashier_id"),
    F.col("t.CD_TYPETICKET").cast("string").alias("transaction_type"),
    F.col("lt.MT_LGNREMISE_HT").cast(DecimalType(15,4)).alias("discount_amount"),
    F.col("lt.MT_LGNREMISE_HT_usd").cast("double").alias("discount_amount_usd"),
    F.col("lt.MT_LGNREMISE_HT_eur").cast("double").alias("discount_amount_eur"),
    F.col("lt.COUNTRY_CODE").cast("string").alias("country_alpha_code"),
    # F.col("lt.DATE_COMPTABLE").cast("int").alias("file_date"),
    F.col("lt.CD_TICKET").cast("string").alias("ticket_number"),
    F.col("lt.NB_ARTLGNTICKET").cast("int").alias("line_count"),
    F.col("t.VOL_CARBURANT_L").cast(DecimalType(15,4)).alias("fuel_volume_liters"),
    F.col("t.MT_CARBURANT_TTC").cast(DecimalType(15,4)).alias("fuel_amount_incl_tax"),
    F.col("t.MT_CARBURANT_TTC_usd").cast("double").alias("fuel_amount_incl_tax_usd"),  
    F.col("t.MT_CARBURANT_TTC_eur").cast("double").alias("fuel_amount_incl_tax_eur"),   
    F.col("t.MT_HORSCARB_TTC").cast(DecimalType(15,4)).alias("non_fuel_amount_incl_tax"),
    F.col("t.MT_HORSCARB_TTC_usd").cast("double").alias("non_fuel_amount_incl_tax_usd"),
    F.col("t.MT_HORSCARB_TTC_eur").cast("double").alias("non_fuel_amount_incl_tax_eur"),
    F.col("lt.CD_IDCAISSE").cast("string").alias("register_id"),
    F.col("t.CD_NATURETICKET").cast("long").alias("ticket_nature_code"),
    F.col("lt.CD_PAIEMENT").cast("string").alias("payment_method_code"),
    F.col("lt.CD_NO_POMPE").cast("int").alias("pump_number"),
    F.col("lt.CD_NO_PISTOLET").cast("int").alias("nozzle_number"),
    F.col("lt.CD_EOD").cast("int").alias("end_of_day_code"),
    F.col("lt.CD_CARTEFID").cast("string").alias("loyalty_card_number"),
    F.col("t.MT_MANDAT_TTC").cast("double").alias("mandate_amount"),
    F.col("t.MT_MANDAT_TTC_usd").cast("double").alias("mandate_amount_usd"),             
    F.col("t.MT_MANDAT_TTC_eur").cast("double").alias("mandate_amount_eur"),             
    F.col("t.CD_LIEUVENTE").cast("int").alias("sale_location_code"),
    F.lit(None).cast("string").alias("pos_id"),
    F.lit(None).cast(DecimalType(15,4)).alias("taxable_base"),
    F.lit(None).cast("double").alias("taxable_base_usd"),
    F.lit(None).cast("double").alias("taxable_base_eur"),
    F.lit(None).cast(DecimalType(15,4)).alias("total_tax"),
    F.lit(None).cast("double").alias("total_tax_usd"),
    F.lit(None).cast("double").alias("total_tax_eur"),
    F.lit(None).cast(DecimalType(15,4)).alias("subtotal"),
    F.lit(None).cast("double").alias("subtotal_usd"),
    F.lit(None).cast("double").alias("subtotal_eur"),
    F.lit(None).cast("boolean").alias("is_paid"),
    F.lit(None).cast("string").alias("origin_transaction_id"),
    F.lit("BBL").cast("string").alias("data_source"),
    F.current_timestamp().alias("last_update_time")
)


# display(bbl_fact)



# COMMAND ----------

# DBTITLE 1,Delete and insert BBL data
from delta.tables import DeltaTable

# Get the min transaction_date from bbl_fact
min_date = bbl_fact.agg(F.min("transaction_date")).collect()[0][0]
print(f"Min transaction_date from bbl_fact: {min_date}")

# Delete rows in target table where data_source = 'BBL' and transaction_date >= min_date
delta_tgt = DeltaTable.forName(spark, target_table)
delta_tgt.delete(
    (F.col("data_source") == "BBL") & (F.col("transaction_date") >= min_date)
)

# Get the current max surrogate key from target table
max_key = spark.table(target_table).agg(F.max("transactions_detail_key")).collect()[0][0] or 0

# Assign surrogate keys to the new BBL rows
w_new = Window.orderBy("transaction_id", "transaction_line_number")
bbl_with_keys = bbl_fact.withColumn(
    "transactions_detail_key",
    (F.row_number().over(w_new) + F.lit(max_key)).cast("bigint")
)

# Insert the new BBL data into the target table
bbl_with_keys.write.format("delta").mode("append").saveAsTable(target_table)

total = spark.table(target_table).count()
print(f"Insert complete. Deleted BBL rows from {min_date} onwards and inserted {bbl_with_keys.count()} new rows. Target table now has {total} rows.")

# COMMAND ----------

# DBTITLE 1,Process OASIS data
# ─────────────────────────────────────────────────────────────────────────────
# 2. OASIS source
# ─────────────────────────────────────────────────────────────────────────────

oasis_transactions = spark.table(oasis_transactions_source_table)
oasis_header = spark.table(oasis_header_source_table)
oasis_poi = spark.table(oasis_poi_source_table)
dim_product = spark.table(dim_product_source_table)

# Join transactions with transactionheader
oasis_joined = oasis_transactions.alias("txn").join(
    oasis_header.alias("hdr"),
    F.col("txn.transactionid") == F.col("hdr.transactionid"),
    "left"
)
oasis_joined = oasis_joined.filter(F.col("datesale") >= F.date_sub(F.current_date(), 60))

# Join with poireferentiel on poicodentt to get station_code (poicodesap)
oasis_joined = oasis_joined.join(
    oasis_poi.alias("poi"),
    F.col("hdr.poicodentt") == F.col("poi.poicodentt"),
    "left"
)

# Join with dim_product on transactions.reference = dim_product.product_code
oasis_joined = oasis_joined.join(
    dim_product.alias("dp"),
    F.col("txn.reference") == F.col("dp.product_code"),
    "left"
)

oasis_fact = oasis_joined.select(
    F.col("txn.transactionid").cast("string").alias("transaction_id"),
    F.col("txn.transactionlinenumber").cast("string").alias("transaction_line_number"),
    F.col("poi.poicodesap").cast("string").alias("station_code"),
    F.to_date(F.col("hdr.datesale")).alias("transaction_date"),
    F.date_format(F.col("hdr.datesale"), "HH:mm:ss").cast("string").alias("transaction_time"),
    F.col("hdr.datesale").cast("timestamp").alias("transaction_datetime"),
    F.col("txn.reference").cast("string").alias("product_code"),
    F.col("dp.barcode").cast("string").alias("product_barcode"),
    F.col("hdr.totalamount").cast(DecimalType(15,4)).alias("total_amount_incl_tax"),
    F.col("hdr.totalamount_usd").cast("double").alias("total_amount_incl_tax_usd"),
    F.col("hdr.totalamount_eur").cast("double").alias("total_amount_incl_tax_eur"),
    F.col("hdr.cashierid").cast("string").alias("cashier_id"),
    F.col("hdr.typetransaction").cast("string").alias("transaction_type"),
    F.col("hdr.discountamount").cast(DecimalType(15,4)).alias("discount_amount"),
    F.col("hdr.discountamount_usd").cast("double").alias("discount_amount_usd"),
    F.col("hdr.discountamount_eur").cast("double").alias("discount_amount_eur"),
    F.col("txn.country_code").cast("string").alias("country_alpha_code"),
    # F.col("txn.date_comptable").cast("int").alias("file_date"),
    F.lit(None).cast("string").alias("ticket_number"),
    F.lit(None).cast("int").alias("line_count"),
    F.lit(None).cast(DecimalType(15,4)).alias("fuel_volume_liters"),
    F.lit(None).cast(DecimalType(15,4)).alias("fuel_amount_incl_tax"),
    F.lit(None).cast("double").alias("fuel_amount_incl_tax_usd"),
    F.lit(None).cast("double").alias("fuel_amount_incl_tax_eur"),
    F.lit(None).cast(DecimalType(15,4)).alias("non_fuel_amount_incl_tax"),
    F.lit(None).cast("double").alias("non_fuel_amount_incl_tax_usd"),
    F.lit(None).cast("double").alias("non_fuel_amount_incl_tax_eur"),
    F.lit(None).cast("string").alias("register_id"),
    F.lit(None).cast("long").alias("ticket_nature_code"),
    F.lit(None).cast("string").alias("payment_method_code"),
    F.lit(None).cast("int").alias("pump_number"),
    F.lit(None).cast("int").alias("nozzle_number"),
    F.lit(None).cast("int").alias("end_of_day_code"),
    F.lit(None).cast("string").alias("loyalty_card_number"),
    F.lit(None).cast("double").alias("mandate_amount"),
    F.lit(None).cast("double").alias("mandate_amount_usd"),
    F.lit(None).cast("double").alias("mandate_amount_eur"),
    F.lit(None).cast("int").alias("sale_location_code"),
    F.col("hdr.posid").cast("string").alias("pos_id"),
    F.col("hdr.taxablebase").cast(DecimalType(15,4)).alias("taxable_base"),
    F.col("hdr.taxablebase_usd").cast("double").alias("taxable_base_usd"),
    F.col("hdr.taxablebase_eur").cast("double").alias("taxable_base_eur"),
    F.col("hdr.totaltax").cast(DecimalType(15,4)).alias("total_tax"),
    F.col("hdr.totaltax_usd").cast("double").alias("total_tax_usd"),
    F.col("hdr.totaltax_eur").cast("double").alias("total_tax_eur"),
    F.col("hdr.subtotal").cast(DecimalType(15,4)).alias("subtotal"),
    F.col("hdr.subtotal_usd").cast("double").alias("subtotal_usd"),
    F.col("hdr.subtotal_eur").cast("double").alias("subtotal_eur"),
    F.col("hdr.ispaid").cast("boolean").alias("is_paid"),
    F.col("hdr.origintransactionid").cast("string").alias("origin_transaction_id"),
    F.lit("OASIS").cast("string").alias("data_source"),
    F.current_timestamp().alias("last_update_time"),
)

# display(oasis_fact)

# COMMAND ----------

# DBTITLE 1,Upsert OASIS data
# ─────────────────────────────────────────────────────────────────────────────
# 4. Merge into target table
# ─────────────────────────────────────────────────────────────────────────────

# Get the current max surrogate key (0 if table is empty)
max_key = spark.table(target_table).agg(F.max("transactions_detail_key")).collect()[0][0] or 0

# Retrieve existing keys for rows that already match in the target
target_keys_df = spark.table(target_table).select(
    "transaction_id", "transaction_line_number", "transactions_detail_key", "data_source"
)

source_with_keys = oasis_fact.join(
    target_keys_df,
    ["transaction_id", "transaction_line_number", "data_source"],
    "left"
)

# New rows — assign keys starting from max_key + 1
new_rows = source_with_keys.filter(F.col("transactions_detail_key").isNull())
w_new = Window.orderBy("data_source", "transaction_id", "transaction_line_number")
new_rows = new_rows.withColumn(
    "transactions_detail_key",
    (F.row_number().over(w_new) + F.lit(max_key)).cast("bigint")
)

# Existing rows keep their original key
existing_rows = source_with_keys.filter(F.col("transactions_detail_key").isNotNull())

# Prepared source with correct keys
prepared = existing_rows.unionByName(new_rows)
print(prepared.count())

# Merge using PySpark Delta API
from delta.tables import DeltaTable

delta_tgt = DeltaTable.forName(spark, target_table)

delta_tgt.alias("tgt").merge(
    prepared.alias("src"),
    """
    tgt.transaction_id             = src.transaction_id
    AND tgt.transaction_line_number = src.transaction_line_number
    AND tgt.data_source = src.data_source 
    """
).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()

total = spark.table(target_table).count()
print(f"Merge complete. Target table now has {total} rows (previous max key: {max_key}).")