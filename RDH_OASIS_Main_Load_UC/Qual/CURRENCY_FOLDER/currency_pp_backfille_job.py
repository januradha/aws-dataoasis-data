# Databricks notebook source
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, date_format
from pyspark.sql.functions import coalesce, lit, when, col,round
from pyspark.sql.types import NumericType
from pyspark.sql import functions as F
from delta.tables import DeltaTable
from pyspark.sql.functions import col, when, lit, round, date_format, to_date, coalesce

# COMMAND ----------

# MAGIC %sql
# MAGIC -- select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency_n limit 10

# COMMAND ----------

catalog_db_schema = "new_mobilities_and_marketing.ba_retaildatahub__a__silver"

# COMMAND ----------

# df_trx = spark.sql("select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader")

# df_country_currency_n = spark.sql("select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.country_currency_n")
# df_currency_table=spark.sql("select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.currency_table")

# COMMAND ----------

# DBTITLE 1,Prepare Datafrems
df_transactionheader_tb = spark.sql(f"select * from {catalog_db_schema}.transactionheader_curr_release") 
df_transactions_tb = spark.sql(f"select * from {catalog_db_schema}.transactions_curr_release")
df_country_currency_tb = spark.sql(f"select * from {catalog_db_schema}.country_currency")
df_currency_table=spark.sql(f"select * from {catalog_db_schema}.currency_table")

# COMMAND ----------

currency_eur = df_currency_table.filter(col('type') == 'Rate_1EUR_MTH_AVG') \
    .select(
        col('code').alias('currency_code_eur'),
        col('month').alias('month_eur'),
        col('rate').alias('rate_eur')
    )

currency_usd = df_currency_table.filter(col('type') == 'Rate_1USD_MTH_AVG') \
    .select(
        col('code').alias('currency_code_usd'),
        col('month').alias('month_usd'),
        col('rate').alias('rate_usd')
    )

# COMMAND ----------

# DBTITLE 1,Final-BackFill-Transactionheader - Job Details.
# from delta.tables import DeltaTable
# from pyspark.sql.functions import col, when, lit, round, date_format, to_date, coalesce

##Building Datasets which are required 
# catalog_db_schema = "new_mobilities_and_marketing.ba_retaildatahub__a__silver"
# df_country_currency_tb = spark.sql(f"select * from {catalog_db_schema}.country_currency")
# df_currency_table=spark.sql(f"select * from {catalog_db_schema}.currency_table")
# currency_eur = df_currency_table.filter(col('type') == 'Rate_1EUR_MTH_AVG') \
#     .select(
#         col('code').alias('currency_code_eur'),
#         col('month').alias('month_eur'),
#         col('rate').alias('rate_eur')
#     )

# currency_usd = df_currency_table.filter(col('type') == 'Rate_1USD_MTH_AVG') \
#     .select(
#         col('code').alias('currency_code_usd'),
#         col('month').alias('month_usd'),
#         col('rate').alias('rate_usd')
#     )


target_table = f"{catalog_db_schema}.transactionheader_curr_release"
delta_target = DeltaTable.forName(spark, target_table)

# Only collect the backfill row, in this case only pikc the currency column value as null one's
df_transactionheader_tb = (
    spark.table(target_table)
    .filter(
        (col("totalamount_eur").isNull()) |
        (col("totalamount_usd").isNull()) |
        (col("taxablebase_eur").isNull()) |
        (col("taxablebase_usd").isNull()) |
		    (col("totaltax_eur").isNull()) |
        (col("totaltax_usd").isNull()) |
        (col("subtotal_eur").isNull()) |		
		    (col("subtotal_usd").isNull()) |
        (col("discountamount_eur").isNull()) |
        (col("discountamount_usd").isNull())
    )
)

# 2️.calculate the currency rate for the backfill row
df_transactionheader = (
    df_transactionheader_tb.alias('a')
    .join(df_country_currency_tb.alias('d'), col('d.country_code') == col('a.country_code'), "left")
    .select(
        col('a.transactionid'),
        col('a.datesale').alias('datesale'),
        col('d.currency_code'),
        col('a.totalamount'),
        col('a.taxablebase'),
        col('a.totaltax'),
        col('a.subtotal'),
        col('a.discountamount')
    )
    .withColumn(
        'sale_month',
        when(col('datesale').isNotNull(), date_format(to_date(col('datesale')), 'yyyy-MM'))
    )
    .join(currency_eur, 
          (col("currency_code") == col("currency_code_eur")) & (col("sale_month") == col("month_eur")), 
          "left")
    .join(currency_usd, 
          (col("currency_code") == col("currency_code_usd")) & (col("sale_month") == col("month_usd")), 
          "left")
    .withColumn("rate_eur", coalesce(col("rate_eur"), lit(0)))
    .withColumn("rate_usd", coalesce(col("rate_usd"), lit(0)))
)

transactionheader_cols = ["totalamount", "taxablebase", "totaltax", "subtotal", "discountamount"]

updates = []
for c in transactionheader_cols:
    updates.append(
        round(when(col("rate_eur") == 0, lit(None)).otherwise(col(c) / col("rate_eur")), 4).alias(f"{c}_eur")
    )
    updates.append(
        round(when(col("rate_usd") == 0, lit(None)).otherwise(col(c) / col("rate_usd")), 4).alias(f"{c}_usd")
    )

df_updates = df_transactionheader.select(
     "transactionid","currency_code", *updates
)


merge_condition = (
    "target.transactionid = updates.transactionid "
)

set_expr = {
    f"{c}_eur": f"updates.{c}_eur" for c in transactionheader_cols
}
set_expr.update({
    f"{c}_usd": f"updates.{c}_usd" for c in transactionheader_cols
})
set_expr.update({
    "currency_code": "updates.currency_code"
})

print(f"Number of Rows's currency update for transactionheader : {df_updates.count()}")
print(f"Number of rows in transactionheader table before merge : {delta_target.toDF().count()}")
(
    delta_target.alias("target")
    .merge(df_updates.alias("updates"), merge_condition)
    .whenMatchedUpdate(set=set_expr)
    .execute()
)

print(f"Number of rows in transactionheader table after merge : {delta_target.toDF().count()}")

# COMMAND ----------

# DBTITLE 1,Final-BackFill-Transactions- Job Details.
# from delta.tables import DeltaTable
# from pyspark.sql.functions import col, when, lit, round, date_format, to_date, coalesce

# ##Building Datasets which are required 
# catalog_db_schema = "new_mobilities_and_marketing.ba_retaildatahub__a__silver"
# df_transactions_tb = spark.sql(f"select * from {catalog_db_schema}.transactions_curr_release")
# df_transactionheader_tb = spark.sql(f"select * from {catalog_db_schema}.transactionheader_curr_release") 
# df_country_currency_tb = spark.sql(f"select * from {catalog_db_schema}.country_currency")
# df_currency_table=spark.sql(f"select * from {catalog_db_schema}.currency_table")
# currency_eur = df_currency_table.filter(col('type') == 'Rate_1EUR_MTH_AVG') \
#     .select(
#         col('code').alias('currency_code_eur'),
#         col('month').alias('month_eur'),
#         col('rate').alias('rate_eur')
#     )

# currency_usd = df_currency_table.filter(col('type') == 'Rate_1USD_MTH_AVG') \
#     .select(
#         col('code').alias('currency_code_usd'),
#         col('month').alias('month_usd'),
#         col('rate').alias('rate_usd')
#     )


target_table = f"{catalog_db_schema}.transactions_curr_release"
delta_target = DeltaTable.forName(spark, target_table)
# delta_target = delta_target.toDf().filter(col("transactionid") == "00239VA01B250246501")
# ##Only collect the backfill row, in this case only pikc the currency column value as null one's
df_transactions_tb = (
    spark.table(target_table)
    .filter(
        (col("saleprice_eur").isNull()) |
        (col("saleprice_usd").isNull()) |
        (col("taxablebase_eur").isNull()) |
        (col("taxablebase_usd").isNull()) |
		(col("discount_eur").isNull()) |
        (col("discount_usd").isNull()) |
        (col("amountdiscount_eur").isNull()) |		
		(col("amountdiscount_usd").isNull()) |
        (col("purchansingcostitem_eur").isNull()) |
        (col("purchansingcostitem_usd").isNull()) |		
		(col("tax_eur").isNull()) |		
		(col("tax_usd").isNull()) |
        (col("salesamount_eur").isNull()) |
        (col("salesamount_usd").isNull()) |		
		(col("weightedaveragecost_eur").isNull()) |		
		(col("weightedaveragecost_usd").isNull()) |
        (col("amounttaxes_eur").isNull()) |
        (col("amounttaxes_usd").isNull()) |		
		(col("realsalesprice_eur").isNull()) |
        (col("realsalesprice_usd").isNull())
    )
)
df_transactions_tb.display()
print(f"Number of rows in transactions table picked for curr culculation : {df_transactions_tb.count()}")
# 2️.calculate the currency rate for the backfill row
df_transactions = (
    df_transactions_tb.alias('a')
    .join(df_transactionheader_tb.alias('c'), col('c.transactionid') == col('a.transactionid'), "left")
    .join(df_country_currency_tb.alias('d'), col('d.country_code') == col('a.country_code'), "left")
    .select(
        col('a.transactionid'),
        col('a.transactionlinenumber'),
        col('c.datesale').alias('datesale'),
        col('d.currency_code'),
        col('a.saleprice'), 
        col('a.taxablebase'),
        col('a.discount'),
        col('a.amountdiscount'),
        col('a.purchansingcostitem'),
        col('a.weightedaveragecost'),
        col('a.tax'),
        col('a.amounttaxes'),
        col('a.salesamount'),
        col('a.realsalesprice') 

    )
    .withColumn(
        'sale_month',
        when(col('datesale').isNotNull(), date_format(to_date(col('datesale')), 'yyyy-MM'))
    )
    .join(currency_eur, 
          (col("currency_code") == col("currency_code_eur")) & (col("sale_month") == col("month_eur")), 
          "left")
    .join(currency_usd, 
          (col("currency_code") == col("currency_code_usd")) & (col("sale_month") == col("month_usd")), 
          "left")
    .withColumn("rate_eur", coalesce(col("rate_eur"), lit(0)))
    .withColumn("rate_usd", coalesce(col("rate_usd"), lit(0)))
)
transactions_numeric_cols = ['saleprice', 'taxablebase', 'discount', 'amountdiscount', 'purchansingcostitem','weightedaveragecost','tax','amounttaxes','salesamount','realsalesprice'] 

updates = []
for c in transactions_numeric_cols:
    updates.append(
        round(when(col("rate_eur") == 0, lit(None)).otherwise(col(c) / col("rate_eur")), 4).alias(f"{c}_eur")
    )
    updates.append(
        round(when(col("rate_usd") == 0, lit(None)).otherwise(col(c) / col("rate_usd")), 4).alias(f"{c}_usd")
    )


df_updates = df_transactions.select(
   "transactionid", "transactionlinenumber", "currency_code", *updates
)


merge_condition = (
    "target.transactionid = updates.transactionid AND "
    "target.transactionlinenumber = updates.transactionlinenumber"
)

set_expr = {
    f"{c}_eur": f"updates.{c}_eur" for c in transactions_numeric_cols
}
set_expr.update({
    f"{c}_usd": f"updates.{c}_usd" for c in transactions_numeric_cols
})
set_expr.update({
    "currency_code": "updates.currency_code"
})

print(f"Number of Rows's currency update for transactions : {df_updates.count()}")
print(f"Number of rows in transactions table before merge : {delta_target.toDF().count()}")
(
    delta_target.alias("target")
    .merge(df_updates.alias("updates"), merge_condition)
    .whenMatchedUpdate(set=set_expr)
    .execute()
)

print(f"Number of rows in transactions table after merge : {delta_target.toDF().count()}")


# COMMAND ----------

# DBTITLE 1,Final-BackFill-PromotionSale - Job Details.
from delta.tables import DeltaTable
from pyspark.sql.functions import col, when, lit, round, date_format, to_date, coalesce
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

# ##Building Datasets which are required 
# catalog_db_schema = "new_mobilities_and_marketing.ba_retaildatahub__a__silver"
# df_transactions_tb = spark.sql(f"select * from {catalog_db_schema}.transactions_curr_release")
# df_transactionheader_tb = spark.sql(f"select * from {catalog_db_schema}.transactionheader_curr_release") 
# df_country_currency_tb = spark.sql(f"select * from {catalog_db_schema}.country_currency")
# df_currency_table=spark.sql(f"select * from {catalog_db_schema}.currency_table")
# currency_eur = df_currency_table.filter(col('type') == 'Rate_1EUR_MTH_AVG') \
#     .select(
#         col('code').alias('currency_code_eur'),
#         col('month').alias('month_eur'),
#         col('rate').alias('rate_eur')
#     )

# currency_usd = df_currency_table.filter(col('type') == 'Rate_1USD_MTH_AVG') \
#     .select(
#         col('code').alias('currency_code_usd'),
#         col('month').alias('month_usd'),
#         col('rate').alias('rate_usd')
#     )


target_table = f"{catalog_db_schema}.promotionsale_curr_release"
delta_target = DeltaTable.forName(spark, target_table)

# Only collect the backfill row, in this case only pikc the currency column value as null one's
df_promotionalsale_tb = (
    spark.table(target_table)
    .filter(
        (col("totaldiscountedamount_eur").isNull()) |
        (col("totaldiscountedamount_usd").isNull()) |
        (col("unitarypricetax_eur").isNull()) |
        (col("unitarypricetax_usd").isNull())
    )
)
print(f"count from table {df_promotionalsale_tb.count()}")
# 2️.calculate the currency rate for the backfill row
df_promotionalsale = (
    df_promotionalsale_tb.alias('a')
    .join(
        df_transactions_tb.alias('b'),
        (col('a.transactionid') == col('b.transactionid')) &
        (col('a.transactionlinenumber') == col('b.transactionlinenumber')),
        "left"
    )
            # )
            # print(f"count after df_transactions_tb join {df_promotionalsale.count()}")
    .join(df_transactionheader_tb.alias('c'), col('c.transactionid') == col('b.transactionid'), "left")
            #      )
            # print(f"count after df_transactionheader_tb join {df_promotionalsale.count()}")
    .join(df_country_currency_tb.alias('d'), col('d.country_code') == col('a.country_code'), "left")
            # )
            # print(f"count after country_currency join {df_promotionalsale.count()}")
    .select(
        col('a.transactionid'),
        col('a.transactionlinenumber'),
        col('c.datesale').alias('datesale'),
        col('d.currency_code'),
        col('a.totaldiscountedamount'),
        col('a.unitarypricetax'),
        col('a.promotionsaleid')
    )
    .withColumn(
        'sale_month',
        when(col('datesale').isNotNull(), date_format(to_date(col('datesale')), 'yyyy-MM'))
    )
    .join(currency_eur, 
          (col("currency_code") == col("currency_code_eur")) & (col("sale_month") == col("month_eur")), 
          "left")
    .join(currency_usd, 
          (col("currency_code") == col("currency_code_usd")) & (col("sale_month") == col("month_usd")), 
          "left")
    .withColumn("rate_eur", coalesce(col("rate_eur"), lit(0)))
    .withColumn("rate_usd", coalesce(col("rate_usd"), lit(0)))
)
# df_promotionalsale.display()
promotionalsale_numeric_cols = ["totaldiscountedamount", "unitarypricetax"]

updates = []
for c in promotionalsale_numeric_cols:
    updates.append(
        round(when(col("rate_eur") == 0, lit(None)).otherwise(col(c) / col("rate_eur")), 4).alias(f"{c}_eur")
    )
    updates.append(
        round(when(col("rate_usd") == 0, lit(None)).otherwise(col(c) / col("rate_usd")), 4).alias(f"{c}_usd")
    )

# # # df_updates = df_promotionalsale.select("transactionid", "transactionlinenumber","currency_code", *updates)

df_updates = df_promotionalsale.select(
    "promotionsaleid", "transactionid", "transactionlinenumber", "currency_code", *updates
)
df_updates.display()
# ########################################################################################################
# # --- Deduplicate (avoid merge conflicts) ---
# window_spec = Window.partitionBy(
#     "promotionsaleid", "transactionid", "transactionlinenumber"
# ).orderBy("currency_code")


# df_updates_dedup = (
#     df_updates
#     .withColumn("rnk", row_number().over(window_spec))
#     .filter(col("rnk") == 1)
#     .drop("rnk")
# )

# # Ensure no duplicate promotionsaleid + transactionid + transactionlinenumber
# df_updates_dedup = (
#     df_updates_dedup
#     .dropDuplicates(["promotionsaleid", "transactionid", "transactionlinenumber"])
# )
# df_updates = df_updates_dedup
# ###########################################################################################
# print(f"Rows after deduplication: {df_updates.count()}")

# print(f"Number of rows in promotionalsale  after deduplicate : {df_updates.count()}")
# merge_condition = (
#     "target.promotionsaleid = updates.promotionsaleid AND "
#     "target.transactionid = updates.transactionid AND "
#     "target.transactionlinenumber = updates.transactionlinenumber"
# )

# set_expr = {
#     f"{c}_eur": f"updates.{c}_eur" for c in promotionalsale_numeric_cols
# }
# set_expr.update({
#     f"{c}_usd": f"updates.{c}_usd" for c in promotionalsale_numeric_cols
# })
# set_expr.update({
#     "currency_code": "updates.currency_code"
# })

# print(f"Number of Rows's currency update for promotionalsale : {df_updates.count()}")
# print(f"Number of rows in promotionalsale table before merge : {delta_target.toDF().count()}")
# df_updates.display()
# # (
# #     delta_target.alias("target")
# #     .merge(df_updates.alias("updates"), merge_condition)
# #     .whenMatchedUpdate(set=set_expr)
# #     .execute()
# # )

# print(f"Number of rows in promotionalsale table after merge : {delta_target.toDF().count()}")

# COMMAND ----------

# MAGIC %skip
# MAGIC -- select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader_curr_release
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactions_curr_release
# MAGIC  where transactionID='00396TI009250149474'

# COMMAND ----------

# MAGIC %skip
# MAGIC select * from  new_mobilities_and_marketing.ba_retaildatahub__a__silver.promotionsale where transactionid='00277TI00N250015040'

# COMMAND ----------

# DBTITLE 1,Backfill-TransactionPayment
# from delta.tables import DeltaTable
# from pyspark.sql.functions import col, when, lit, round, date_format, to_date, coalesce

# ##Building Datasets which are required 
# catalog_db_schema = "new_mobilities_and_marketing.ba_retaildatahub__a__silver"
# df_transactionHeader_tb = spark.sql(f"select * from {catalog_db_schema}.transactionheader_curr_release")
# df_country_currency_tb = spark.sql(f"select * from {catalog_db_schema}.country_currency")
# df_currency_table=spark.sql(f"select * from {catalog_db_schema}.currency_table")
# currency_eur = df_currency_table.filter(col('type') == 'Rate_1EUR_MTH_AVG') \
#     .select(
#         col('code').alias('currency_code_eur'),
#         col('month').alias('month_eur'),
#         col('rate').alias('rate_eur')
#     )

# currency_usd = df_currency_table.filter(col('type') == 'Rate_1USD_MTH_AVG') \
#     .select(
#         col('code').alias('currency_code_usd'),
#         col('month').alias('month_usd'),
#         col('rate').alias('rate_usd')
#     )


target_table = f"{catalog_db_schema}.transactionpayment_curr_release"
delta_target = DeltaTable.forName(spark, target_table)

# Only collect the backfill row, in this case only pikc the currency column value as null one's
df_transactionpayment_tb = (
    spark.table(target_table)
    .filter(
        (col("amount_eur").isNull()) |
        (col("amount_usd").isNull()) 
    )
)

# 2️.calculate the currency rate for the backfill row
df_transactionpayment = (
    df_transactionpayment_tb.alias('a')
  .join(
        df_transactionheader_tb.alias('b'),
        (col('a.transactionid') == col('b.transactionid')),
        "left"
    )
    .join(df_country_currency_tb.alias('d'), col('d.country_code') == col('a.country_code'), "left")
    .select(
                col('a.paymentid'), 
                col('a.transactionid'),
                col('a.country_code'),
                col('a.amount'), 
                col('b.datesale').alias('datesale'),
                col('d.currency_code')

    )
    .withColumn(
        'sale_month',
        when(col('datesale').isNotNull(), date_format(to_date(col('datesale')), 'yyyy-MM'))
    )
    .join(currency_eur, 
          (col("currency_code") == col("currency_code_eur")) & (col("sale_month") == col("month_eur")), 
          "left")
    .join(currency_usd, 
          (col("currency_code") == col("currency_code_usd")) & (col("sale_month") == col("month_usd")), 
          "left")
    .withColumn("rate_eur", coalesce(col("rate_eur"), lit(0)))
    .withColumn("rate_usd", coalesce(col("rate_usd"), lit(0)))
)

transactionpayment_cols =  ['amount']

updates = []
for c in transactionpayment_cols:
    updates.append(
        round(when(col("rate_eur") == 0, lit(None)).otherwise(col(c) / col("rate_eur")), 4).alias(f"{c}_eur")
    )
    updates.append(
        round(when(col("rate_usd") == 0, lit(None)).otherwise(col(c) / col("rate_usd")), 4).alias(f"{c}_usd")
    )

df_updates = df_transactionpayment.select(
     "transactionid","paymentid","country_code","currency_code", *updates
)


merge_condition = (
    "target.transactionid = updates.transactionid  AND "
      "target.paymentid = updates.paymentid  AND "
      "target.country_code = updates.country_code  "
)

set_expr = {
    f"{c}_eur": f"updates.{c}_eur" for c in transactionpayment_cols
}
set_expr.update({
    f"{c}_usd": f"updates.{c}_usd" for c in transactionpayment_cols
})
set_expr.update({
    "currency_code": "updates.currency_code"
})

print(f"Number of Rows's currency update for transactionpayment : {df_updates.count()}")
print(f"Number of rows in transactionpayment table before merge : {delta_target.toDF().count()}")
(
    delta_target.alias("target")
    .merge(df_updates.alias("updates"), merge_condition)
    .whenMatchedUpdate(set=set_expr)
    .execute()
)

print(f"Number of rows in transactionpayment table after merge : {delta_target.toDF().count()}")
# --103955002
# --23308959 - null for curr
# --23308959

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionpayment_curr_release LIMIT 10000;

# COMMAND ----------

# DBTITLE 1,facts
# MAGIC %sql
# MAGIC -- select count(*) from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader
# MAGIC
# MAGIC -- promotionsale_curr_release = 44024
# MAGIC --promotionsale = 44024
# MAGIC -- transactionpayment = 103955002
# MAGIC -- transactionpayment_curr_release = 103955002
# MAGIC --113165074
# MAGIC --113165074
# MAGIC --transactionheader = 103438659
# MAGIC --transactionheader_curr_release = 103438659
# MAGIC
# MAGIC -- CREATE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader_curr_release
# MAGIC -- USING DELTA
# MAGIC -- AS
# MAGIC -- SELECT *
# MAGIC -- FROM new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader;

# COMMAND ----------

# MAGIC %sql
# MAGIC --003961621|00396TI007250218714|  2
# MAGIC -- select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionheader_curr_release
# MAGIC -- where totaltax_usd is not null
# MAGIC -- limit 1000000
# MAGIC -- where promotionsaleid='002771371' and transactionid='00277TI00N250015040'
# MAGIC
# MAGIC -- delete from new_mobilities_and_marketing.ba_retaildatahub__a__silver.promotionsale_curr_release where promotionsaleid='002771371' and transactionid='xxx00277TI00N250015040' and transactionlinenumber=2

# COMMAND ----------

# DBTITLE 1,To track duplicate PK in the tables
# from pyspark.sql.functions import count, col

# target_table = "new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionpayment_curr_release"


# df_target = spark.table(target_table)


# duplicates = df_target.groupBy("paymentid","transactionid","country_code") \
#                       .agg(count("*").alias("cnt")) \
#                       .filter(col("cnt") > 1)


# duplicates.show()
# print(f"Number of duplicate rows: {duplicates.count()}")


# COMMAND ----------

# DBTITLE 1,will help to compare the columns
# table1 = "new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionpayment"
# table2 = "new_mobilities_and_marketing.ba_retaildatahub__a__silver.transactionpayment_curr_release"

# # Get schemas
# schema1 = [f.name for f in spark.table(table1).schema.fields]
# schema2 = [f.name for f in spark.table(table2).schema.fields]

# # Find differences
# missing_in_table2 = set(schema1) - set(schema2)
# missing_in_table1 = set(schema2) - set(schema1)

# print("Columns in table1 but missing in table2:", missing_in_table2)
# print("Columns in table2 but missing in table1:", missing_in_table1)

# COMMAND ----------

# DBTITLE 1,log capture for trx
# from pyspark.sql.functions import col, when, lit, sum as spark_sum

# # Define numeric columns to compute
# transactionheader_cols = ["totalamount", "taxablebase", "totaltax", "subtotal", "discountamount"]

# # target_table = f"{catalog_db_schema}.transactionheader_curr_release"
# # delta_target = DeltaTable.forName(spark, target_table)
# # For each column, create _eur and _usd and capture null reason
# df_debug = df_transactionheader

# for c in transactionheader_cols:
#     # Flag if original column is NULL
#     df_debug = df_debug.withColumn(f"{c}_null_original", col(c).isNull().cast("int"))
    
#     # Flag if rate is 0 (division by zero)
#     df_debug = df_debug.withColumn(f"{c}_null_rate_eur", (col("rate_eur") == 0).cast("int"))
#     df_debug = df_debug.withColumn(f"{c}_null_rate_usd", (col("rate_usd") == 0).cast("int"))
    
#     # Compute EUR/USD values
#     df_debug = df_debug.withColumn(f"{c}_eur", round(when(col("rate_eur") == 0, lit(None))
#                                                     .otherwise(col(c)/col("rate_eur")), 4))
#     df_debug = df_debug.withColumn(f"{c}_usd", round(when(col("rate_usd") == 0, lit(None))
#                                                     .otherwise(col(c)/col("rate_usd")), 4))

# # Summarize nulls for each reason
# summary = []
# for c in transactionheader_cols:
#     summary.append(
#         (
#             c,
#             df_debug.filter(col(f"{c}_null_original") == 1).count(),
#             df_debug.filter(col(f"{c}_null_rate_eur") == 1).count(),
#             df_debug.filter(col(f"{c}_null_rate_usd") == 1).count()
#         )
#     )

# print("Null summary per column:")
# print("Column | Null due to original value | Null due to EUR rate 0 | Null due to USD rate 0")
# for row in summary:
#     print(f"{row[0]} | {row[1]} | {row[2]} | {row[3]}")

# COMMAND ----------

# DBTITLE 1,for_promotionalsale
# df_promotionalsale_tb = spark.sql(f"select * from {catalog_db_schema}.promotionsale")
# df_trx_tb = spark.sql(f"select * from {catalog_db_schema}.transactionheader") 
# df_transactions_tb = spark.sql(f"select * from {catalog_db_schema}.transactions") 
# df_country_currency_tb = spark.sql(f"select * from {catalog_db_schema}.country_currency_n")

# df_promotionalsale = (
#     df_promotionalsale_tb.alias('a')
#     .join(
#         df_transactions_tb.alias('b'),
#         (col('a.transactionid') == col('b.transactionid')) &
#         (col('a.transactionlinenumber') == col('b.transactionlinenumber')),
#         "left"
#     )
#     .join(df_trx_tb.alias('c'), col('c.transactionid') == col('b.transactionid'), "left")
#     .join(df_country_currency_tb.alias('d'), col('d.country_code') == col('a.country_code'), "left")
#     .select(
#         col('a.*'),
#         col('c.datesale').alias('datesale'),
#         col('d.currency_code')
#     )
#     .withColumn(
#         'sale_month',
#         when(col('datesale').isNotNull(), date_format(to_date(col('datesale')), 'yyyy-MM'))
#     )
# )

# df_promotionalsale = (
#     df_promotionalsale
#     .join(currency_eur, 
#           (col("currency_code") == col("currency_code_eur")) &
#           (col("sale_month") == col("month_eur")), 
#           "left")
#     .join(currency_usd, 
#           (col("currency_code") == col("currency_code_usd")) &
#           (col("sale_month") == col("month_usd")), 
#           "left")
#     .withColumn("rate_eur", coalesce(col("rate_eur"), lit(0)))
#     .withColumn("rate_usd", coalesce(col("rate_usd"), lit(0)))
# )

# promotionalsale_numeric_cols = [
#     'totaldiscountedamount',
#     'unitarypricetax'
# ]
# promotionalsale_drop_cols = ['sale_month','currency_code_eur','month_eur','rate_eur','currency_code_usd','month_usd','rate_usd','datesale','datesale']

# # Keep original + calculated columns
# exprs = [col("*")]

# for c in promotionalsale_numeric_cols:
#     exprs.append(
#         F.round(F.when(col("rate_eur") == 0, lit(0)).otherwise(col(c) / col("rate_eur")), 4).alias(f"{c}_eur")
#     )
#     exprs.append(
#         F.round(F.when(col("rate_usd") == 0, lit(0)).otherwise(col(c) / col("rate_usd")), 4).alias(f"{c}_usd")
#     )

# df_promotionalsale_final = df_promotionalsale.select(*exprs)

# # Drop unwanted columns in one go
# df_promotionalsale_final = df_promotionalsale_final.drop(*promotionalsale_drop_cols)



# COMMAND ----------

# DBTITLE 1,for_promotionsale_workingModel
# df_promotionalsale_tb = spark.sql(f"select * from {catalog_db_schema}.promotionsale")
# df_trx_tb = spark.sql(f"select * from {catalog_db_schema}.transactionheader")
# df_transactions_tb = spark.sql(f"select * from {catalog_db_schema}.transactions")
# df_country_currency_tb = spark.sql(f"select * from {catalog_db_schema}.country_currency_n")

# promotionalsale_numeric_cols = ['totaldiscountedamount','unitarypricetax',] 

# promotionalsale_drop_cols = ['sale_month','currency_code_eur','month_eur','rate_eur','currency_code_usd','month_usd','rate_usd','datesale','datesale']

# df_promotionalsale = (
#     df_promotionalsale_tb.alias('a')
#     .join(
#         df_transactions_tb.alias('b'),
#         (col('a.transactionid') == col('b.transactionid')) &
#         (col('a.transactionlinenumber') == col('b.transactionlinenumber')),
#         how='left'
#     )
#     .join(df_trx_tb.alias('c'), col('c.transactionid') == col('b.transactionid'), how='left')
#     .join(df_country_currency_tb.alias('d'), col('d.country_code') == col('a.country_code'), how='left')
#     .select(
#         col('a.*'),
#         col('c.datesale').alias('datesale'),
#         col('d.currency_code')
#     )
# ).withColumn('sale_month',when(col('datesale').isNotNull(), date_format(to_date(col('datesale')), 'yyyy-MM'))
#     .otherwise(lit(None)))

# df_promotionalsale_eur = df_promotionalsale.join(
#     currency_eur,
#     (df_promotionalsale.currency_code == currency_eur.currency_code_eur) &
#     (df_promotionalsale.sale_month == currency_eur.month_eur),
#     how='left'
# )

# df_promotionalsale_usd = df_promotionalsale_eur.join(
#     currency_usd,
#     (df_promotionalsale_eur.currency_code == currency_usd.currency_code_usd) &
#     (df_promotionalsale_eur.sale_month == currency_usd.month_usd),
#     how='left'
# )


# df_promotionalsale_usd = df_promotionalsale_usd.withColumn('rate_eur', coalesce(col('rate_eur'), lit(0))).withColumn('rate_usd', coalesce(col('rate_usd'), lit(0)))

# for c in promotionalsale_numeric_cols:
#     df_promotionalsale_usd = df_promotionalsale_usd.withColumn(
#         f"{c}_eur",
#         round(when(col("rate_eur") == 0, lit(0)).otherwise(col(c) / col("rate_eur")), 4)
#     ).withColumn(
#         f"{c}_usd",
#         round(when(col("rate_usd") == 0, lit(0)).otherwise(col(c) / col("rate_usd")), 4)
#     )
# for c in promotionalsale_drop_cols:
#     df_promotionalsale_usd = df_promotionalsale_usd.drop(c)

# df_promotionalsale_final = df_promotionalsale_usd

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__silver.currency_table  where month='2025-10' and code='JMD'

# COMMAND ----------

# DBTITLE 1,dumping the currency data to silver layer
# trx_final.limit(1000) .write.format("delta") \
#     .mode("overwrite") \
#      .saveAsTable(f"{catalog_db_schema}.transactionheader_currency")
# df_trx_header_cur = spark.table(f"{catalog_db_schema}.transactionheader_currency")


# #temp tables for currency storage
# df_transactions_cur = (
#     transactions_final.alias("t")
#     .join(df_trx_header_cur.alias("h"), col("t.transactionid") == col("h.transactionid"), "inner")
#     .select("t.*")  # or select specific + add your currency columns
# )
# df_transactions_cur.write.format("delta") \
#     .mode("overwrite") \
#      .saveAsTable((f"{catalog_db_schema}.transactions_currency"))

