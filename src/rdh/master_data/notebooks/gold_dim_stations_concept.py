# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # RDH Gold - dim_stations_concept
# MAGIC
# MAGIC **Design**
# MAGIC - Gold grain: one SCD2 version per `station_code + concept_type + concept_class + concept_code`.
# MAGIC - POI Finder Products is authoritative.
# MAGIC - SDA, CODO and COCO are fallback/enrichment sources at **concept level**, not station level.
# MAGIC - Text is canonicalized before matching so case, accents, `_`, `-`, spacing and known spelling variants do not create duplicate concepts.
# MAGIC - Missing source rows do **not** automatically expire Gold rows.
# MAGIC - Same-day corrections update the active version in place; later-day changes create a new SCD2 version.
# MAGIC - `dim_stations` is the canonical station parent. `poi_details` is intentionally not required.\n# MAGIC - `surface_area`, `opening_hours_wash`, and `service_status` remain concept-level attributes. `service_status` describes the service, not the station.

# COMMAND ----------

from pyspark.sql import functions as F, Window
from pyspark.sql import types as T
from delta.tables import DeltaTable
from functools import reduce

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Widgets

# COMMAND ----------

dbutils.widgets.text("catalog_name", "new_mobilities_and_marketing", "Catalog")
dbutils.widgets.text("silver_schema_name", "ba_retaildatahub__d__silver", "Silver schema")
dbutils.widgets.text("gold_schema_name", "ba_retaildatahub__d__gold", "Gold schema")
dbutils.widgets.text("target_table_name", "dim_stations_concept", "Target table")

dbutils.widgets.text("poi_products_table_name", "poi_finder_products", "POI Finder products table")
dbutils.widgets.text("sda_table_name", "sda_stations", "SDA stations table")
dbutils.widgets.text("codo_table_name", "codo_stations", "CODO stations table")
dbutils.widgets.text("coco_table_name", "coco_stations", "COCO stations table")
dbutils.widgets.text("dim_stations_table_name", "dim_stations", "Gold dim_stations table")

dbutils.widgets.text("load_date", "", "Load date YYYY-MM-DD (blank = current_date)")

CATALOG = dbutils.widgets.get("catalog_name").strip()
SILVER_SCHEMA = dbutils.widgets.get("silver_schema_name").strip()
GOLD_SCHEMA = dbutils.widgets.get("gold_schema_name").strip()
TARGET_TABLE = dbutils.widgets.get("target_table_name").strip()
POI_PRODUCTS_TABLE = dbutils.widgets.get("poi_products_table_name").strip()
SDA_TABLE = dbutils.widgets.get("sda_table_name").strip()
CODO_TABLE = dbutils.widgets.get("codo_table_name").strip()
COCO_TABLE = dbutils.widgets.get("coco_table_name").strip()
DIM_STATIONS_TABLE = dbutils.widgets.get("dim_stations_table_name").strip()
LOAD_DATE_PARAM = dbutils.widgets.get("load_date").strip()

TARGET_FQN = f"`{CATALOG}`.`{GOLD_SCHEMA}`.`{TARGET_TABLE}`"
DIM_STATIONS_FQN = f"`{CATALOG}`.`{GOLD_SCHEMA}`.`{DIM_STATIONS_TABLE}`"
POI_FQN = f"`{CATALOG}`.`{SILVER_SCHEMA}`.`{POI_PRODUCTS_TABLE}`"
SDA_FQN = f"`{CATALOG}`.`{SILVER_SCHEMA}`.`{SDA_TABLE}`"
CODO_FQN = f"`{CATALOG}`.`{SILVER_SCHEMA}`.`{CODO_TABLE}`"
COCO_FQN = f"`{CATALOG}`.`{SILVER_SCHEMA}`.`{COCO_TABLE}`"

if LOAD_DATE_PARAM:
    load_date = F.to_date(F.lit(LOAD_DATE_PARAM))
    # Fail early for invalid parameter.
    if spark.range(1).select(load_date.alias("d")).first()["d"] is None:
        raise ValueError(f"Invalid load_date: {LOAD_DATE_PARAM}. Expected YYYY-MM-DD.")
    LOAD_DATE_VALUE = spark.range(1).select(load_date.alias("d")).first()["d"]
else:
    LOAD_DATE_VALUE = spark.sql("SELECT current_date() AS d").first()["d"]

print(f"Target: {TARGET_FQN}")
print(f"Load date: {LOAD_DATE_VALUE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Helpers and canonicalization

# COMMAND ----------

def assert_table_exists(fqn: str):
    try:
        spark.table(fqn).limit(1).collect()
    except Exception as e:
        raise RuntimeError(f"Required table is unavailable: {fqn}") from e


def assert_columns(df, required, source_name):
    missing = sorted(set(required) - set(df.columns))
    if missing:
        raise ValueError(f"{source_name}: missing required columns: {missing}")


def nonblank(c):
    return F.col(c).isNotNull() & (F.trim(F.col(c).cast("string")) != "")


def canonical_text(col):
    """Technical comparison value. Not stored as a separate Gold column."""
    x = F.upper(F.trim(col.cast("string")))
    # Common Latin/French accents -> ASCII for stable cross-source matching.
    x = F.translate(
        x,
        "ÀÁÂÃÄÅÆÇÈÉÊËÌÍÎÏÑÒÓÔÕÖØŒÙÚÛÜÝŸŠŽ",
        "AAAAAAACEEEEIIIINOOOOOOOUUUUYY SZ".replace(" ", "")
    )
    # Normalize separators/punctuation and collapse whitespace.
    x = F.regexp_replace(x, r"[_\-–—/]+", " ")
    x = F.regexp_replace(x, r"[^A-Z0-9& ]", " ")
    x = F.regexp_replace(x, r"\s+", " ")
    x = F.trim(x)
    # Known spelling / encoding variants observed in Silver samples.
    x = F.regexp_replace(x, r"\bVACCUM\b", "VACUUM")
    x = F.when(x.contains("MOTORZONE"), F.lit("MOTORZONE")).otherwise(x)
    return x


def canonical_code(col):
    return F.regexp_replace(canonical_text(col), " ", "_")


def display_from_code(col):
    return F.initcap(F.regexp_replace(col, "_", " "))


def normalize_country_suffix(code_col):
    # POI product codes frequently carry a two-letter country suffix.
    return F.regexp_replace(code_col, r"_[A-Z]{2}$", "")


def parse_date_safe(col):
    return F.coalesce(
        F.to_date(col),
        F.to_date(col, "yyyy-MM-dd"),
        F.to_date(col, "dd/MM/yyyy"),
        F.to_date(col, "MM/dd/yyyy")
    )


def positive_indicator(col_name):
    """CODO boolean/count indicator: true for OUI/YES/TRUE/1+ and positive numeric counts."""
    c = F.upper(F.trim(F.col(col_name).cast("string")))
    return (
        c.isin("OUI", "YES", "Y", "TRUE", "IN SERVICE", "INSERVICE", "ACTIVE") |
        (F.coalesce(F.col(col_name).try_cast("double"), F.lit(0.0)) > 0)
    )


def make_concept(df, station_col, concept_type, concept_class, raw_concept_col,
                 data_source, category_code=None, category_name=None,
                 subcategory_code=None, subcategory_name=None,
                 partner_col=None, brand_col=None, ownership_col=None, contract_col=None,
                 commercial_start_col=None, commercial_end_col=None,
                 surface_area_col=None, opening_hours_wash_col=None, service_status_col=None):
    raw = F.col(raw_concept_col) if isinstance(raw_concept_col, str) else raw_concept_col
    code = canonical_code(raw)
    return df.select(
        F.upper(F.trim(F.col(station_col).cast("string"))).alias("_station_code_norm"),
        F.lit(concept_type).alias("concept_type"),
        F.lit(concept_class).alias("concept_class"),
        code.alias("concept_code"),
        display_from_code(code).alias("concept_name"),
        (F.lit(category_code) if category_code is not None else F.lit(None).cast("string")).alias("concept_category_code"),
        (F.lit(category_name) if category_name is not None else F.lit(None).cast("string")).alias("concept_category_name"),
        (F.lit(subcategory_code) if subcategory_code is not None else F.lit(None).cast("string")).alias("concept_subcategory_code"),
        (F.lit(subcategory_name) if subcategory_name is not None else F.lit(None).cast("string")).alias("concept_subcategory_name"),
        (F.col(partner_col).cast("string") if partner_col else F.lit(None).cast("string")).alias("partner_name"),
        (F.col(brand_col).cast("string") if brand_col else F.lit(None).cast("string")).alias("concept_brand"),
        (F.col(ownership_col).cast("string") if ownership_col else F.lit(None).cast("string")).alias("ownership_type"),
        (F.col(contract_col).cast("string") if contract_col else F.lit(None).cast("string")).alias("contract_type"),
        (parse_date_safe(F.col(commercial_start_col)) if commercial_start_col else F.lit(None).cast("date")).alias("commercial_start_date"),
        (parse_date_safe(F.col(commercial_end_col)) if commercial_end_col else F.lit(None).cast("date")).alias("commercial_end_date"),
        (F.col(surface_area_col).try_cast("decimal(12,2)") if surface_area_col else F.lit(None).cast("decimal(12,2)")).alias("surface_area"),
        (F.col(opening_hours_wash_col).cast("string") if opening_hours_wash_col else F.lit(None).cast("string")).alias("opening_hours_wash"),
        (F.upper(F.trim(F.col(service_status_col).cast("string"))) if service_status_col else F.lit(None).cast("string")).alias("service_status"),
        F.lit(data_source).alias("data_source")
    ).filter(nonblank("_station_code_norm") & nonblank("concept_code"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Validate source and target tables

# COMMAND ----------

for fqn in [TARGET_FQN, DIM_STATIONS_FQN, POI_FQN, SDA_FQN, CODO_FQN, COCO_FQN]:
    assert_table_exists(fqn)

poi = spark.table(POI_FQN)
sda = spark.table(SDA_FQN)
codo = spark.table(CODO_FQN)
coco = spark.table(COCO_FQN)

assert_columns(poi, [
    "location_id", "product_code", "product_category_code", "product_sub_category_code",
    "commercial_start_date", "commercial_end_date", "product_match_status", "Date_modification"
], "POI Finder Products")
assert_columns(sda, [
    "sapcode", "sfsconcept", "restaurantorfoodconcept", "carconcept", "servicesconcept",
    "washconcept", "washbrand", "washaccessories", "hotbeverageserviceconcept",
    "hotbeverageconceptpartnername", "shopconceptpartnername", "shopconceptcontracttype",
    "baycontracttype", "jetwashbrand", "rolloverbrand", "surfaceconceptsfood", "modified"
], "SDA")
assert_columns(codo, [
    "code_implant", "lavage", "nbre_mp", "nbre_hp", "nbre_aspi", "nbre_lavetapis", "nbre_parfumeur",
    "carrefour_express", "shop_by_casino", "bonjour_market", "cuit_sur_place",
    "cafe_bonjour_sale__sucre", "cafe_bonjour_100_sucre", "la_croissanterie_sale__sucre",
    "stratto", "my_pie", "carglass", "doc_biker", "speedy", "speedy_compact", "baie_blanche",
    "amazon_lockers", "m2_concept", "updated_date"
], "CODO")
assert_columns(coco, ["stationcode", "storetype", "conceptshotbeverages", "updated_date"], "COCO")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Canonical active station parent

# COMMAND ----------

stations = (
    spark.table(DIM_STATIONS_FQN)
    .filter(F.col("is_active") == True)
    .select(
        F.col("station_code").alias("_canonical_station_code"),
        F.upper(F.trim(F.col("station_code"))).alias("_station_code_norm")
    )
    .filter(nonblank("_station_code_norm"))
)

station_dup = stations.groupBy("_station_code_norm").count().filter(F.col("count") > 1)
if station_dup.limit(1).count() > 0:
    display(station_dup)
    raise ValueError("dim_stations contains duplicate active station codes after normalization.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. POI Finder Products - authoritative concepts

# COMMAND ----------

json_schema = T.StructType([
    T.StructField("code", T.StringType()),
    T.StructField("label", T.StringType()),
    T.StructField("description", T.StringType())
])

poi_base = (
    poi
    .withColumn("_station_code_norm", F.upper(F.trim(F.col("location_id"))))
    .withColumn("_cat", F.from_json(F.col("product_category_code"), json_schema))
    .withColumn("_sub", F.from_json(F.col("product_sub_category_code"), json_schema))
    .withColumn("_cat_code", F.upper(F.col("_cat.code")))
    .withColumn("_cat_name", F.col("_cat.label"))
    .withColumn("_sub_code", F.upper(F.col("_sub.code")))
    .withColumn("_sub_name", F.col("_sub.label"))
    .withColumn("_product_code", normalize_country_suffix(canonical_code(F.col("product_code"))))
    .withColumn("_product_name", display_from_code(F.col("_product_code")))
    .withColumn("_commercial_start", parse_date_safe(F.col("commercial_start_date")))
    .withColumn("_commercial_end_raw", parse_date_safe(F.col("commercial_end_date")))
    .withColumn("_commercial_end", F.when(F.year(F.col("_commercial_end_raw")) >= 9999, F.lit(None).cast("date")).otherwise(F.col("_commercial_end_raw")))
    .withColumn("_modified_ts", F.col("Date_modification").cast("timestamp"))
    .filter(nonblank("_station_code_norm") & nonblank("_product_code"))
)

# Keep the latest source record for the same station/product classification.
poi_w = Window.partitionBy("_station_code_norm", "_cat_code", "_sub_code", "_product_code").orderBy(F.col("_modified_ts").desc_nulls_last())
poi_base = poi_base.withColumn("_rn", F.row_number().over(poi_w)).filter(F.col("_rn") == 1).drop("_rn")

# Business classification. Excluded categories (ENERGIES, LOYALTY, LUBRICANTS, EQUIPMENT) are not station concepts.
poi_classified = (
    poi_base
    .withColumn(
        "concept_type",
        F.when(F.col("_cat_code") == "CAR_WASH", "WASH")
         .when(F.col("_cat_code") == "FOOD", "FOOD")
         .when(F.col("_cat_code") == "TECHNICAL_BAY", "BAY_SERVICE")
         .when(F.col("_cat_code").isin("SERVICES", "TRUCK_SERVICES"), "OTHER_SERVICE")
         # SHOP is filtered below to business-relevant station concepts only; retail merchandise is not a concept.
         .when((F.col("_cat_code") == "SHOP") & (F.col("_sub_code") == "DRINK"), "HOT_BEVERAGE")
         .when((F.col("_cat_code") == "SHOP") & F.col("_product_code").isin("SHOPBYCASINO", "CARREFOUREXPRESS", "BOUTIQUEBONJOUR", "SHOPP"), "SHOP")
         .when((F.col("_cat_code") == "SHOP") & F.col("_product_code").isin("DARTY", "LACUREGOURMANDE", "LAGRANDERECRE", "MALIKS"), "CORNER")
    )
    .withColumn(
        "concept_class",
        F.when(
            (F.col("_cat_code") == "CAR_WASH") &
            ((F.col("_sub_code") == "VACUUM_CLEANER") | F.col("_product_code").contains("ASPIRATEUR") | F.col("_product_code").contains("VACUUM")),
            "ACCESSORY"
        ).when(
            (F.col("_cat_code") == "CAR_WASH") &
            (F.col("_sub_code") == "OTHER_WASH") &
            (F.col("_product_code").rlike("PARFUM|MAT|TAPIS|ASPIR|VACUUM")),
            "ACCESSORY"
        ).otherwise("CONCEPT")
    )
    # CAFE_BONJOUR is a controlled business concept across country-specific product codes.
    .withColumn(
        "concept_code",
        F.when((F.col("_cat_code") == "FOOD") & (F.col("_sub_code") == "CAFE_BONJOUR"), F.lit("CAFE_BONJOUR"))
         .when((F.col("_cat_code") == "CAR_WASH") & (F.col("_sub_code") == "JET_WASH"), F.lit("JET_WASH"))
         .when((F.col("_cat_code") == "CAR_WASH") & (F.col("_sub_code") == "ROLLOVER"), F.lit("ROLLOVER"))
         .when((F.col("_cat_code") == "CAR_WASH") & (F.col("_sub_code") == "MANUAL"), F.lit("HANDWASH"))
         .when((F.col("_cat_code") == "CAR_WASH") & (F.col("_sub_code") == "VACUUM_CLEANER"), F.lit("VACUUM_CLEANER"))
         .otherwise(F.col("_product_code"))
    )
    .withColumn("concept_name", display_from_code(F.col("concept_code")))
    .filter(F.col("concept_type").isNotNull())
)

poi_concepts = poi_classified.select(
    "_station_code_norm", "concept_type", "concept_class", "concept_code", "concept_name",
    F.col("_cat_code").alias("concept_category_code"),
    F.col("_cat_name").alias("concept_category_name"),
    F.col("_sub_code").alias("concept_subcategory_code"),
    F.col("_sub_name").alias("concept_subcategory_name"),
    F.lit(None).cast("string").alias("partner_name"),
    F.lit(None).cast("string").alias("concept_brand"),
    F.lit(None).cast("string").alias("ownership_type"),
    F.lit(None).cast("string").alias("contract_type"),
    F.col("_commercial_start").alias("commercial_start_date"),
    F.col("_commercial_end").alias("commercial_end_date"),
    F.lit("POI_FINDER").alias("data_source"),
    F.lit(1).alias("_source_priority")
).dropDuplicates(["_station_code_norm", "concept_type", "concept_class", "concept_code"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. SDA fallback/enrichment

# COMMAND ----------

# SDA fields can contain # and & separated concept lists. Splitting is applied only to concept-list fields.
def sda_exploded(raw_col, concept_type, concept_class="CONCEPT", partner_col=None, brand_col=None, contract_col=None):
    d = (
        sda
        .select("sapcode", raw_col, *(c for c in [partner_col, brand_col, contract_col] if c),
                "surfaceconceptsfood", "modified")
        .withColumn("_raw", F.col(raw_col).cast("string"))
        .withColumn("_raw", F.regexp_replace(F.col("_raw"), r"(?i)\s+&\s+", "#"))
        .withColumn("_raw_item", F.explode(F.split(F.col("_raw"), "#")))
        .filter(nonblank("_raw_item"))
        .filter(~canonical_text(F.col("_raw_item")).isin("NO", "NONE", "N A", "NA", "NOT APPLICABLE"))
    )
    return make_concept(
        d, "sapcode", concept_type, concept_class, F.col("_raw_item"), "SDA",
        partner_col=partner_col, brand_col=brand_col, contract_col=contract_col,
        surface_area_col="surfaceconceptsfood" if concept_type == "FOOD" else None
    )

sda_parts = [
    sda_exploded("sfsconcept", "SHOP", contract_col="shopconceptcontracttype"),
    sda_exploded("restaurantorfoodconcept", "FOOD"),
    sda_exploded("carconcept", "BAY_SERVICE", contract_col="baycontracttype"),
    sda_exploded("servicesconcept", "OTHER_SERVICE"),
    sda_exploded("washconcept", "WASH", brand_col="washbrand"),
    sda_exploded("washaccessories", "WASH", "ACCESSORY"),
    sda_exploded("hotbeverageserviceconcept", "HOT_BEVERAGE", partner_col="hotbeverageconceptpartnername")
]

# Partner shop concept is a real concept when present; keep the contract metadata.
sda_parts.append(make_concept(
    sda.filter(nonblank("shopconceptpartnername")), "sapcode", "SHOP", "CONCEPT", "shopconceptpartnername", "SDA",
    partner_col="shopconceptpartnername", contract_col="shopconceptcontracttype"
))

sda_concepts = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), sda_parts)

# Controlled aliases from observed SDA variants.
sda_concepts = (
    sda_concepts
    .withColumn("concept_code",
        F.when(F.col("concept_code").rlike("^CAFE_?BONJOUR$"), "CAFE_BONJOUR")
         .when(F.col("concept_code").rlike("^JET_?WASH$|^JETWASH$"), "JET_WASH")
         .when(F.col("concept_code").isin("VACUUM_CLEANERS", "VACUUM_CLEANER"), "VACUUM_CLEANER")
         .when(F.col("concept_code") == "MZ_MOTORZONE", "MOTORZONE")
         .otherwise(F.col("concept_code"))
    )
    .withColumn("concept_name", display_from_code(F.col("concept_code")))
    .withColumn("_source_priority", F.lit(2))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. CODO fallback/enrichment

# COMMAND ----------

codo_specs = [
    # (column, concept_type, concept_class, canonical code)
    ("carrefour_express", "SHOP", "CONCEPT", "CARREFOUR_EXPRESS"),
    ("shop_by_casino", "SHOP", "CONCEPT", "SHOP_BY_CASINO"),
    ("bonjour_market", "SHOP", "CONCEPT", "BONJOUR_MARKET"),
    ("cuit_sur_place", "FOOD", "CONCEPT", "CUIT_SUR_PLACE"),
    ("cafe_bonjour_sale__sucre", "FOOD", "CONCEPT", "CAFE_BONJOUR"),
    ("cafe_bonjour_100_sucre", "FOOD", "CONCEPT", "CAFE_BONJOUR"),
    ("la_croissanterie_sale__sucre", "FOOD", "CONCEPT", "LA_CROISSANTERIE"),
    ("stratto", "FOOD", "CONCEPT", "STRATTO"),
    ("my_pie", "FOOD", "CONCEPT", "MY_PIE"),
    ("carglass", "BAY_SERVICE", "CONCEPT", "CARGLASS"),
    ("doc_biker", "BAY_SERVICE", "CONCEPT", "DOC_BIKER"),
    ("speedy", "BAY_SERVICE", "CONCEPT", "SPEEDY"),
    ("speedy_compact", "BAY_SERVICE", "CONCEPT", "SPEEDY_COMPACT"),
    ("baie_blanche", "BAY_SERVICE", "CONCEPT", "BAIE_BLANCHE"),
    ("nbre_mp", "WASH", "CONCEPT", "ROLLOVER"),
    ("nbre_hp", "WASH", "CONCEPT", "JET_WASH"),
    ("nbre_aspi", "WASH", "ACCESSORY", "VACUUM_CLEANER"),
    ("nbre_lavetapis", "WASH", "ACCESSORY", "MAT_CLEANER"),
    ("nbre_parfumeur", "WASH", "ACCESSORY", "PERFUME"),
]

codo_parts = []
for col_name, ctype, cclass, ccode in codo_specs:
    d = codo.filter(positive_indicator(col_name))
    codo_parts.append(
        make_concept(
            d, "code_implant", ctype, cclass, F.lit(ccode), "CODO",
            surface_area_col="m2_concept" if ctype == "FOOD" else None
        )
    )

# Amazon Locker status describes the service itself.
# Keep the service for all nonblank statuses (e.g. INSERVICE / OUTOFSERVICE / OFFLINE)
# and track service_status through SCD2 instead of dropping non-active service states.
codo_parts.append(make_concept(
    codo.filter(nonblank("amazon_lockers")),
    "code_implant", "OTHER_SERVICE", "CONCEPT", F.lit("AMAZON_LOCKER"), "CODO",
    service_status_col="amazon_lockers"
))

codo_concepts = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), codo_parts).withColumn("_source_priority", F.lit(3))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. COCO fallback/enrichment

# COMMAND ----------

# COCO provides reliable Shop type and Hot Beverage concept in the supplied Silver structure.
coco_shop = make_concept(
    coco.filter(nonblank("storetype")), "stationcode", "SHOP", "CONCEPT", "storetype", "COCO"
)
coco_hot = make_concept(
    coco.filter(nonblank("conceptshotbeverages")), "stationcode", "HOT_BEVERAGE", "CONCEPT", "conceptshotbeverages", "COCO"
)
coco_concepts = coco_shop.unionByName(coco_hot, allowMissingColumns=True).withColumn("_source_priority", F.lit(4))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Union, canonical deduplication and source precedence

# COMMAND ----------

all_concepts = (
    poi_concepts
    .unionByName(sda_concepts, allowMissingColumns=True)
    .unionByName(codo_concepts, allowMissingColumns=True)
    .unionByName(coco_concepts, allowMissingColumns=True)
)

# Final canonical cleanup after all source-specific transformations.
all_concepts = (
    all_concepts
    .withColumn("concept_type", F.upper(F.trim(F.col("concept_type"))))
    .withColumn("concept_class", F.upper(F.trim(F.col("concept_class"))))
    .withColumn("concept_code", canonical_code(F.col("concept_code")))
    .withColumn("concept_name", display_from_code(F.col("concept_code")))
    .withColumn("partner_name", F.when(nonblank("partner_name"), F.initcap(F.trim(F.col("partner_name")))))
    .withColumn("concept_brand", F.when(nonblank("concept_brand"), F.initcap(F.trim(F.col("concept_brand")))))
    .withColumn("ownership_type", F.when(nonblank("ownership_type"), F.upper(F.trim(F.col("ownership_type")))))
    .withColumn("contract_type", F.when(nonblank("contract_type"), F.initcap(F.trim(F.col("contract_type")))))
    .filter(nonblank("_station_code_norm") & nonblank("concept_code"))
)

# POI > SDA > CODO > COCO for the same canonical concept relationship.
precedence_w = Window.partitionBy(
    "_station_code_norm", "concept_type", "concept_class", "concept_code"
).orderBy(F.col("_source_priority").asc())

source_precedence = (
    all_concepts
    .withColumn("_rn", F.row_number().over(precedence_w))
    .filter(F.col("_rn") == 1)
    .drop("_rn", "_source_priority")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 10. Resolve to canonical Gold station_code and validate orphans

# COMMAND ----------

orphans = source_precedence.join(stations, "_station_code_norm", "left_anti")
if orphans.limit(1).count() > 0:
    print(f"WARNING: {orphans.count()} concept rows do not resolve to an active dim_stations row and will be excluded.")
    display(orphans.select("_station_code_norm", "concept_type", "concept_class", "concept_code", "data_source").limit(100))

source_df = (
    source_precedence
    .join(stations, "_station_code_norm", "inner")
    .select(
        F.col("_canonical_station_code").alias("station_code"),
        "concept_type", "concept_class", "concept_code", "concept_name",
        "concept_category_code", "concept_category_name",
        "concept_subcategory_code", "concept_subcategory_name",
        "partner_name", "concept_brand", "ownership_type", "contract_type",
        "commercial_start_date", "commercial_end_date",
        "surface_area", "opening_hours_wash", "service_status", "data_source"
    )
)

NATURAL_KEY = ["station_code", "concept_type", "concept_class", "concept_code"]
TRACKED = [
    "concept_name", "concept_category_code", "concept_category_name",
    "concept_subcategory_code", "concept_subcategory_name",
    "partner_name", "concept_brand", "ownership_type", "contract_type",
    "commercial_start_date", "commercial_end_date",
    "surface_area", "opening_hours_wash", "service_status", "data_source"
]

source_dups = source_df.groupBy(*NATURAL_KEY).count().filter(F.col("count") > 1)
if source_dups.limit(1).count() > 0:
    display(source_dups)
    raise ValueError("Source contains duplicate canonical station concept natural keys after precedence resolution.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 11. SCD2 load

# COMMAND ----------

target_df = spark.table(TARGET_FQN)

required_target_cols = [
    "station_concept_key", *NATURAL_KEY, *TRACKED,
    "effective_from_date", "effective_to_date", "is_active"
]
assert_columns(target_df, required_target_cols, TARGET_FQN)

active_target = target_df.filter(F.col("is_active") == True)
active_dups = active_target.groupBy(*NATURAL_KEY).count().filter(F.col("count") > 1)
if active_dups.limit(1).count() > 0:
    display(active_dups)
    raise ValueError("Target contains more than one active row for a station concept natural key.")

s = source_df.alias("s")
t = active_target.alias("t")
join_cond = reduce(lambda a, b: a & b, [F.col(f"s.{c}").eqNullSafe(F.col(f"t.{c}")) for c in NATURAL_KEY])
joined = s.join(t, join_cond, "left")

changed_expr = reduce(
    lambda a, b: a | b,
    [~F.col(f"s.{c}").eqNullSafe(F.col(f"t.{c}")) for c in TRACKED]
)

classified = (
    joined
    .withColumn("_exists", F.col("t.station_concept_key").isNotNull())
    .withColumn("_changed", F.when(F.col("t.station_concept_key").isNull(), F.lit(False)).otherwise(changed_expr))
    .withColumn("_same_day", F.col("t.effective_from_date") == F.lit(LOAD_DATE_VALUE).cast("date"))
)

new_rows = classified.filter(~F.col("_exists")).select("s.*")
same_day_changes = classified.filter(F.col("_exists") & F.col("_changed") & F.col("_same_day")).select(
    F.col("t.station_concept_key").alias("station_concept_key"), "s.*"
)
later_changes = classified.filter(F.col("_exists") & F.col("_changed") & ~F.col("_same_day")).select(
    F.col("t.station_concept_key").alias("old_station_concept_key"), "s.*"
)

print(f"New concepts: {new_rows.count()}")
print(f"Same-day corrections: {same_day_changes.count()}")
print(f"Later-day SCD2 changes: {later_changes.count()}")

# Same-day corrections retain surrogate key and effective_from_date.
if same_day_changes.limit(1).count() > 0:
    delta = DeltaTable.forName(spark, f"{CATALOG}.{GOLD_SCHEMA}.{TARGET_TABLE}")
    updates = {c: f"s.{c}" for c in TRACKED}
    delta.alias("t").merge(
        same_day_changes.alias("s"),
        "t.station_concept_key = s.station_concept_key"
    ).whenMatchedUpdate(set=updates).execute()

# Later-day changes expire the previous active version at load_date - 1.
if later_changes.limit(1).count() > 0:
    delta = DeltaTable.forName(spark, f"{CATALOG}.{GOLD_SCHEMA}.{TARGET_TABLE}")
    delta.alias("t").merge(
        later_changes.select("old_station_concept_key").alias("s"),
        "t.station_concept_key = s.old_station_concept_key"
    ).whenMatchedUpdate(set={
        "effective_to_date": f"date_sub(date('{LOAD_DATE_VALUE}'), 1)",
        "is_active": "false"
    }).execute()

# New and later-day versions get new surrogate keys.
to_insert = new_rows.unionByName(later_changes.select(*source_df.columns))

if to_insert.limit(1).count() > 0:
    max_key = spark.table(TARGET_FQN).agg(F.coalesce(F.max("station_concept_key"), F.lit(0)).alias("m")).first()["m"]
    key_w = Window.orderBy(*[F.col(c) for c in NATURAL_KEY])
    inserts = (
        to_insert
        .withColumn("station_concept_key", F.lit(max_key) + F.row_number().over(key_w))
        .withColumn("effective_from_date", F.lit(LOAD_DATE_VALUE).cast("date"))
        .withColumn("effective_to_date", F.lit(None).cast("date"))
        .withColumn("is_active", F.lit(True))
        .select(*required_target_cols)
    )
    inserts.write.mode("append").saveAsTable(f"{CATALOG}.{GOLD_SCHEMA}.{TARGET_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 12. Post-load quality checks

# COMMAND ----------

post = spark.table(TARGET_FQN)

checks = {
    "duplicate surrogate keys": post.groupBy("station_concept_key").count().filter(F.col("count") > 1),
    "multiple active versions per natural key": post.filter("is_active = true").groupBy(*NATURAL_KEY).count().filter(F.col("count") > 1),
    "null/blank mandatory business fields": post.filter(
        F.col("station_code").isNull() | (F.trim("station_code") == "") |
        F.col("concept_type").isNull() | (F.trim("concept_type") == "") |
        F.col("concept_class").isNull() | (F.trim("concept_class") == "") |
        F.col("concept_code").isNull() | (F.trim("concept_code") == "") |
        F.col("concept_name").isNull() | (F.trim("concept_name") == "")
    ),
    "invalid SCD2 date range": post.filter(F.col("effective_to_date").isNotNull() & (F.col("effective_to_date") < F.col("effective_from_date"))),
}

failed = False
for name, df in checks.items():
    cnt = df.count()
    print(f"{name}: {cnt}")
    if cnt > 0:
        failed = True
        display(df.limit(100))

# Referential check for active concepts.
active_parent_norm = stations.select(F.col("_canonical_station_code").alias("station_code"))
missing_parent = post.filter("is_active = true").select("station_code").distinct().join(active_parent_norm, "station_code", "left_anti")
missing_parent_count = missing_parent.count()
print(f"active concepts missing active dim_stations parent: {missing_parent_count}")
if missing_parent_count > 0:
    failed = True
    display(missing_parent.limit(100))

if failed:
    raise ValueError("dim_stations_concept post-load validation failed. Review displayed errors.")

print("dim_stations_concept Gold load completed successfully.")
display(
    post.filter("is_active = true")
        .groupBy("concept_type", "concept_class", "data_source")
        .count()
        .orderBy("concept_type", "concept_class", "data_source")
)
