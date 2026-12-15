# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# DBTITLE 1,dim_stations Column Mapping (Source → Target)
import pandas as pd

dbutils.widgets.text("catalog_name", "new_mobilities_and_marketing", "Catalog")
dbutils.widgets.text("silver_schema_name", "ba_retaildatahub__d__silver", "Silver schema")
dbutils.widgets.text("gold_schema_name", "ba_retaildatahub__d__gold", "Gold schema")
dbutils.widgets.text("target_table_name", "dim_stations", "Target table")
dbutils.widgets.text("poi_details_table_name", "poi_details", "POI Details table")
dbutils.widgets.text("sda_table_name", "sda_stations", "SDA stations table")
dbutils.widgets.text("coco_table_name", "coco_stations", "COCO stations table")
dbutils.widgets.text("codo_table_name", "codo_stations", "CODO stations table")
dbutils.widgets.text("ods_affiliates_table_name", "ods_affiliates", "ODS affiliates table")
dbutils.widgets.text("load_date", "", "Load date YYYY-MM-DD (blank = current_date)")
CATALOG = dbutils.widgets.get("catalog_name").strip()
SILVER_SCHEMA = dbutils.widgets.get("silver_schema_name").strip()
GOLD_SCHEMA = dbutils.widgets.get("gold_schema_name").strip()
TARGET_TABLE = dbutils.widgets.get("target_table_name").strip()
POI_DETAILS_TABLE = dbutils.widgets.get("poi_details_table_name").strip()
SDA_TABLE = dbutils.widgets.get("sda_table_name").strip()
COCO_TABLE = dbutils.widgets.get("coco_table_name").strip()
CODO_TABLE = dbutils.widgets.get("codo_table_name").strip()
ODS_AFFILIATES_TABLE = dbutils.widgets.get("ods_affiliates_table_name").strip()
LOAD_DATE_PARAM = dbutils.widgets.get("load_date").strip()
schema = f"{CATALOG}.{SILVER_SCHEMA}"

rows = [
    # --- station_key ---
    ("station_key", "N/A", "N/A", "Generated at gold layer (surrogate key via ROW_NUMBER or monotonically_increasing_id)"),

    # --- station_code ---
    ("station_code", f"{schema}.poi_details", "location_id", "Primary source: POI Details.[Code]. Direct mapping."),
    ("station_code", f"{schema}.sda_stations", "sapcode", "Fallback for Affiliates/worldwide when POI Details is NULL."),
    ("station_code", f"{schema}.coco_stations", "stationcode", "COCO France: used to join with POI; fallback if POI is NULL (COCO.code_implant)."),
    ("station_code", f"{schema}.codo_stations", "code_implant", "CODO France: used to join with POI; fallback if POI is NULL (CODO.StationCode)."),

    # --- country_alpha_code ---
    ("country_alpha_code", f"{schema}.ods_affiliates", "iso_alpha2", "Country master. Resolved from POI country to ods_affiliates; ISO alpha-2 is stored in Gold."),

    # --- station geography attributes ---
    ("zone", f"{schema}.ods_affiliates", "region", "Country-level zone currently derived from ODS Affiliates. Kept in dim_stations while the standalone dim_geography source is pending business confirmation."),
    ("sub_zone", f"{schema}.ods_affiliates", "sub_region", "Country-level sub-zone currently derived from ODS Affiliates. Kept in dim_stations while the standalone dim_geography source is pending business confirmation."),
    ("region_or_province", f"{schema}.poi_details", "Region / region_or_province (when exposed)", "Business requirement source is POI Finder Region. Current poi_details metadata does not expose a Region field; SDA regionorprovince is used only as fallback for SDA-enriched/fallback stations."),
    ("city", f"{schema}.poi_details", "city", "Station city from POI Details. NULL for fallback-only stations unless an approved fallback mapping is added later."),

    # --- station_name ---
    ("station_name", f"{schema}.poi_details", "contractual_name / digital_name", "Primary POI station name: contractual_name, then digital_name; SDA title is fallback."),
    ("station_name", f"{schema}.sda_stations", "title", "Fallback for Affiliates/worldwide when POI Details is NULL."),

    # --- management_mode ---
    ("management_mode", f"{schema}.poi_details", "business_model_name", "POI Details business model name."),

    # --- telephone ---
    ("telephone", f"{schema}.poi_details", "mobile", "POI Details.[mobile]. Direct mapping for all sources."),

    # --- mail ---
    ("mail", f"{schema}.poi_details", "mail", "POI Details.[mail]. Direct mapping for all sources."),

    # --- opening_hours ---
    ("contractual_opening_hours", f"{schema}.poi_details", "N/A", "Not present in supplied poi_details metadata; COCO openinghours used when available."),

    # --- brand ---
    ("brand", f"{schema}.poi_details", "brand_name", "POI Details.[brand_name]. Direct mapping for all sources."),

    # --- store_type ---
    ("store_type", f"{schema}.sda_stations", "shopactivity", "Affiliates/worldwide: IF UPPER(shopactivity) = 'YES' THEN 'Boutique' ELSE NULL."),
    ("store_type", f"{schema}.coco_stations", "storetype", "COCO France: COCO.[Modèle de Boutique]. Direct mapping."),
    ("store_type", f"{schema}.codo_stations", "design_boutique", "CODO France: CODO.[Design boutique]. Direct mapping."),

    # --- shop_size ---
    ("shop_size", f"{schema}.sda_stations", "shopsize", "Affiliates/worldwide: StationData.[ShopSize]. Direct mapping."),
    ("shop_size", f"{schema}.coco_stations", "shopsize", "COCO France: COCO.[Surface]. Direct mapping."),
    ("shop_size", f"{schema}.codo_stations", "m2_boutique", "CODO France: CODO.[m2 boutique]. Direct mapping (DOUBLE → STRING)."),

    # --- station_location_type ---
    ("station_location_type", f"{schema}.sda_stations", "N/A (column not found)", "Affiliates: doc says StationData.[StationLocation] — column not found in silver sda_stations. Needs investigation."),
    ("station_location_type", f"{schema}.coco_stations", "stationlocationtype", "COCO France: COCO.[Archéstation]. Direct mapping."),
    ("station_location_type", f"{schema}.codo_stations", "archestation", "CODO France: CODO.[Archéstation]. Direct mapping."),

    # --- multienergies ---
    ("multienergies", f"{schema}.sda_stations", "multienergies", "Affiliates: StationData.[MultiEnergies]. CAST STRING to BOOLEAN."),
    ("multienergies", f"{schema}.coco_stations", "multienergies", "COCO France: COCO.[MultiEnergies]. CAST STRING to BOOLEAN."),
    ("multienergies", f"{schema}.codo_stations", "type_de_distribution_source__sites_actifs", "CODO France: CODO.[Type de distribution]. Transform to BOOLEAN."),

    # --- total_parking_places ---
    ("total_parking_places", f"{schema}.sda_stations", "parkingplaces", "Affiliates: SDA.[ParkingPlaces]. CAST(parkingplaces AS INT)."),
    ("total_parking_places", f"{schema}.coco_stations", "parkingvl + parkingpl + parkingpmr", "COCO France: Derived as CAST(parkingvl AS INT) + CAST(parkingpl AS INT) + CAST(parkingpmr AS INT)."),
    ("total_parking_places", f"{schema}.codo_stations", "nbre_parking_vl + nbre_parking_pl + nbre_parking_pmr", "CODO France: Derived as CAST(nbre_parking_vl AS INT) + CAST(nbre_parking_pl AS INT) + CAST(nbre_parking_pmr AS INT)."),

    # --- parking_vl ---
    ("parking_vl", f"{schema}.sda_stations", "NULL", "Affiliates/worldwide: Not available (NA per doc)."),
    ("parking_vl", f"{schema}.coco_stations", "parkingvl", "COCO France: COCO.[ParkingVL]. CAST to INT."),
    ("parking_vl", f"{schema}.codo_stations", "nbre_parking_vl", "CODO France: CODO.[Nbre parking VL]. CAST to INT."),

    # --- parking_pl ---
    ("parking_pl", f"{schema}.sda_stations", "NULL", "Affiliates/worldwide: Not available (NA per doc)."),
    ("parking_pl", f"{schema}.coco_stations", "parkingpl", "COCO France: COCO.[ParkingPL]. CAST to INT."),
    ("parking_pl", f"{schema}.codo_stations", "nbre_parking_pl", "CODO France: CODO.[Nbre parking PL]. CAST to INT."),

    # --- parking_pmr ---
    ("parking_pmr", f"{schema}.sda_stations", "NULL", "Affiliates/worldwide: Not available (NA per doc)."),
    ("parking_pmr", f"{schema}.coco_stations", "parkingpmr", "COCO France: COCO.[ParkingPMR]. CAST to INT."),
    ("parking_pmr", f"{schema}.codo_stations", "nbre_parking_pmr", "CODO France: CODO.[Nbre parking PMR]. CAST to INT."),

    # --- parking_area ---
    ("parking_area", "TBD", "TBD", "TBD — No confirmed source. Doc says 'To be added in SDA or POI Details'. NULL for now."),

    # --- bay_places ---
    ("bay_places", f"{schema}.sda_stations", "carservicesactivity", "Affiliates: CASE WHEN UPPER(carservicesactivity) = 'YES' THEN '1+' ELSE NULL END."),
    ("bay_places", f"{schema}.coco_stations", "NULL", "COCO France: Column not available in silver table."),
    ("bay_places", f"{schema}.codo_stations", "nbre_de_baies_avec_activite_commerciale", "CODO France: CODO.[Nbre de baies avec activité commerciale]. Direct mapping."),

    # --- double_entrance ---
    ("double_entrance", f"{schema}.sda_stations", "NULL", "Affiliates/worldwide: Not available (NA per doc)."),
    ("double_entrance", f"{schema}.coco_stations", "doubleentrance", "COCO France: COCO.[DoubleEntrance]. CAST(doubleentrance AS BOOLEAN) — source is LONG (1=Yes, NULL/0=No)."),
    ("double_entrance", f"{schema}.codo_stations", "alcool_au_frais_2_portes", "CODO France: CODO.[Alcool au frais (2 portes)]. Transform STRING to BOOLEAN."),

    # --- pricing_modelsfs ---
    ("pricing_modelsfs", f"{schema}.sda_stations", "NULL", "Affiliates/worldwide: Not available (NA per doc)."),
    ("pricing_modelsfs", f"{schema}.coco_stations", "pricingmodelsfs", "COCO France: COCO.[PricingModelSFS]. Direct mapping (Politique de prix)."),
    ("pricing_modelsfs", f"{schema}.codo_stations", "NULL", "CODO France: Column not available in silver table."),

    # --- zip_code ---
    ("zip_code", f"{schema}.poi_details", "zip_code", "POI Details.[zip_code]. Direct mapping for all sources. Preserve leading zeros."),
    ("zip_code", f"{schema}.sda_stations", "zipcode", "Fallback for Affiliates/worldwide when POI Details is NULL."),

    # --- street_address ---
    ("street_address", f"{schema}.poi_details", "street_address", "POI Details.[street_address]. Direct mapping for all sources."),
    ("street_address", f"{schema}.sda_stations", "address", "Fallback for Affiliates/worldwide when POI Details is NULL."),

    # --- latitude ---
    ("latitude", f"{schema}.poi_details", "latitude", "POI Details.[latitude]. CAST(latitude AS DECIMAL(10,8)). Source is STRING."),
    ("latitude", f"{schema}.sda_stations", "gpslatitude", "Fallback for Affiliates/worldwide when POI is NULL. CAST(gpslatitude AS DECIMAL(10,8))."),

    # --- longitude ---
    ("longitude", f"{schema}.poi_details", "longitude", "POI Details.[longitude]. CAST(longitude AS DECIMAL(10,8)). Source is STRING."),
    ("longitude", f"{schema}.sda_stations", "gpslongitude", "Fallback for Affiliates/worldwide when POI is NULL. CAST(gpslongitude AS DECIMAL(10,8))."),

    # --- data_source ---
    ("data_source", "N/A", "N/A", "Generated at gold layer. Discriminator: 'SDA' / 'POI_FINDER' / 'COCO' / 'CODO' based on source row origin."),

    # --- effective_from_date ---
    ("effective_from_date", "N/A", "N/A", "Generated at gold layer. SCD Type 2 start date."),

    # --- effective_to_date ---
    ("effective_to_date", "N/A", "N/A", "Generated at gold layer. SCD Type 2 end date (NULL = current record)."),

    # --- is_active ---
    ("is_active", "N/A", "N/A", "Generated at gold layer. SCD Type 2 active flag (TRUE = current record)."),
]

df = pd.DataFrame(rows, columns=["target_column", "source_table", "source_column", "transformation"])
display(df)

# COMMAND ----------

# DBTITLE 1,Step 1 — Stage source data (POI-first)
from pyspark.sql import functions as F, Window
from delta.tables import DeltaTable

spark.conf.set("spark.sql.ansi.enabled", "false")

silver = f"{CATALOG}.{SILVER_SCHEMA}"
gold   = f"{CATALOG}.{GOLD_SCHEMA}"
TARGET = f"{gold}.{TARGET_TABLE}"
poi_raw = spark.table(f"{silver}.{POI_DETAILS_TABLE}")
sda     = spark.table(f"{silver}.{SDA_TABLE}")
coco    = spark.table(f"{silver}.{COCO_TABLE}")
codo    = spark.table(f"{silver}.{CODO_TABLE}")
aff     = spark.table(f"{silver}.{ODS_AFFILIATES_TABLE}")
# Validate explicit dates in Python; preserve Spark session date for blank widget.
from datetime import date

if LOAD_DATE_PARAM:
    try:
        LOAD_DATE_VALUE = date.fromisoformat(LOAD_DATE_PARAM)
        if LOAD_DATE_VALUE.isoformat() != LOAD_DATE_PARAM:
            raise ValueError("Expected yyyy-MM-dd")
    except ValueError as exc:
        raise ValueError(
            f"Invalid load_date: {LOAD_DATE_PARAM}. Expected YYYY-MM-DD."
        ) from exc
else:
    LOAD_DATE_VALUE = spark.sql("SELECT current_date() AS d").first()["d"]
print(f"Target: {TARGET}")
print(f"Load date: {LOAD_DATE_VALUE}")

# Required columns are deliberately limited to fields used by the approved design.
required = {
    "poi_details": {
        "location_id", "country", "contractual_name", "digital_name", "business_model_name",
        "mobile", "mail", "brand_name", "zip_code", "street_address", "city", "latitude", "longitude"
    },
    "ods_affiliates": {"iso_alpha2", "country_name", "region", "sub_region"},
}
# Business requirement maps RegionOrProvince to POI Finder.[Region].
# Current supplied poi_details metadata does not expose a Region column.
# Detect it if the POI Silver contract adds it later; until then use SDA.regionorprovince
# only where an SDA station/enrichment record is available.
POI_REGION_COL = next(
    (c for c in ["region", "Region", "region_or_province", "regionorprovince"] if c in poi_raw.columns),
    None
)
if POI_REGION_COL is None:
    print("WARNING: poi_details does not currently expose POI Finder Region; "
          "region_or_province will use SDA.regionorprovince where available and otherwise remain NULL.")

if "regionorprovince" not in sda.columns:
    raise ValueError("sda_stations.regionorprovince is required as the current fallback for region_or_province.")

frames = {"poi_details": poi_raw, "ods_affiliates": aff}
for name, cols in required.items():
    missing = sorted(cols - set(frames[name].columns))
    if missing:
        raise ValueError(f"{name} missing required columns: {missing}")

def clean_str(c):
    return F.when(F.trim(c.cast("string")) != "", F.trim(c.cast("string")))

def str_to_bool(c):
    x = F.upper(F.trim(c.cast("string")))
    return (
        F.when(x.isin("YES", "TRUE", "1", "OUI"), F.lit(True))
         .when(x.isin("NO", "FALSE", "0", "NON"), F.lit(False))
    )

# POI Finder Region is the approved primary business source when it is exposed in poi_details.
# SDA.regionorprovince is a controlled fallback only for stations that have an SDA record.
poi_region_expr = (
    clean_str(F.col(f"p.`{POI_REGION_COL}`"))
    if POI_REGION_COL
    else F.lit(None).cast("string")
)

def non_empty_to_bool(c):
    return F.when(c.isNotNull() & (F.trim(c.cast("string")) != ""), F.lit(True))

def to_int(c):
    x = F.trim(c.cast("string"))
    return F.when(x.rlike(r"^-?\d+$"), x.cast("int"))

def to_dec(c, precision="12,8"):
    x = F.trim(c.cast("string"))
    return F.when(x.rlike(r"^-?\d+(\.\d+)?$"), x.cast("double").cast(f"decimal({precision})"))

def first_existing(df, names):
    for n in names:
        if n in df.columns:
            return n
    return None

# ------------------------------------------------------------------
# 1A. Deduplicate POI at location_id.
# Use an available modification timestamp if present; otherwise fail
# when duplicates cannot be resolved deterministically.
# ------------------------------------------------------------------
poi_mod_col = first_existing(
    poi_raw,
    ["Date_modification", "date_modification", "update_date"]
)

poi_non_null = poi_raw.filter(clean_str(F.col("location_id")).isNotNull())

if poi_mod_col:
    w_poi = Window.partitionBy(clean_str(F.col("location_id"))).orderBy(
        F.col(poi_mod_col).desc_nulls_last()
    )
    poi = (
        poi_non_null
        .withColumn("_rn", F.row_number().over(w_poi))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
else:
    poi_dups = (
        poi_non_null
        .groupBy(clean_str(F.col("location_id")).alias("location_id"))
        .count()
        .filter(F.col("count") > 1)
    )
    if poi_dups.limit(1).count() > 0:
        display(poi_dups)
        raise ValueError(
            "poi_details has duplicate location_id values and no supported modification "
            "timestamp was found to select the current POI record."
        )
    poi = poi_non_null

# ------------------------------------------------------------------
# 1B. Country master: ods_affiliates.
# Business rule: ods_affiliates has one row per country.
#
# POI.country can be either ISO alpha-2 or country name. Match both
# without inventing another country mapping.
# ------------------------------------------------------------------
aff_country_name_col = "country_name"
aff_iso_col = "iso_alpha2"

aff_master = (
    aff.select(
        F.upper(clean_str(F.col(aff_iso_col))).alias("_country_alpha_code"),
        clean_str(F.col(aff_country_name_col)).alias("_country_name"),
        clean_str(F.col("nom_court_ne")).alias("_affiliate_name"),
        clean_str(F.col("region")).alias("_zone"),
        clean_str(F.col("sub_region")).alias("_sub_zone")
    )
    .filter(F.col("_country_alpha_code").isNotNull())
)

# Source is confirmed unique by ISO code. Fail if upstream changes that contract.
# Check AFTER normalizing ISO codes, so 'fr', 'FR' and ' FR ' collide.
aff_dup = (
    aff_master.groupBy("_country_alpha_code")
    .count()
    .filter(F.col("count") > 1)
)
if aff_dup.limit(1).count() > 0:
    display(aff_dup)
    raise ValueError(
        "ods_affiliates contains duplicate normalized iso_alpha2 country codes."
    )

# ------------------------------------------------------------------
# 1C. Operational sources are enrichment/fallback sources.
# POI remains the primary station population.
# ------------------------------------------------------------------
sda_code  = "sapcode"
coco_code = "stationcode"
codo_code = "code_implant"

sda_one  = sda.dropDuplicates([sda_code])
coco_one = coco.dropDuplicates([coco_code])
codo_one = codo.dropDuplicates([codo_code])

poi_base = (
    poi.alias("p")
    .join(
        aff_master.alias("a"),
        (
            F.upper(clean_str(F.col("p.country"))) == F.col("a._country_alpha_code")
        ) | (
            F.upper(clean_str(F.col("p.country"))) ==
            F.upper(F.col("a._country_name"))
        ),
        "left"
    )
    .join(
        sda_one.alias("s"),
        clean_str(F.col("p.location_id")) == clean_str(F.col(f"s.{sda_code}")),
        "left"
    )
    .join(
        coco_one.alias("c"),
        clean_str(F.col("p.location_id")) == clean_str(F.col(f"c.{coco_code}")),
        "left"
    )
    .join(
        codo_one.alias("d"),
        clean_str(F.col("p.location_id")) == clean_str(F.col(f"d.{codo_code}")),
        "left"
    )
)

# Source attribution:
# COCO/CODO/SDA means an operational source enriched the POI station.
# POI_FINDER means POI-only (including DODO/closed sites with no other source).
data_source = (
    F.when(F.col(f"c.{coco_code}").isNotNull(), F.lit("COCO"))
     .when(F.col(f"d.{codo_code}").isNotNull(), F.lit("CODO"))
     .when(F.col(f"s.{sda_code}").isNotNull(), F.lit("SDA"))
     .otherwise(F.lit("POI_FINDER"))
)

poi_staged = (
    poi_base.select(
        clean_str(F.col("p.location_id")).alias("station_code"),
        F.col("a._country_alpha_code").alias("country_alpha_code"),
        F.col("a._zone").alias("zone"),
        F.col("a._sub_zone").alias("sub_zone"),
        F.coalesce(poi_region_expr, clean_str(F.col("s.regionorprovince"))).alias("region_or_province"),
        clean_str(F.col("p.city")).alias("city"),
        F.coalesce(
            clean_str(F.col("p.contractual_name")),
            clean_str(F.col("p.digital_name")),
            clean_str(F.col("s.title"))
        ).alias("station_name"),
        clean_str(F.col("p.business_model_name")).alias("management_mode"),
        clean_str(F.col("p.mobile")).alias("telephone"),
        clean_str(F.col("p.mail")).alias("mail"),
        clean_str(F.col("c.openinghours")).alias("contractual_opening_hours"),
        clean_str(F.col("p.brand_name")).alias("brand"),
        F.coalesce(
            clean_str(F.col("c.storetype")),
            clean_str(F.col("d.design_boutique")),
            F.when(
                F.upper(clean_str(F.col("s.shopactivity"))) == "YES",
                F.lit("Boutique")
            )
        ).alias("store_type"),
        F.coalesce(
            clean_str(F.col("c.shopsize")),
            clean_str(F.col("d.m2_boutique")),
            clean_str(F.col("s.shopsize"))
        ).alias("shop_size"),
        F.coalesce(
            clean_str(F.col("c.stationlocationtype")),
            clean_str(F.col("d.archestation"))
        ).alias("station_location_type"),
        F.coalesce(
            str_to_bool(F.col("c.multienergies")),
            non_empty_to_bool(F.col("d.type_de_distribution_source__sites_actifs")),
            str_to_bool(F.col("s.multienergies"))
        ).alias("multienergies"),
        F.coalesce(
            to_int(F.col("c.parkingvl")) + to_int(F.col("c.parkingpl")) + to_int(F.col("c.parkingpmr")),
            to_int(F.col("d.nbre_parking_vl")) + to_int(F.col("d.nbre_parking_pl")) + to_int(F.col("d.nbre_parking_pmr")),
            to_int(F.col("s.parkingplaces"))
        ).alias("total_parking_places"),
        F.coalesce(to_int(F.col("c.parkingvl")), to_int(F.col("d.nbre_parking_vl"))).alias("parking_vl"),
        F.coalesce(to_int(F.col("c.parkingpl")), to_int(F.col("d.nbre_parking_pl"))).alias("parking_pl"),
        F.coalesce(to_int(F.col("c.parkingpmr")), to_int(F.col("d.nbre_parking_pmr"))).alias("parking_pmr"),
        F.lit(None).cast("decimal(10,2)").alias("parking_area"),
        F.coalesce(
            clean_str(F.col("d.nbre_de_baies_avec_activite_commerciale")),
            F.when(
                F.upper(clean_str(F.col("s.carservicesactivity"))) == "YES",
                F.lit("1+")
            )
        ).alias("bay_places"),
        F.coalesce(
            F.col("c.doubleentrance").cast("boolean"),
            non_empty_to_bool(F.col("d.alcool_au_frais_2_portes"))
        ).alias("double_entrance"),
        clean_str(F.col("c.pricingmodelsfs")).alias("pricing_modelsfs"),
        F.coalesce(clean_str(F.col("p.zip_code")), clean_str(F.col("s.zipcode"))).alias("zip_code"),
        F.coalesce(clean_str(F.col("p.street_address")), clean_str(F.col("s.address"))).alias("street_address"),
        to_dec(F.coalesce(F.col("p.latitude"), F.col("s.gpslatitude")), "12,8").alias("latitude"),
        to_dec(F.coalesce(F.col("p.longitude"), F.col("s.gpslongitude")), "12,8").alias("longitude"),
        data_source.alias("data_source")
    )
    .filter(F.col("station_code").isNotNull())
)

# ------------------------------------------------------------------
# 1D. Fallback station population:
# Retain stations from SDA/COCO/CODO that are entirely absent from POI.
# POI wins whenever the station exists in POI.
# ------------------------------------------------------------------
poi_codes = poi_staged.select("station_code").distinct()

# Country resolution for fallback-only stations.
# Rule: ods_affiliates remains the authoritative source of the final ISO alpha-2 value.
# COCO/CODO are France sources, so resolve FR through ods_affiliates rather than writing FR directly.
fr_country = (
    aff_master
    .filter(F.col("_country_alpha_code") == F.lit("FR"))
    .select(
        F.col("_country_alpha_code").alias("country_alpha_code"),
        F.col("_zone").alias("zone"),
        F.col("_sub_zone").alias("sub_zone")
    )
    .distinct()
)
if fr_country.count() != 1:
    display(fr_country)
    raise ValueError("Expected exactly one FR country mapping in ods_affiliates.")
fr_row = fr_country.first()
fr_code = fr_row["country_alpha_code"]
fr_zone = fr_row["zone"]
fr_sub_zone = fr_row["sub_zone"]

def france_fallback(code_col, source_name, df, station_name_col=None):
    return (
        df.alias("x")
        .select(
            clean_str(F.col(f"x.{code_col}")).alias("station_code"),
            F.lit(fr_code).cast("string").alias("country_alpha_code"),
            F.lit(fr_zone).cast("string").alias("zone"),
            F.lit(fr_sub_zone).cast("string").alias("sub_zone"),
            F.lit(None).cast("string").alias("region_or_province"),
            F.lit(None).cast("string").alias("city"),
            clean_str(F.col(f"x.{station_name_col}")).alias("station_name")
                if station_name_col else F.lit(None).cast("string").alias("station_name"),
            F.lit(None).cast("string").alias("management_mode"),
            F.lit(None).cast("string").alias("telephone"),
            F.lit(None).cast("string").alias("mail"),
            F.lit(None).cast("string").alias("contractual_opening_hours"),
            F.lit(None).cast("string").alias("brand"),
            F.lit(None).cast("string").alias("store_type"),
            F.lit(None).cast("string").alias("shop_size"),
            F.lit(None).cast("string").alias("station_location_type"),
            F.lit(None).cast("boolean").alias("multienergies"),
            F.lit(None).cast("int").alias("total_parking_places"),
            F.lit(None).cast("int").alias("parking_vl"),
            F.lit(None).cast("int").alias("parking_pl"),
            F.lit(None).cast("int").alias("parking_pmr"),
            F.lit(None).cast("decimal(10,2)").alias("parking_area"),
            F.lit(None).cast("string").alias("bay_places"),
            F.lit(None).cast("boolean").alias("double_entrance"),
            F.lit(None).cast("string").alias("pricing_modelsfs"),
            F.lit(None).cast("string").alias("zip_code"),
            F.lit(None).cast("string").alias("street_address"),
            F.lit(None).cast("decimal(12,8)").alias("latitude"),
            F.lit(None).cast("decimal(12,8)").alias("longitude"),
            F.lit(source_name).alias("data_source")
        )
        .filter(F.col("station_code").isNotNull())
        .join(poi_codes, "station_code", "left_anti")
    )

# SDA fallback: resolve SDA.affiliate against the ODS affiliate master and take ODS iso_alpha2.
# The final country_alpha_code always comes from ods_affiliates.
if "affiliate" not in sda_one.columns:
    raise ValueError("sda_stations.affiliate is required to resolve fallback SDA country through ods_affiliates.")

sda_country_map = (
    sda_one.alias("s")
    .join(
        aff_master.alias("a"),
        (F.upper(clean_str(F.col("s.affiliate"))) == F.upper(F.col("a._affiliate_name")))
        | (F.upper(clean_str(F.col("s.affiliate"))) == F.upper(F.col("a._country_name")))
        | (F.upper(clean_str(F.col("s.affiliate"))) == F.col("a._country_alpha_code")),
        "left"
    )
)

# Static alias mapping for SDA affiliates that don't match ods_affiliates naming.
_sda_affiliate_iso = {
    "CHINA-TSR": "CN", "CHINA-TMH": "CN",
    "GUINEA CONAKRY": "GN", "DOMINICAN REPUBLIC": "DO",
    "IVORY COAST": "CI", "N. CALEDONIA": "NC",
    "NEW GUINEA": "PG", "REUNION": "RE",
    "EQUATORIAL GUI.": "GQ", "DEMOCRATIC REPUBLIC OF CONGO": "CD",
}
_sda_alias_map = F.create_map(*[x for k, v in _sda_affiliate_iso.items() for x in (F.lit(k), F.lit(v))])

sda_fallback = (
    sda_country_map
    .select(
        clean_str(F.col("s.sapcode")).alias("station_code"),
        F.coalesce(
            F.col("a._country_alpha_code"),
            _sda_alias_map[F.upper(clean_str(F.col("s.affiliate")))]
        ).alias("country_alpha_code"),
        F.col("a._zone").alias("zone"),
        F.col("a._sub_zone").alias("sub_zone"),
        clean_str(F.col("s.regionorprovince")).alias("region_or_province"),
        F.lit(None).cast("string").alias("city"),
        clean_str(F.col("s.title")).alias("station_name"),
        F.lit(None).cast("string").alias("management_mode"),
        F.lit(None).cast("string").alias("telephone"),
        F.lit(None).cast("string").alias("mail"),
        F.lit(None).cast("string").alias("contractual_opening_hours"),
        F.lit(None).cast("string").alias("brand"),
        F.when(F.upper(clean_str(F.col("s.shopactivity"))) == "YES", F.lit("Boutique")).alias("store_type"),
        clean_str(F.col("s.shopsize")).alias("shop_size"),
        F.lit(None).cast("string").alias("station_location_type"),
        str_to_bool(F.col("s.multienergies")).alias("multienergies"),
        to_int(F.col("s.parkingplaces")).alias("total_parking_places"),
        F.lit(None).cast("int").alias("parking_vl"),
        F.lit(None).cast("int").alias("parking_pl"),
        F.lit(None).cast("int").alias("parking_pmr"),
        F.lit(None).cast("decimal(10,2)").alias("parking_area"),
        F.when(F.upper(clean_str(F.col("s.carservicesactivity"))) == "YES", F.lit("1+")).alias("bay_places"),
        F.lit(None).cast("boolean").alias("double_entrance"),
        F.lit(None).cast("string").alias("pricing_modelsfs"),
        clean_str(F.col("s.zipcode")).alias("zip_code"),
        clean_str(F.col("s.address")).alias("street_address"),
        to_dec(F.col("s.gpslatitude"), "12,8").alias("latitude"),
        to_dec(F.col("s.gpslongitude"), "12,8").alias("longitude"),
        F.lit("SDA").alias("data_source")
    )
    .filter(F.col("station_code").isNotNull())
    .join(poi_codes, "station_code", "left_anti")
)

# Validate that every resolved SDA fallback ISO code exists in ods_affiliates.
# Static aliases only normalize SDA affiliate naming; ods_affiliates remains
# the authoritative list of accepted country alpha-2 codes.
valid_ods_codes = (
    aff_master
    .select(
        F.col("_country_alpha_code").alias("valid_country_alpha_code")
    )
    .distinct()
)

invalid_sda_country = (
    sda_fallback
    .select("station_code", "country_alpha_code")
    .distinct()
    .join(
        valid_ods_codes,
        F.col("country_alpha_code") == F.col("valid_country_alpha_code"),
        "left_anti"
    )
)

if invalid_sda_country.limit(1).count() > 0:
    display(invalid_sda_country.orderBy("station_code"))
    raise ValueError(
        "SDA static country mapping produced ISO codes that do not exist "
        "in ods_affiliates. Gold load stopped before SCD2 processing."
    )

coco_fallback = france_fallback("stationcode", "COCO", coco_one)
codo_fallback = france_fallback("code_implant", "CODO", codo_one)

# Precedence among fallback-only sources: COCO -> CODO -> SDA.
coco_codes = coco_fallback.select("station_code").distinct()
codo_fallback = codo_fallback.join(coco_codes, "station_code", "left_anti")
fr_codes = coco_codes.unionByName(codo_fallback.select("station_code")).distinct()
sda_fallback = sda_fallback.join(fr_codes, "station_code", "left_anti")

df_staged = (
    poi_staged
    .unionByName(coco_fallback)
    .unionByName(codo_fallback)
    .unionByName(sda_fallback)
)

# Mandatory Gold quality rule: every station must resolve to ods_affiliates.iso_alpha2.
missing_country = (
    df_staged
    .filter(F.col("country_alpha_code").isNull())
    .select("station_code", "station_name", "data_source")
)
if missing_country.limit(1).count() > 0:
    display(missing_country.orderBy("data_source", "station_code"))
    raise ValueError(
        "Country validation failed: one or more stations could not be resolved "
        "to ods_affiliates.iso_alpha2. Gold load stopped before SCD2 processing."
    )

# One staged record per station business key.
dup_staged = (
    df_staged.groupBy("station_code").count().filter(F.col("count") > 1)
)
if dup_staged.limit(1).count() > 0:
    display(dup_staged)
    raise ValueError("Staging produced more than one record per station_code.")

# POI coverage is mandatory: no POI station may disappear because an enrichment source is absent.
poi_coverage_missing = (
    poi.select(clean_str(F.col("location_id")).alias("station_code")).distinct()
       .join(df_staged.select("station_code").distinct(), "station_code", "left_anti")
)
if poi_coverage_missing.limit(1).count() > 0:
    display(poi_coverage_missing)
    raise ValueError("POI-first coverage validation failed: POI stations are missing from staging.")

print(f"Staged stations: {df_staged.count():,}")
display(df_staged.groupBy("data_source").count().orderBy("data_source"))

# COMMAND ----------

# DBTITLE 1,Step 2 — Proper SCD Type 2 processing
# NOTE:
# xref_stations_geo is intentionally ON HOLD.
# dim_geography remains standalone until Business confirms its authoritative source and grain.
# These station-level geography attributes are therefore carried directly in dim_stations.
#

target = DeltaTable.forName(spark, TARGET)
target_df = spark.table(TARGET)

# Validate that the existing target has at most one active version per station.
active_dups = (
    target_df.filter(F.col("is_active") == True)
             .groupBy("station_code").count()
             .filter(F.col("count") > 1)
)
if active_dups.limit(1).count() > 0:
    display(active_dups)
    raise ValueError("dim_stations already contains multiple active versions for a station_code.")

active = (
    target_df.filter(F.col("is_active") == True)
    .select(
        "station_key", "station_code", "country_alpha_code", "zone", "sub_zone",
        "region_or_province", "city", "station_name",
        "management_mode", "telephone", "mail", "contractual_opening_hours",
        "brand", "store_type", "shop_size", "station_location_type",
        "multienergies", "total_parking_places", "parking_vl", "parking_pl",
        "parking_pmr", "parking_area", "bay_places", "double_entrance",
        "pricing_modelsfs", "zip_code", "street_address", "latitude",
        "longitude", "data_source", "effective_from_date"
    )
)

tracked = [
    "country_alpha_code", "zone", "sub_zone", "region_or_province", "city",
    "station_name", "management_mode", "telephone", "mail",
    "contractual_opening_hours", "brand", "store_type", "shop_size",
    "station_location_type", "multienergies", "total_parking_places",
    "parking_vl", "parking_pl", "parking_pmr", "parking_area", "bay_places",
    "double_entrance", "pricing_modelsfs", "zip_code", "street_address",
    "latitude", "longitude", "data_source"
]

cmp = (
    df_staged.alias("s")
    .join(active.alias("t"), "station_code", "left")
)

change_expr = None
for c in tracked:
    expr = ~F.col(f"s.{c}").eqNullSafe(F.col(f"t.{c}"))
    change_expr = expr if change_expr is None else (change_expr | expr)

cmp = (
    cmp.select(
        F.col("station_code"),
        *[F.col(f"s.{c}").alias(c) for c in tracked],
        F.col("t.station_key").alias("_station_key"),
        F.col("t.effective_from_date").alias("_effective_from_date"),
        change_expr.alias("_changed")
    )
)

new_rows = cmp.filter(F.col("_station_key").isNull())
same_day_changes = cmp.filter(
    F.col("_station_key").isNotNull()
    & F.col("_changed")
    & (F.col("_effective_from_date") == F.lit(LOAD_DATE_VALUE).cast("date"))
)
later_changes = cmp.filter(
    F.col("_station_key").isNotNull()
    & F.col("_changed")
    & (F.col("_effective_from_date") < F.lit(LOAD_DATE_VALUE).cast("date"))
)

# Same-day changed rows: update today's active version in place, preserving key/start date.
if same_day_changes.limit(1).count() > 0:
    updates = same_day_changes.select(
        F.col("_station_key").alias("station_key"),
        *tracked
    )
    (
        target.alias("t")
        .merge(updates.alias("s"), "t.station_key = s.station_key")
        .whenMatchedUpdate(set={c: F.col(f"s.{c}") for c in tracked})
        .execute()
    )

# Later-day changes: expire old active version at load_date - 1.
if later_changes.limit(1).count() > 0:
    expire = later_changes.select(F.col("_station_key").alias("station_key"))
    (
        target.alias("t")
        .merge(expire.alias("s"), "t.station_key = s.station_key")
        .whenMatchedUpdate(set={
            "effective_to_date": F.date_sub(F.lit(LOAD_DATE_VALUE).cast("date"), 1),
            "is_active": F.lit(False)
        })
        .execute()
    )

# Insert brand-new stations and later-day changed versions.
to_insert = (
    new_rows.select("station_code", *tracked)
    .unionByName(later_changes.select("station_code", *tracked))
)

if to_insert.limit(1).count() > 0:
    max_key = (
        spark.table(TARGET)
        .agg(F.coalesce(F.max("station_key"), F.lit(0)).alias("max_key"))
        .first()["max_key"]
    )
    w_key = Window.orderBy("station_code")
    inserts = (
        to_insert
        .withColumn(
            "station_key",
            (F.row_number().over(w_key) + F.lit(max_key)).cast("int")
        )
        .withColumn("effective_from_date", F.lit(LOAD_DATE_VALUE).cast("date"))
        .withColumn("effective_to_date", F.lit(None).cast("date"))
        .withColumn("is_active", F.lit(True))
        .select(
            "station_key", "station_code", *tracked,
            "effective_from_date", "effective_to_date", "is_active"
        )
    )
    inserts.write.format("delta").mode("append").saveAsTable(TARGET)

# IMPORTANT:
# Missing rows are NOT automatically expired. POI is the primary station population,
# and disappearance/deletion needs an explicitly approved business rule.

# COMMAND ----------

# DBTITLE 1,Step 3 — Post-load validation

final_df = spark.table(TARGET)

active_dups = (
    final_df.filter(F.col("is_active") == True)
            .groupBy("station_code").count()
            .filter(F.col("count") > 1)
)
if active_dups.limit(1).count() > 0:
    display(active_dups)
    raise ValueError("Post-load validation failed: multiple active station versions.")

key_dups = (
    final_df.groupBy("station_key").count().filter(F.col("count") > 1)
)
if key_dups.limit(1).count() > 0:
    display(key_dups)
    raise ValueError("Post-load validation failed: duplicate station_key.")

# All POI stations must have an active Gold station.
active_codes = (
    final_df.filter(F.col("is_active") == True)
            .select("station_code").distinct()
)
missing_poi_gold = (
    poi.select(clean_str(F.col("location_id")).alias("station_code")).distinct()
       .join(active_codes, "station_code", "left_anti")
)
if missing_poi_gold.limit(1).count() > 0:
    display(missing_poi_gold)
    raise ValueError("Post-load validation failed: POI stations missing from active dim_stations.")

print("dim_stations POI-first SCD2 load completed successfully.")
display(
    final_df.filter(F.col("is_active") == True)
            .groupBy("data_source").count()
            .orderBy("data_source")
)
