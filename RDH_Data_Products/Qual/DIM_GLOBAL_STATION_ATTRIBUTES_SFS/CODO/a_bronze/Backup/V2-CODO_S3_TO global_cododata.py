# Databricks notebook source
import os
from pyspark.sql.functions import col, lit, length, ltrim, rtrim, trim, regexp_replace,lower
import re
import unicodedata

# COMMAND ----------

file_path = "s3://awss-dataoasis-data-bucket/global_dim_dataproduct/Base_commerce_codo_v2.csv"

# target_table = "new_mobilities_and_marketing.ba_retaildatahub__a__bronze.GLOBAL_DIM_STATION_ATTRIBUTE_CODO_v2"

sheet_name = "Base_commerce_codo_v2"

print(f"Reading file {file_path} and sheet name {sheet_name} ")

# COMMAND ----------

codo_data = []
for file in dbutils.fs.ls(f'{file_path}'):
    codo_data.append(file.path)
print(codo_data)

# COMMAND ----------

# MAGIC %skip
# MAGIC required_columns = [
# MAGIC     "Code Implant",
# MAGIC     "Nom de Site",
# MAGIC     "Marque",
# MAGIC     "Canal de Vente",
# MAGIC     "Chef de r�gion",
# MAGIC     "Chef de secteur",
# MAGIC     "Shop Development Manager",
# MAGIC     "Wash Business Manager",
# MAGIC     "Arch�station",
# MAGIC     "Point de maillage",
# MAGIC     "% vol. Fleet 2025",
# MAGIC     "Nbre parking PL",
# MAGIC     "Nbre parking VL",
# MAGIC     "Nbre parking PMR",
# MAGIC     "Nbre de baies avec activit� commerciale",
# MAGIC     "Alcool au frais (2 portes)",
# MAGIC     "Proximit� (ambiant)",
# MAGIC     "Design boutique",
# MAGIC     "Corner La Poste",
# MAGIC     "Type de distribution",
# MAGIC     "AD Blue vrac",
# MAGIC     "Carrefour Express",
# MAGIC     "Shop by Casino",
# MAGIC     "Bonjour Market",
# MAGIC     "Autre Proximit�",
# MAGIC     "m2 boutique",
# MAGIC     "Cuit sur place",
# MAGIC     "Caf� Bonjour (sal� + sucr�)",
# MAGIC     "Caf� Bonjour (100%  sucr�)",
# MAGIC     "La Croissanterie (sal� + sucr�)",
# MAGIC     "LC\nLunch Grill (sal� + sucr� + viande)",
# MAGIC     "LC Au pain chaud (sucr�)",
# MAGIC     "Nespresso",
# MAGIC     "Stratto",
# MAGIC     "My Pie",
# MAGIC     "D�liceCook",
# MAGIC     "Autre Resto",
# MAGIC     "Slim",
# MAGIC     "Tombeau",
# MAGIC     "Visimax",
# MAGIC     "Vente gla�ons",
# MAGIC     "Carglass",
# MAGIC     "Speedy",
# MAGIC     "Speedy Compact",
# MAGIC     "BAIE blanche",
# MAGIC     "Doc Biker",
# MAGIC     "FDJ",
# MAGIC     "PMU",
# MAGIC     "Ventes de cigarettes",
# MAGIC     "Caves � vin",
# MAGIC     "Caves � bi�re",
# MAGIC     "Location voiture",
# MAGIC     "Kit V�lo",
# MAGIC     "Carte grise",
# MAGIC     "Vignette suisse",
# MAGIC     "Code'N Go",
# MAGIC     "TGTG",
# MAGIC     "UberEat",
# MAGIC     "DA Laverie",
# MAGIC     "DA alimentaire",
# MAGIC     "Autres DA",
# MAGIC     "Amazon Lockers",
# MAGIC     "Lockers Vinted",
# MAGIC     "Autre (futur locker)",
# MAGIC     "Autre (futur locker) 2",
# MAGIC     "Pick Up",
# MAGIC     "Mondial Relay",
# MAGIC     "Relais Colis",
# MAGIC     "Autre Activit� Colis",
# MAGIC     "Petite machine",
# MAGIC     "Grande machine",
# MAGIC     "Nbre racks Butagaz",
# MAGIC     "Nbre racks Antargaz",
# MAGIC     "Nbre racks Primagaz",
# MAGIC     "m2 concept",
# MAGIC     "Lot 1",
# MAGIC     "Lot 4",
# MAGIC     "Lot 5 Talia",
# MAGIC     "Lot 5 Lavazza Blue"
# MAGIC ]

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_cododata_v2;

# COMMAND ----------


def normalize_col(col_name):
    return re.sub(r'[éèêë]', 'e', col_name.lower())

def clean_column(col_name):
    # remove accents
    col_name = unicodedata.normalize("NFKD", col_name).encode("ascii", "ignore").decode()
    col_name = normalize_col(col_name)
    # replace invalid characters with underscore
    col_name = re.sub(r"[ ,;{}()\n\t=]+", "_", col_name)
    # remove any remaining non-alphanumeric/underscore
    col_name = re.sub(r"[^\w]", "", col_name)
    # remove leading/trailing underscores
    return col_name.strip("_")

for file in codo_data:
    df = spark.read \
        .option("header", "true") \
        .option("skipRows", 11) \
        .option("inferSchema", "true") \
        .option("multiLine", "true") \
        .option("sheetName", sheet_name) \
        .csv(file_path)  \
    #    .select(*required_columns)
    
    # Clean column names using backtick escaping to handle dots/newlines in names
    df = df.select([col(f"`{c}`").alias(clean_column(c)) for c in df.columns])

    # Remove rows where all columns are null
    df = df.dropna(how="all")
    
    display(df)

    print("\nIncoming File Schema:")
    df.printSchema()

    #display(proper_data_df)
    df.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable(f"new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_cododata_v2")

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_cododata_v2

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_cododata_v2

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT g.code_implant
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_cododata_v2 g where code_implant is null

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     Code_Implant as sapcode,
# MAGIC     Archstation as StationLocationType,
# MAGIC     (CAST(Nbre_parking_PL AS INT) + CAST(Nbre_parking_VL AS INT) + CAST(Nbre_parking_PMR AS INT)) AS ParkingPlaces,
# MAGIC     Nbre_parking_VL as ParkingVL,
# MAGIC     Nbre_parking_PL as ParkingPL,
# MAGIC     Nbre_parking_PMR as ParkingPMR,
# MAGIC     Nbre_de_baies_avec_activit_commerciale as BayPlaces,
# MAGIC     Alcool_au_frais_2_portes as DoubleEntrance,
# MAGIC     Proximit_ambiant as PricingModelSFS,
# MAGIC     Design_boutique as StoreType,
# MAGIC     Corner_La_Poste as Corner,
# MAGIC     Type_de_distribution as MultiEnergies,
# MAGIC     CASE
# MAGIC         WHEN Carrefour_Express IS NOT NULL THEN Carrefour_Express
# MAGIC         WHEN Shop_by_Casino IS NOT NULL THEN Shop_by_Casino
# MAGIC         WHEN Bonjour_Market IS NOT NULL THEN Bonjour_Market
# MAGIC         WHEN Autre_Proximit IS NOT NULL THEN Autre_Proximit
# MAGIC         ELSE NULL
# MAGIC     END AS ConceptsShopName,
# MAGIC     CASE
# MAGIC       WHEN Bonjour_Market IS NOT NULL THEN 'OWNED'
# MAGIC     ELSE 'PARTNER'
# MAGIC     END AS ConceptsShopType,
# MAGIC     m2_boutique as ShopSize,
# MAGIC     COALESCE(
# MAGIC         Cuit_sur_place,
# MAGIC         Caf_Bonjour_sal__sucr,
# MAGIC         Caf_Bonjour_100_sucr,
# MAGIC         La_Croissanterie_sal__sucr,
# MAGIC         LC_Lunch_Grill_sal__sucr__viande,
# MAGIC         LC_Au_pain_chaud_sucr,
# MAGIC         Nespresso,
# MAGIC         Stratto,
# MAGIC         My_Pie,
# MAGIC         DliceCook,
# MAGIC         Autre_Resto,
# MAGIC         Slim,
# MAGIC         Tombeau,
# MAGIC         Visimax,
# MAGIC         Vente_glaons
# MAGIC       ) AS ConceptsFoodName,
# MAGIC
# MAGIC     CASE
# MAGIC       WHEN Caf_Bonjour_sal__sucr IS NOT NULL
# MAGIC         OR Caf_Bonjour_100_sucr IS NOT NULL
# MAGIC       THEN 'OWNED'
# MAGIC       ELSE 'PARTNER'
# MAGIC     END AS ConceptsFoodType,
# MAGIC     COALESCE(
# MAGIC         Carglass,
# MAGIC         Speedy,
# MAGIC         Speedy_Compact,
# MAGIC         BAIE_blanche,
# MAGIC         Doc_Biker
# MAGIC       ) AS ConceptsBayServices,
# MAGIC     COALESCE(
# MAGIC         FDJ,
# MAGIC         PMU,
# MAGIC         Ventes_de_cigarettes,
# MAGIC         Caves_vin,
# MAGIC         Caves_bire,
# MAGIC         Alcool_au_frais_2_portes,
# MAGIC         Location_voiture,
# MAGIC         Kit_Vlo,
# MAGIC         Carte_grise,
# MAGIC         Vignette_suisse,
# MAGIC         CodeN_Go,
# MAGIC         TGTG,
# MAGIC         UberEat,
# MAGIC         DA_Laverie,
# MAGIC         DA_alimentaire,
# MAGIC         Autres_DA,
# MAGIC         Amazon_Lockers,
# MAGIC         Lockers_Vinted,
# MAGIC         Autre_futur_locker,
# MAGIC         Autre_futur_locker_2,
# MAGIC         Pick_Up,
# MAGIC         Mondial_Relay,
# MAGIC         Relais_Colis,
# MAGIC         Autre_Activit_Colis,
# MAGIC         Petite_machine,
# MAGIC         Grande_machine,
# MAGIC         Nbre_racks_Butagaz,
# MAGIC         Nbre_racks_Antargaz,
# MAGIC         Nbre_racks_Primagaz
# MAGIC       ) AS ConceptsOtherServices,
# MAGIC       m2_concept as SurfaceConceptsFood,
# MAGIC       COALESCE(
# MAGIC         Lot_1,
# MAGIC         Lot_4,
# MAGIC         Lot_5_Talia,
# MAGIC         Lot_5_Lavazza_Blue
# MAGIC       ) AS ConceptsHotBeverages,
# MAGIC       CASE
# MAGIC         WHEN (Caf_Bonjour_sal__sucr IS NOT NULL
# MAGIC               AND Caf_Bonjour_sal__sucr <> '')
# MAGIC           OR (Caf_Bonjour_100_sucr IS NOT NULL
# MAGIC               AND Caf_Bonjour_sal__sucr <> '')
# MAGIC         THEN 'OWNED'
# MAGIC         ELSE 'PARTNER'
# MAGIC       END AS ConceptsHotBeveragesType
# MAGIC FROM
# MAGIC     new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_cododata

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS new_mobilities_and_marketing.ba_retaildatahub__a__bronze.GLOBAL_DIM_STATION_ATTRIBUTE_CODO
# MAGIC AS
# MAGIC
# MAGIC SELECT
# MAGIC     Code_Implant as sapcode,
# MAGIC     Archstation as StationLocationType,
# MAGIC     (CAST(Nbre_parking_PL AS INT) + CAST(Nbre_parking_VL AS INT) + CAST(Nbre_parking_PMR AS INT)) AS ParkingPlaces,
# MAGIC     Nbre_parking_VL as ParkingVL,
# MAGIC     Nbre_parking_PL as ParkingPL,
# MAGIC     Nbre_parking_PMR as ParkingPMR,
# MAGIC     Nbre_de_baies_avec_activit_commerciale as BayPlaces,
# MAGIC     Alcool_au_frais_2_portes as DoubleEntrance,
# MAGIC     Proximit_ambiant as PricingModelSFS,
# MAGIC     Design_boutique as StoreType,
# MAGIC     Corner_La_Poste as Corner,
# MAGIC     Type_de_distribution as MultiEnergies,
# MAGIC     COALESCE( 
# MAGIC       Carrefour_Express, 
# MAGIC       Shop_by_Casino, 
# MAGIC       Autre_Proximit 
# MAGIC       ) AS ConceptsShopName,
# MAGIC     CASE
# MAGIC       WHEN Bonjour_Market IS NOT NULL THEN 'OWNED'
# MAGIC     ELSE 'PARTNER'
# MAGIC     END AS ConceptsShopType,
# MAGIC     m2_boutique as ShopSize,
# MAGIC     COALESCE(
# MAGIC         Cuit_sur_place,
# MAGIC         Caf_Bonjour_sal__sucr,
# MAGIC         Caf_Bonjour_100_sucr,
# MAGIC         La_Croissanterie_sal__sucr,
# MAGIC         LC_Lunch_Grill_sal__sucr__viande,
# MAGIC         LC_Au_pain_chaud_sucr,
# MAGIC         Nespresso,
# MAGIC         Stratto,
# MAGIC         My_Pie,
# MAGIC         DliceCook,
# MAGIC         Autre_Resto,
# MAGIC         Slim,
# MAGIC         Tombeau,
# MAGIC         Visimax,
# MAGIC         Vente_glaons
# MAGIC       ) AS ConceptsFoodName,
# MAGIC
# MAGIC     CASE
# MAGIC       WHEN Caf_Bonjour_sal__sucr IS NOT NULL
# MAGIC         OR Caf_Bonjour_100_sucr IS NOT NULL
# MAGIC       THEN 'OWNED'
# MAGIC       ELSE 'PARTNER'
# MAGIC     END AS ConceptsFoodType,
# MAGIC     COALESCE(
# MAGIC         Carglass,
# MAGIC         Speedy,
# MAGIC         Speedy_Compact,
# MAGIC         BAIE_blanche,
# MAGIC         Doc_Biker
# MAGIC       ) AS ConceptsBayServices,
# MAGIC     COALESCE(
# MAGIC         FDJ,
# MAGIC         PMU,
# MAGIC         Ventes_de_cigarettes,
# MAGIC         Caves_vin,
# MAGIC         Caves_bire,
# MAGIC         Alcool_au_frais_2_portes,
# MAGIC         Location_voiture,
# MAGIC         Kit_Vlo,
# MAGIC         Carte_grise,
# MAGIC         Vignette_suisse,
# MAGIC         CodeN_Go,
# MAGIC         TGTG,
# MAGIC         UberEat,
# MAGIC         DA_Laverie,
# MAGIC         DA_alimentaire,
# MAGIC         Autres_DA,
# MAGIC         Amazon_Lockers,
# MAGIC         Lockers_Vinted,
# MAGIC         Autre_futur_locker,
# MAGIC         Autre_futur_locker_2,
# MAGIC         Pick_Up,
# MAGIC         Mondial_Relay,
# MAGIC         Relais_Colis,
# MAGIC         Autre_Activit_Colis,
# MAGIC         Petite_machine,
# MAGIC         Grande_machine,
# MAGIC         Nbre_racks_Butagaz,
# MAGIC         Nbre_racks_Antargaz,
# MAGIC         Nbre_racks_Primagaz
# MAGIC       ) AS ConceptsOtherServices,
# MAGIC       m2_concept as SurfaceConceptsFood,
# MAGIC       COALESCE(
# MAGIC         Lot_1,
# MAGIC         Lot_4,
# MAGIC         Lot_5_Talia,
# MAGIC         Lot_5_Lavazza_Blue
# MAGIC       ) AS ConceptsHotBeverages,
# MAGIC       CASE
# MAGIC         WHEN (Caf_Bonjour_sal__sucr IS NOT NULL
# MAGIC               AND Caf_Bonjour_sal__sucr <> '')
# MAGIC           OR (Caf_Bonjour_100_sucr IS NOT NULL
# MAGIC               AND Caf_Bonjour_sal__sucr <> '')
# MAGIC         THEN 'OWNED'
# MAGIC         ELSE 'PARTNER'
# MAGIC       END AS ConceptsHotBeveragesType,
# MAGIC     current_timestamp() AS created_at,
# MAGIC     current_timestamp() AS modified_at
# MAGIC FROM
# MAGIC     new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_cododata;