# Databricks notebook source
import os
from pyspark.sql.functions import col, lit, length, ltrim, rtrim, trim, regexp_replace,lower
import re
import unicodedata

# COMMAND ----------

file_path = "s3://awss-dataoasis-data-bucket/global_dim_dataproduct/Base_commerce_Codo.csv"

target_table = "new_mobilities_and_marketing.ba_retaildatahub__a__bronze.GLOBAL_DIM_STATION_ATTRIBUTE_CODO"

sheet_name = "Base_commerce_Codo"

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
# MAGIC DROP TABLE new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_cododata;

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
        .option("inferSchema", "true") \
        .option("multiLine", "true") \
        .option("sheetName", sheet_name) \
        .csv(file_path)  \
    #    .select(*required_columns)
    
    display(df)

    print("\nIncoming File Schema:")
    df.printSchema()

    df = df.toDF(*[clean_column(c) for c in df.columns])

    #display(proper_data_df)
    df.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable(f"new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_cododata")

# COMMAND ----------

# MAGIC %sql
# MAGIC select count(*) from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_cododata

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_cododata