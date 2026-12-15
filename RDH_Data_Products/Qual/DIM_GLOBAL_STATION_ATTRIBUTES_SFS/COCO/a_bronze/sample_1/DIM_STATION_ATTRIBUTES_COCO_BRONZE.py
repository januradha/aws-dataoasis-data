# Databricks notebook source
import os
from pyspark.sql.functions import col, lit, length, ltrim, rtrim, trim, regexp_replace,lower
import re
import unicodedata

# COMMAND ----------

file_path = "s3://awss-dataoasis-data-bucket/global_dim_dataproduct/COCO/sample_1/"

files = dbutils.fs.ls(file_path)

print("All file list : ", files)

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

table_list = []
file_list = []

for file in files:
    if file.path.endswith(".csv"):
        file_list.append(file.name)
        try:
            table_name = f"new_mobilities_and_marketing.ba_retaildatahub__a__bronze.{file.name.replace('.csv','')}"
            print(table_name)
            
            df = spark.read \
                .option("header", "true") \
                .option("delimiter", ";") \
                .option("multiLine", "true") \
                .option("inferSchema", "true") \
                .csv(file.path)
            
            display(df)

            print("\nIncoming File Schema:")
            df.printSchema()
            
            df = df.toDF(*[clean_column(c) for c in df.columns])

            table_list.append(table_name)
            df.write.format("delta").mode("overwrite").option("mergeSchema", "true").saveAsTable(table_name)
            
            print(f"SUCCESS: {file.name}")
        
        except Exception as e:
            print(f"FAILED: {file.name} -> {str(e)}")

print(table_list)
print(file_list)


# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_coco;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_coco
# MAGIC USING DELTA
# MAGIC AS
# MAGIC
# MAGIC SELECT 
# MAGIC     ars.StationCode,
# MAGIC     ars.StationLocationType,
# MAGIC     CAST(NULL AS STRING) AS ShopDevelopmentManager,
# MAGIC     (try_cast(ars.ParkingVL AS INT) + try_cast(ars.ParkingPL AS INT) + try_cast(ars.ParkingPMR AS INT)) AS ParkingArea,
# MAGIC     CAST(NULL AS STRING) AS ParkingPlaces,
# MAGIC     ars.ParkingVL,
# MAGIC     ars.ParkingPL,
# MAGIC     ars.ParkingPMR,
# MAGIC     CAST(NULL AS STRING) AS BayPlaces,
# MAGIC     ars.DoubleEntrance,
# MAGIC     ars.PricingModelSFS,
# MAGIC     ars.StoreType,
# MAGIC     collect_set(c.Libelle) AS Corner,
# MAGIC     ars.MultiEnergies,
# MAGIC     cs.Libelle AS ConceptsShopName,
# MAGIC     "OWNED" AS ConceptsShopType,
# MAGIC     CAST(NULL AS STRING) AS ConceptsShopContract,
# MAGIC     ars.ShopSize,
# MAGIC     collect_set(cf.Libelle) AS ConceptsFoodName,
# MAGIC     "OWNED" AS ConceptsFoodType,
# MAGIC     CAST(NULL AS STRING) AS ConceptsFoodContract,
# MAGIC     "TotalEnergies Wash" AS CarWashBrand,
# MAGIC     CAST(NULL AS STRING) AS ConceptsBayServices,
# MAGIC     ars.Services AS ConceptsOtherServices,
# MAGIC     ars.SurfaceConceptsFood,
# MAGIC     ars.ConceptsHotBeverages,
# MAGIC     "OWNED" AS ConceptsHotBeveragesType
# MAGIC
# MAGIC FROM new_mobilities_and_marketing.ba_retaildatahub__a__bronze.arianeSample ars
# MAGIC
# MAGIC -- Food
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__bronze.etablissement_conceptFood ecf 
# MAGIC     ON ecf.Implant = ars.StationCode
# MAGIC
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__bronze.conceptFood cf 
# MAGIC     ON cf.EnseigneRestaurationId = ecf.EnseigneRestaurationId
# MAGIC
# MAGIC -- Shop
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__bronze.etablissement_conceptShop ecs 
# MAGIC     ON ecs.Implant = ars.StationCode
# MAGIC
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__bronze.conceptShop cs 
# MAGIC     ON cs.ConceptShopId = ecs.ConceptShopId
# MAGIC
# MAGIC -- Corner
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__bronze.etablissement_corner ec 
# MAGIC     ON ec.Implant = ars.StationCode
# MAGIC
# MAGIC LEFT JOIN new_mobilities_and_marketing.ba_retaildatahub__a__bronze.corner c 
# MAGIC     ON c.CornerId = ec.CornerId
# MAGIC     
# MAGIC GROUP BY 1,2,3,4,5,6,7,8,9,10,11,12,14,15,16,17,18,20,21,22,24,25,26

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from new_mobilities_and_marketing.ba_retaildatahub__a__bronze.global_dim_station_attribute_coco;