# Databricks notebook source
# DBTITLE 1,DDL
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product
# MAGIC (
# MAGIC     product_id                   VARCHAR(60),
# MAGIC     product_name                 VARCHAR(100),
# MAGIC     barcode                      VARCHAR(25),
# MAGIC     subfamilycode                VARCHAR(25),
# MAGIC     subfamily                    VARCHAR(150),
# MAGIC     consignment                  BOOLEAN,
# MAGIC     poicodesap                   STRING,
# MAGIC     islocal                      BOOLEAN,
# MAGIC
# MAGIC     CD_GENCODEPRD                VARCHAR(13),
# MAGIC     CD_FAMILLEELF                VARCHAR(3),
# MAGIC     CD_SEGMENTPRD                VARCHAR(10),
# MAGIC     IND_PREMPRIXPRD              VARCHAR(3),
# MAGIC     IND_MARQNATIOPRD             VARCHAR(3),
# MAGIC     IND_MARQDISTRPRD             VARCHAR(3),
# MAGIC     CD_TAUXTVA                   VARCHAR(2),
# MAGIC     DT_CREATION                  TIMESTAMP,
# MAGIC     CD_APPLICREAT                VARCHAR(10),
# MAGIC     IND_ARTGENERIQUE             VARCHAR(3),
# MAGIC     IND_TRANSFERTART             VARCHAR(3),
# MAGIC     CD_TYPEEURODATA              VARCHAR(2),
# MAGIC     LIB_MNEMONIQUE               VARCHAR(24),
# MAGIC     MT_FACTEURCONV               DOUBLE,
# MAGIC     IND_INDICEPRIX               VARCHAR(3),
# MAGIC     MT_DERNIERPU_TTC             DOUBLE,
# MAGIC     DT_DERNIERVENTE              TIMESTAMP,
# MAGIC     LIB_INDUSTRIEL               VARCHAR(20),
# MAGIC     LIB_CONTENANCE               VARCHAR(10),
# MAGIC     DT_MODIF                     TIMESTAMP,
# MAGIC     CD_ZONE1                     VARCHAR(10),
# MAGIC     CD_ZONE2                     VARCHAR(10),
# MAGIC     CD_ZONE3                     VARCHAR(10),
# MAGIC     CD_FAMILLEGR                 VARCHAR(4),
# MAGIC     CD_APPLIMODIF                VARCHAR(10),
# MAGIC     CD_ITEMIDESO                 VARCHAR(60),
# MAGIC     CD_ZONE4                     VARCHAR(10),
# MAGIC     CD_ZONE5                     VARCHAR(10),
# MAGIC     CD_STATUT                    VARCHAR(10),
# MAGIC     DT_STATUT                    TIMESTAMP,
# MAGIC     LIB_CONTENANCE_UNITE         VARCHAR(5),
# MAGIC     CD_SOCLE_MODULE              VARCHAR(10),
# MAGIC     IND_ESSENTIEL                VARCHAR(3),
# MAGIC     IND_INNOVATION               VARCHAR(3),
# MAGIC     IND_PLAN_COLLECTION          VARCHAR(3),
# MAGIC     MT_PVC_TTC                   DOUBLE,
# MAGIC     DT_AAAA_PLAN_COLLECTION      VARCHAR(4),
# MAGIC     IND_TECHNIQUE                VARCHAR(3),
# MAGIC     DT_EXPORT_FLUX_QUOTIDIEN     TIMESTAMP,
# MAGIC     DT_EXPORT_FLUX_FOCUS         TIMESTAMP,
# MAGIC     CD_ZONE6                     VARCHAR(10),
# MAGIC     CD_ZONE7                     VARCHAR(10),
# MAGIC     CD_ZONE8                     VARCHAR(10),
# MAGIC     DATE_COMPTABLE               INT,
# MAGIC     country_code                 VARCHAR(10),
# MAGIC     date_creation                TIMESTAMP,
# MAGIC     date_modification            TIMESTAMP
# MAGIC )
# MAGIC USING DELTA;

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product
# MAGIC SET TBLPROPERTIES (
# MAGIC   'delta.columnMapping.mode' = 'name'
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product
# MAGIC RENAME COLUMN poicodesap TO station_code;

# COMMAND ----------

# %sql
# INSERT OVERWRITE new_mobilities_and_marketing.ba_retaildatahub__d__gold.dim_product
# (
#     product_id,
#     product_name,
#     barcode,
#     subfamilycode,
#     subfamily,
#     consignment,
#     poicodesap,
#     islocal,
#     CD_GENCODEPRD,
#     CD_FAMILLEELF,
#     CD_SEGMENTPRD,
#     IND_PREMPRIXPRD,
#     IND_MARQNATIOPRD,
#     IND_MARQDISTRPRD,
#     CD_TAUXTVA,
#     DT_CREATION,
#     CD_APPLICREAT,
#     IND_ARTGENERIQUE,
#     IND_TRANSFERTART,
#     CD_TYPEEURODATA,
#     LIB_MNEMONIQUE,
#     MT_FACTEURCONV,
#     IND_INDICEPRIX,
#     MT_DERNIERPU_TTC,
#     DT_DERNIERVENTE,
#     LIB_INDUSTRIEL,
#     LIB_CONTENANCE,
#     DT_MODIF,
#     CD_ZONE1,
#     CD_ZONE2,
#     CD_ZONE3,
#     CD_FAMILLEGR,
#     CD_APPLIMODIF,
#     CD_ITEMIDESO,
#     CD_ZONE4,
#     CD_ZONE5,
#     CD_STATUT,
#     DT_STATUT,
#     LIB_CONTENANCE_UNITE,
#     CD_SOCLE_MODULE,
#     IND_ESSENTIEL,
#     IND_INNOVATION,
#     IND_PLAN_COLLECTION,
#     MT_PVC_TTC,
#     DT_AAAA_PLAN_COLLECTION,
#     IND_TECHNIQUE,
#     DT_EXPORT_FLUX_QUOTIDIEN,
#     DT_EXPORT_FLUX_FOCUS,
#     CD_ZONE6,
#     CD_ZONE7,
#     CD_ZONE8,
#     DATE_COMPTABLE,
#     country_code,
#     date_creation,
#     date_modification
# )

# SELECT
#     CAST(reference AS VARCHAR(60)) AS product_id,
#     CAST(articlelabel AS varchar(100)) AS product_name,
#     barcode,
#     subfamilycode,
#     subfamily,
#     consignment,
#     poicodesap,
#     islocal,

#     CAST(NULL AS VARCHAR(13)) AS CD_GENCODEPRD,
#     CAST(NULL AS VARCHAR(3)) AS CD_FAMILLEELF,
#     CAST(NULL AS VARCHAR(10)) AS CD_SEGMENTPRD,
#     CAST(NULL AS VARCHAR(3)) AS IND_PREMPRIXPRD,
#     CAST(NULL AS VARCHAR(3)) AS IND_MARQNATIOPRD,
#     CAST(NULL AS VARCHAR(3)) AS IND_MARQDISTRPRD,
#     CAST(NULL AS VARCHAR(2)) AS CD_TAUXTVA,
#     CAST(NULL AS TIMESTAMP) AS DT_CREATION,
#     CAST(NULL AS VARCHAR(10)) AS CD_APPLICREAT,
#     CAST(NULL AS VARCHAR(3)) AS IND_ARTGENERIQUE,
#     CAST(NULL AS VARCHAR(3)) AS IND_TRANSFERTART,
#     CAST(NULL AS VARCHAR(2)) AS CD_TYPEEURODATA,
#     CAST(NULL AS VARCHAR(24)) AS LIB_MNEMONIQUE,
#     CAST(NULL AS DOUBLE) AS MT_FACTEURCONV,
#     CAST(NULL AS VARCHAR(3)) AS IND_INDICEPRIX,
#     CAST(NULL AS DOUBLE) AS MT_DERNIERPU_TTC,
#     CAST(NULL AS TIMESTAMP) AS DT_DERNIERVENTE,
#     CAST(NULL AS VARCHAR(20)) AS LIB_INDUSTRIEL,
#     CAST(NULL AS VARCHAR(10)) AS LIB_CONTENANCE,
#     CAST(NULL AS TIMESTAMP) AS DT_MODIF,
#     CAST(NULL AS VARCHAR(10)) AS CD_ZONE1,
#     CAST(NULL AS VARCHAR(10)) AS CD_ZONE2,
#     CAST(NULL AS VARCHAR(10)) AS CD_ZONE3,
#     CAST(NULL AS VARCHAR(4)) AS CD_FAMILLEGR,
#     CAST(NULL AS VARCHAR(10)) AS CD_APPLIMODIF,
#     CAST(NULL AS VARCHAR(60)) AS CD_ITEMIDESO,
#     CAST(NULL AS VARCHAR(10)) AS CD_ZONE4,
#     CAST(NULL AS VARCHAR(10)) AS CD_ZONE5,
#     CAST(NULL AS VARCHAR(10)) AS CD_STATUT,
#     CAST(NULL AS TIMESTAMP) AS DT_STATUT,
#     CAST(NULL AS VARCHAR(5)) AS LIB_CONTENANCE_UNITE,
#     CAST(NULL AS VARCHAR(10)) AS CD_SOCLE_MODULE,
#     CAST(NULL AS VARCHAR(3)) AS IND_ESSENTIEL,
#     CAST(NULL AS VARCHAR(3)) AS IND_INNOVATION,
#     CAST(NULL AS VARCHAR(3)) AS IND_PLAN_COLLECTION,
#     CAST(NULL AS DOUBLE) AS MT_PVC_TTC,
#     CAST(NULL AS VARCHAR(4)) AS DT_AAAA_PLAN_COLLECTION,
#     CAST(NULL AS VARCHAR(3)) AS IND_TECHNIQUE,
#     CAST(NULL AS TIMESTAMP) AS DT_EXPORT_FLUX_QUOTIDIEN,
#     CAST(NULL AS TIMESTAMP) AS DT_EXPORT_FLUX_FOCUS,
#     CAST(NULL AS VARCHAR(10)) AS CD_ZONE6,
#     CAST(NULL AS VARCHAR(10)) AS CD_ZONE7,
#     CAST(NULL AS VARCHAR(10)) AS CD_ZONE8,
#     CAST(NULL AS INT) AS DATE_COMPTABLE,

#     CAST(SUBSTRING(poicodesap, 1, 2) AS VARCHAR(10)) AS country_code,

#     CAST(NULL AS TIMESTAMP) AS date_creation,
#     CAST(NULL AS TIMESTAMP) AS date_modification

# FROM new_mobilities_and_marketing.ba_retaildatahub__p__gold.article

# UNION ALL

# SELECT
#     CAST(CD_ARTICLEINT AS VARCHAR(60)) AS product_id,
#     CAST(LIB_ARTICLEPRD AS VARCHAR(100)) AS product_name,

#     CAST(NULL AS VARCHAR(25)) AS barcode,
#     CAST(NULL AS VARCHAR(25)) AS subfamilycode,
#     CAST(NULL AS VARCHAR(150)) AS subfamily,
#     CAST(NULL AS BOOLEAN) AS consignment,
#     CAST(NULL AS STRING) AS poicodesap,
#     CAST(NULL AS BOOLEAN) AS islocal,

#     CD_GENCODEPRD,
#     CD_FAMILLEELF,
#     CD_SEGMENTPRD,
#     IND_PREMPRIXPRD,
#     IND_MARQNATIOPRD,
#     IND_MARQDISTRPRD,
#     CD_TAUXTVA,
#     DT_CREATION,
#     CD_APPLICREAT,
#     IND_ARTGENERIQUE,
#     IND_TRANSFERTART,
#     CD_TYPEEURODATA,
#     LIB_MNEMONIQUE,
#     MT_FACTEURCONV,
#     IND_INDICEPRIX,
#     MT_DERNIERPU_TTC,
#     DT_DERNIERVENTE,
#     LIB_INDUSTRIEL,
#     LIB_CONTENANCE,
#     DT_MODIF,
#     CD_ZONE1,
#     CD_ZONE2,
#     CD_ZONE3,
#     CD_FAMILLEGR,
#     CD_APPLIMODIF,
#     CD_ITEMIDESO,
#     CD_ZONE4,
#     CD_ZONE5,
#     CD_STATUT,
#     DT_STATUT,
#     LIB_CONTENANCE_UNITE,
#     CD_SOCLE_MODULE,
#     IND_ESSENTIEL,
#     IND_INNOVATION,
#     IND_PLAN_COLLECTION,
#     MT_PVC_TTC,
#     DT_AAAA_PLAN_COLLECTION,
#     IND_TECHNIQUE,
#     DT_EXPORT_FLUX_QUOTIDIEN,
#     DT_EXPORT_FLUX_FOCUS,
#     CD_ZONE6,
#     CD_ZONE7,
#     CD_ZONE8,
#     DATE_COMPTABLE,
#     COUNTRY_CODE AS country_code,
#     date_creation,
#     date_modification

# FROM new_mobilities_and_marketing.ba_retaildatahub__p__silver.bbl_articles;

# COMMAND ----------

# %sql
# -- OASIS count
# SELECT COUNT(*) FROM new_mobilities_and_marketing.ba_retaildatahub__p__gold.article;

# -- BBL count
# SELECT COUNT(*) FROM new_mobilities_and_marketing.ba_retaildatahub__p__silver.bbl_articles;

# -- Expected Dim Product count
# SELECT
#     (SELECT COUNT(*) FROM new_mobilities_and_marketing.ba_retaildatahub__p__gold.article) +
#     (SELECT COUNT(*) FROM new_mobilities_and_marketing.ba_retaildatahub__p__silver.bbl_articles) AS expected_count;