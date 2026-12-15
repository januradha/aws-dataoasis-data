# Databricks notebook source
# DBTITLE 1,Use catalog
# MAGIC %sql
# MAGIC use new_mobilities_and_marketing.ba_retaildatahub__a__silver;

# COMMAND ----------

# DBTITLE 1,Load into segmentation silver
# MAGIC %sql
# MAGIC MERGE INTO new_mobilities_and_marketing.ba_retaildatahub__a__silver.segmentation as trg
# MAGIC USING new_mobilities_and_marketing.ba_retaildatahub__a__bronze.segmentation as src 
# MAGIC ON 
# MAGIC   trg.subfamilycode = src.subfamilycode
# MAGIC WHEN MATCHED THEN
# MAGIC   UPDATE SET
# MAGIC     trg.categorycode = src.categorycode,
# MAGIC     trg.categoryenglishlabel = src.categoryenglishlabel,
# MAGIC     trg.categoryfrenchlabel = src.categoryfrenchlabel,
# MAGIC     trg.familycode = src.familycode,
# MAGIC     trg.familyenglishlabel = src.familyenglishlabel,
# MAGIC     trg.familyfrenchlabel = src.familyfrenchlabel,
# MAGIC     trg.subfamilyenglishlabel = src.subfamilyenglishlabel,
# MAGIC     trg.subfamilyfrenchlabel = src.subfamilyfrenchlabel,
# MAGIC     trg.date_modification = now()
# MAGIC WHEN NOT MATCHED
# MAGIC   THEN INSERT
# MAGIC     (
# MAGIC       categorycode, 
# MAGIC       categoryenglishlabel,
# MAGIC       categoryfrenchlabel,
# MAGIC       familycode,
# MAGIC       familyenglishlabel,
# MAGIC       familyfrenchlabel,
# MAGIC       subfamilycode, 
# MAGIC       subfamilyenglishlabel,
# MAGIC       subfamilyfrenchlabel, 
# MAGIC       date_creation,
# MAGIC       date_modification
# MAGIC     )
# MAGIC   VALUES
# MAGIC     (
# MAGIC       src.categorycode, 
# MAGIC       src.categoryenglishlabel,
# MAGIC       src.categoryfrenchlabel,
# MAGIC       src.familycode,
# MAGIC       src.familyenglishlabel,
# MAGIC       src.familyfrenchlabel,
# MAGIC       src.subfamilycode, 
# MAGIC       src.subfamilyenglishlabel,
# MAGIC       src.subfamilyfrenchlabel, 
# MAGIC       now(),
# MAGIC       now()    
# MAGIC     )
# MAGIC ;

