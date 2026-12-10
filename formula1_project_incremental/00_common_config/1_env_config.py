# Databricks notebook source
# Unity Catalog Object names
catalog_name = 'formula1_incremental_catalog'
bronze_schema = 'bronze'
silver_schema = 'silver'
gold_schema = 'gold'
batch_control_schema = 'batch_control_schema'

# COMMAND ----------

landing_folder_path = '/Volumes/formula1_incremental_catalog/landing/files'

# COMMAND ----------

#  %sql
#  delete from formula1_incremental_catalog.batch_control_schema.batch_control_table

# COMMAND ----------

