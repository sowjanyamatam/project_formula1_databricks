# Databricks notebook source
dbutils.widgets.text('parameter_batch_id',"")

# COMMAND ----------

variable_batch_id = dbutils.widgets.get('parameter_batch_id')
variable_batch_id

# COMMAND ----------

# MAGIC %run ../00_common_config/1_env_config

# COMMAND ----------

# MAGIC %run ../00_common_config/2_helper_code

# COMMAND ----------

source_file = f"{landing_folder_path}/{variable_batch_id}/drivers.json"
source_file

# COMMAND ----------

table_name = f"{catalog_name}.{bronze_schema}.drivers"
table_name

# COMMAND ----------

# MAGIC %md
# MAGIC # Read json data and add schema

# COMMAND ----------

# Nested schema - name object
from pyspark.sql.types import *

name_schema = StructType([
    StructField('givenName', StringType()),
    StructField('familyName', StringType())
])
# Inner schema

drivers_schema = StructType([
    StructField('driverId', StringType()),
    StructField('name', name_schema),
    StructField('dateOfBirth', DateType()),
    StructField('nationality', StringType()),
    StructField('url', StringType())
])
# Outer schema


# COMMAND ----------

drivers_df = (
    spark.read
    .format('json')
    .option('mode','FAILFAST')
    .schema(drivers_schema)
    .load(source_file)
)

# COMMAND ----------

display(drivers_df)

# COMMAND ----------

# MAGIC %md
# MAGIC # Add metadata columns - timestamp and source file

# COMMAND ----------

drivers_final_df = add_ingestion_metadata(drivers_df)

# COMMAND ----------

display(drivers_final_df)

# COMMAND ----------

# MAGIC %md
# MAGIC # Save to bronze layer - as races table

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {table_name}")

# COMMAND ----------

# (
#     drivers_final_df
#     .write
#     .format('delta')
#     .mode('overwrite')
#     .saveAsTable(table_name)
# )

# COMMAND ----------

# %sql
# SELECT * from formula1_main_catalog.bronze.drivers

# COMMAND ----------

write_to_bronze(
    drivers_final_df,
    table_name,
    variable_batch_id
)

# COMMAND ----------

display(spark.table(table_name))
#pyspark sprak.tbale reads the table data and returns the data as a dataframe

# COMMAND ----------

