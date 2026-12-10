# Databricks notebook source
# MAGIC %md
# MAGIC # Read multiple files from a directory  --- Results

# COMMAND ----------

dbutils.widgets.text('parameter_batch_id',"")

# COMMAND ----------

variable_batch_id = dbutils.widgets.get('parameter_batch_id')
variable_batch_id

# COMMAND ----------

# MAGIC %run ../00_common_config/1_env_config

# COMMAND ----------

# MAGIC %run ../00_common_config/2_helper_code

# COMMAND ----------

source_file = f"{landing_folder_path}/{variable_batch_id}/results"
source_file

# COMMAND ----------

table_name = f"{catalog_name}.{bronze_schema}.results"
table_name

# COMMAND ----------

# MAGIC %md
# MAGIC # Read json data and add schema

# COMMAND ----------

# Nested schema - name object
from pyspark.sql.types import *

results_schema = StructType([
    StructField('date', DateType()),
    StructField('raceName', StringType()),
    StructField('round', IntegerType()),
    StructField('season', IntegerType()),
    StructField('url', StringType()),
    StructField('constructorId', StringType()),
    StructField('driverId', StringType()),
    StructField('grid', IntegerType()),
    StructField('laps', IntegerType()),
    StructField('number', IntegerType()),
    StructField('points', FloatType()),
    StructField('position', IntegerType()),
    StructField('positionText', StringType()),
    StructField('status', StringType())                           
])


# COMMAND ----------

results_df = (
    spark.read
    .format('json')
    .option('mode','FAILFAST')
    .schema(results_schema)
    .load(source_file)
)

# COMMAND ----------

display(results_df)

# COMMAND ----------

# MAGIC %md
# MAGIC # Add metadata columns - timestamp and source file

# COMMAND ----------

results_final_df = add_ingestion_metadata(results_df)

# COMMAND ----------

display(results_final_df)

# COMMAND ----------

# MAGIC %md
# MAGIC # Save to bronze layer - as races table

# COMMAND ----------

# MAGIC %md
# MAGIC ### There was schema enforcement issue - for constructorID, so need to drop the table and reload it again

# COMMAND ----------

table_name

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {table_name}")

# COMMAND ----------

# (
#     results_final_df
#     .write
#     .format('delta')
#     .mode('overwrite')
#     .saveAsTable(table_name)
# )

# COMMAND ----------

# %sql
# SELECT * from formula1_main_catalog.bronze.results

# COMMAND ----------

write_to_bronze(
    results_final_df,
    table_name,
    variable_batch_id
)

# COMMAND ----------

display(spark.table(table_name))
#pyspark sprak.tbale reads the table data and returns the data as a dataframe

# COMMAND ----------

# MAGIC %sql
# MAGIC select 
# MAGIC     season,
# MAGIC     count(*) as number_of_records_per_season
# MAGIC from 
# MAGIC     formula1_main_catalog.bronze.results
# MAGIC group by
# MAGIC     season 
# MAGIC order by
# MAGIC     season

# COMMAND ----------

