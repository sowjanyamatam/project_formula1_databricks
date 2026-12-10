# Databricks notebook source
# MAGIC %md
# MAGIC # Read multiple files from a directory  --- Sprints

# COMMAND ----------

# MAGIC %run ../00_common_config/1_env_config

# COMMAND ----------

# MAGIC %run ../00_common_config/2_helper_code

# COMMAND ----------

source_file = f"{landing_folder_path}/sprints"
source_file

# COMMAND ----------

table_name = f"{catalog_name}.{bronze_schema}.sprints"
table_name

# COMMAND ----------

# MAGIC %md
# MAGIC # Read json data and add schema

# COMMAND ----------

# Nested schema - name object
from pyspark.sql.types import *

sprints_schema = StructType([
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

sprints_df = (
    spark.read
    .format('json')
    .option('mode','FAILFAST')
    .option('multiLine', True)
    .schema(sprints_schema)
    .load(source_file)
)

# COMMAND ----------

display(sprints_df)

# COMMAND ----------

# MAGIC %md
# MAGIC # Add metadata columns - timestamp and source file

# COMMAND ----------

sprints_final_df = add_ingestion_metadata(sprints_df)

# COMMAND ----------

display(sprints_final_df)

# COMMAND ----------

# MAGIC %md
# MAGIC # Save to bronze layer - as races table

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {table_name}")

# COMMAND ----------

(
    sprints_final_df
    .write
    .format('delta')
    .mode('overwrite')
    .saveAsTable(table_name)
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * from formula1_main_catalog.bronze.sprints

# COMMAND ----------

display(spark.table(table_name))
#pyspark sprak.tbale reads the table data and returns the data as a dataframe

# COMMAND ----------

# MAGIC %sql
# MAGIC select 
# MAGIC     season,
# MAGIC     count(*) as number_of_records_per_season
# MAGIC from 
# MAGIC     formula1_main_catalog.bronze.sprints
# MAGIC group by
# MAGIC     season 
# MAGIC order by
# MAGIC     season

# COMMAND ----------

