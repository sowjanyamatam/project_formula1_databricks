# Databricks notebook source
# MAGIC %md
# MAGIC Send batch_id as an input parameter to notebooks using widgets - dbutils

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

source_file = f"{landing_folder_path}/{variable_batch_id}/circuits.csv"
source_file

# COMMAND ----------

table_name = f"{catalog_name}.{bronze_schema}.circuits"
table_name

# COMMAND ----------

# MAGIC %md
# MAGIC # Reading the csv file

# COMMAND ----------

# MAGIC %md
# MAGIC # Define Schema

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, DoubleType

circuits_schema = StructType([
    StructField('circuitId', StringType()),
    StructField('url', StringType()),
    StructField('circuitName', StringType()),
    StructField('lat', DoubleType()),
    StructField('long', DoubleType()),
    StructField('locality', StringType()),
    StructField('country', StringType())
])

# COMMAND ----------

circuits_df = (
    spark.read
    .format('csv')
    .option('header','true')
    .option('mode','FAILFAST')
    #.option('inferSchema','true')
    .schema(circuits_schema)
    .load(source_file)
)

# COMMAND ----------

display(circuits_df)

# COMMAND ----------

# MAGIC %md
# MAGIC # Add metadata columns

# COMMAND ----------


circuits_final_df = add_ingestion_metadata(circuits_df)

# COMMAND ----------

display(circuits_final_df)

# COMMAND ----------

display(circuits_df.select('_metadata.*'))

# COMMAND ----------

# MAGIC %md
# MAGIC # Write to bronze layer

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {table_name}")

# COMMAND ----------

# circuits_final_df = circuits_final_df.withColumn("batch_id", functions.lit(variable_batch_id))

# COMMAND ----------


# (
#     circuits_final_df
#     .write
#     .format('delta')
#     .mode('overwrite') # append or overwrite the data
#     .partitionBy('batch_id')
#     # .option('replaceWhere', f"batch_id = '{variable_batch_id}'")
#     # if table column batch_id is same as varibale batch id
#     .saveAsTable(table_name)
# )

# COMMAND ----------

write_to_bronze(
    circuits_final_df,
    table_name,
    variable_batch_id
)

# COMMAND ----------

display(spark.table(table_name))
#pyspark sprak.tbale reads the table data and returns the data as a dataframe

# COMMAND ----------

