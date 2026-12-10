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

source_file = f"{landing_folder_path}/{variable_batch_id}/constructors.json"
source_file

# COMMAND ----------

table_name = f"{catalog_name}.{bronze_schema}.constructors"
table_name

# COMMAND ----------

# MAGIC %md
# MAGIC # Read json data and add schema

# COMMAND ----------

# Another method to define schema (DDL Format)
constructors_schema = """constructorId STRING,
                        name STRING,
                        nationality STRING,
                        url STRING
                    """


# COMMAND ----------

constructors_df = (
    spark.read
    .format('json')
    .option('mode','FAILFAST')
    .schema(constructors_schema)
    .load(source_file)
)

# COMMAND ----------

display(constructors_df)

# COMMAND ----------

# MAGIC %md
# MAGIC # Add metadata columns - timestamp and source file

# COMMAND ----------

constructors_final_df = add_ingestion_metadata(constructors_df)

# COMMAND ----------

display(constructors_final_df)

# COMMAND ----------

# MAGIC %md
# MAGIC # Save to bronze layer - as races table

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {table_name}")

# COMMAND ----------

# (
#     constructors_final_df
#     .write
#     .format('delta')
#     .mode('overwrite')
#     .saveAsTable(table_name)
# )

# COMMAND ----------

write_to_bronze(
    constructors_final_df,
    table_name,
    variable_batch_id
)

# COMMAND ----------

display(spark.table(table_name))
#pyspark sprak.tbale reads the table data and returns the data as a dataframe

# COMMAND ----------

