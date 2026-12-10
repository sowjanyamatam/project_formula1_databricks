# Databricks notebook source
dbutils.widgets.text("parameter_batch_id","")

# COMMAND ----------

variable_batch_id = dbutils.widgets.get("parameter_batch_id")
variable_batch_id

# COMMAND ----------

# MAGIC %run ../00_common_config/1_env_config

# COMMAND ----------

# MAGIC %run ../00_common_config/2_helper_code

# COMMAND ----------

bronze_table = f"{catalog_name}.{bronze_schema}.constructors"
bronze_table

# COMMAND ----------

silver_table = f"{catalog_name}.{silver_schema}.constructors"
silver_table

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Bronze table - constructors

# COMMAND ----------

constructors_df = spark.table(bronze_table).filter(functions.col("batch_id") == variable_batch_id)

# COMMAND ----------

# MAGIC %md
# MAGIC ## remove unnncessary columns

# COMMAND ----------

# from pyspark.sql import functions
# constructors_select_df = constructors_df.select(
#     functions.col("constructorId"),
#     functions.col("name"),
#     functions.col("nationality"),
#     functions.col("race_timestamp"),
#     functions.col("races_source_file")
# )

# COMMAND ----------

from pyspark.sql import functions
constructors_drop_df = constructors_df.drop(
    functions.col("url")
)

# COMMAND ----------

display(constructors_drop_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Standardise

# COMMAND ----------

constructors_naming_df = (
    constructors_drop_df
    .withColumnsRenamed({
        "constructorId": "constructor_id",
        "name": "constructor_name"
    })
)

# COMMAND ----------

display(constructors_naming_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Quality checks - removing duplicate records based on primary key/composite key

# COMMAND ----------

constructors_valid_df = constructors_naming_df.dropDuplicates(["constructor_id"])

# COMMAND ----------

display(constructors_valid_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Title case conversion

# COMMAND ----------

constructors_value_check_df = (
constructors_valid_df
    .withColumn("nationality", functions.initcap(functions.col("nationality")))
)

# COMMAND ----------

display(constructors_value_check_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write data to silver layer table

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {silver_table}")

# COMMAND ----------

# (
#     constructors_value_check_df
#     .write
#     .mode("overwrite")
#     .format("delta")
#     .saveAsTable(silver_table)
# )

# COMMAND ----------

write_to_silver(
    constructors_value_check_df,
    silver_table,
    "t.constructor_id = s.constructor_id",
    [
        "constructor_name",
        "nationality",
        "ingestion_timestamp",
        "source_file",
        "batch_id"
    ]
)

# COMMAND ----------

display(spark.table(silver_table))

# COMMAND ----------

