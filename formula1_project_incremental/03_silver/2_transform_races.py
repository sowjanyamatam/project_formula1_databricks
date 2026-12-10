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

bronze_table = f"{catalog_name}.{bronze_schema}.races"
bronze_table

# COMMAND ----------

silver_table = f"{catalog_name}.{silver_schema}.races"
silver_table

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Bronze table - races

# COMMAND ----------

races_df = spark.table(bronze_table).filter(functions.col("batch_id") == variable_batch_id)

# COMMAND ----------

# MAGIC %md
# MAGIC ## remove unnncessary columns

# COMMAND ----------

from pyspark.sql import functions
races_select_df = races_df.select(
    functions.col("season"),
    functions.col("round"),
    functions.col("raceName"),
    functions.col("date"),
    functions.col("circuitId"),
    functions.col("ingestion_timestamp"),
    functions.col("source_file"),
    functions.col("batch_id")
)

# COMMAND ----------

display(races_select_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Standardise

# COMMAND ----------

races_naming_df = (
    races_select_df
    .withColumnsRenamed({
        "raceName": "race_name",
        "circuitId": "circuit_id",
        "date": "race_date"
    })
)

# COMMAND ----------

display(races_naming_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Quality checks - removing duplicate records based on primary key/composite key

# COMMAND ----------

races_valid_df = races_naming_df.dropDuplicates(["season","round"])

# COMMAND ----------

display(races_valid_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Title case conversion

# COMMAND ----------

races_value_check_df = (
    races_valid_df
    .withColumn("race_name", functions.initcap(functions.col("race_name")))
)

# COMMAND ----------

display(races_value_check_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write data to silver layer table

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {silver_table}")

# COMMAND ----------

# (
#     races_value_check_df
#     .write
#     .mode("overwrite")
#     .format("delta")
#     .saveAsTable(silver_table)
# )

# COMMAND ----------

write_to_silver(
    races_value_check_df,
    silver_table,
    "t.season = s.season AND t.round = s.round",
    [
        "race_name",
        "race_date",
        "circuit_id",
        "ingestion_timestamp",
        "source_file",
        "batch_id"
    ]
)

# COMMAND ----------

display(spark.table(silver_table))

# COMMAND ----------

