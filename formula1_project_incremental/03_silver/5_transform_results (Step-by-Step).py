# Databricks notebook source
# MAGIC %run ../00_common_config/1_env_config

# COMMAND ----------

bronze_table = f"{catalog_name}.{bronze_schema}.results"
bronze_table

# COMMAND ----------

silver_table = f"{catalog_name}.{silver_schema}.results"
silver_table

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Bronze table - results

# COMMAND ----------

results_df = spark.table(bronze_table)

# COMMAND ----------

display(results_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## remove unnncessary columns

# COMMAND ----------

from pyspark.sql import functions
results_drop_df = results_df.drop(
    functions.col("url")
)

# COMMAND ----------

display(results_drop_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Standardise

# COMMAND ----------

results_naming_df = (
    results_drop_df
    .withColumnsRenamed({
        "constructorId": "constructor_id",
        "driverId": "driver_id",
        "raceName": "race_name",
        "positionText": "finish_position_text",
        "date": "race_date",
        "grid": "grid_position",
        "laps": "completed_laps",
        "number": "car_number",
        "position": "finish_position"
    })
)

# COMMAND ----------

display(results_naming_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Filter NULL values

# COMMAND ----------

results_filter_df = (
    results_naming_df
    .filter(
        functions.col("season").isNotNull() &
        functions.col("round").isNotNull() &
        functions.col("constructor_id").isNotNull() &
        functions.col("driver_id").isNotNull()
    )
)

# COMMAND ----------

display(results_naming_df.count() - results_filter_df.count()) # 11 NULL values got deleted

# COMMAND ----------

display(results_filter_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Quality checks - removing duplicate records based on primary key/composite key

# COMMAND ----------

results_valid_df = results_filter_df.dropDuplicates(["season","round","constructor_id","driver_id"])

# COMMAND ----------

display(results_filter_df.count() - results_valid_df.count()) # duplicates removed

# COMMAND ----------

display(results_valid_df)

# COMMAND ----------

results_final_df = (
    results_valid_df
    .withColumn("race_name", functions.initcap(functions.col("race_name")))
)

# COMMAND ----------

display(results_final_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write data to silver layer table

# COMMAND ----------

(
    results_final_df
    .write
    .mode("overwrite")
    .format("delta")
    .saveAsTable(silver_table)
)

# COMMAND ----------

display(spark.table(silver_table))

# COMMAND ----------

