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

# MAGIC %md
# MAGIC ### All-in-one transformation

# COMMAND ----------

from pyspark.sql import functions

results_df = (
    spark.table(bronze_table)
    .drop(
        functions.col("url")
        )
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
    .filter(
        functions.col("season").isNotNull() &
        functions.col("round").isNotNull() &
        functions.col("constructor_id").isNotNull() &
        functions.col("driver_id").isNotNull()
    )
    .dropDuplicates(["season","round","constructor_id","driver_id"])
    .withColumn("race_name", functions.initcap(functions.col("race_name")))   
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write data to silver layer table

# COMMAND ----------

(
    results_df
    .write
    .mode("overwrite")
    .format("delta")
    .saveAsTable(silver_table)
)

# COMMAND ----------

display(spark.table(silver_table))

# COMMAND ----------

