# Databricks notebook source
# MAGIC %md
# MAGIC ### Group some transformations together - results dataset

# COMMAND ----------

# MAGIC %md
# MAGIC ### 1 -> read bronze table data, remove unncessary columns, standardize column_names
# MAGIC ### 2 -> NULL and duplicate transformation
# MAGIC ### 3 -> Column values conversion
# MAGIC ### 4 -> writing tranformed data to silver layer table

# COMMAND ----------

dbutils.widgets.text("parameter_batch_id","")

# COMMAND ----------

variable_batch_id = dbutils.widgets.get("parameter_batch_id")
variable_batch_id

# COMMAND ----------

# MAGIC %run ../00_common_config/1_env_config

# COMMAND ----------

# MAGIC %run ../00_common_config/2_helper_code

# COMMAND ----------

bronze_table = f"{catalog_name}.{bronze_schema}.results"
bronze_table

# COMMAND ----------

silver_table = f"{catalog_name}.{silver_schema}.results"
silver_table

# COMMAND ----------

# MAGIC %md
# MAGIC ## Group - 1

# COMMAND ----------

from pyspark.sql import functions
results_df = (
    spark.table(bronze_table)
    .filter(functions.col("batch_id") == variable_batch_id)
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


)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Group - 2

# COMMAND ----------

results_quality_df = (
    results_df
    .filter(
        functions.col("season").isNotNull() &
        functions.col("round").isNotNull() &
        functions.col("constructor_id").isNotNull() &
        functions.col("driver_id").isNotNull()
    )
    .dropDuplicates(["season","round","constructor_id","driver_id"])
)

# COMMAND ----------

display(results_df.count() - results_quality_df.count()) # NULL and duplicate rows removed

# COMMAND ----------

# MAGIC %md
# MAGIC ### Group - 3

# COMMAND ----------

results_final_df = (
    results_quality_df
    .withColumn("race_name", functions.initcap(functions.col("race_name")))
)

# COMMAND ----------

display(results_final_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write data to silver layer table

# COMMAND ----------

# (
#     results_final_df
#     .write
#     .mode("overwrite")
#     .format("delta")
#     .saveAsTable(silver_table)
# )

# COMMAND ----------

write_to_silver(
    results_final_df,
    silver_table,
    "t.season = s.season AND t.round = s.round AND t.constructor_id = s.constructor_id AND t.driver_id = s.driver_id",
    [
        "race_date",
        "race_name",
        "grid_position",
        "completed_laps",
        "car_number",
        "points",
        "finish_position",
        "finish_position_text",
        "status",
        "ingestion_timestamp",
        "source_file",
        "batch_id"
    ]
)

# COMMAND ----------

display(spark.table(silver_table))

# COMMAND ----------

