# Databricks notebook source
# MAGIC %md
# MAGIC ### Read table - results and sprints and union them
# MAGIC ### Add new columns - session type(race or sprint), is_win, is_podium, has_points
# MAGIC ### write to gold layer table - dim_session_results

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

target_table = f"{catalog_name}.{gold_schema}.fact_session_results"
target_table

# COMMAND ----------

from pyspark.sql import functions
results_df = (
    spark
    .table(f"{catalog_name}.{silver_schema}.results")
    .filter(functions.col("batch_id") == variable_batch_id)
    .withColumn("session_type", functions.lit("RACE"))
    .drop("race_date", "race_name", "ingestion_timestamp", "source_file", "created_timestamp", "updated_timestamp", "batch_id")
)

# COMMAND ----------

display(results_df)

# COMMAND ----------

from pyspark.sql import functions
sprints_df = (
    spark
    .table(f"{catalog_name}.{silver_schema}.sprints")
    .filter(functions.col("batch_id") == variable_batch_id)
    .withColumn("session_type", functions.lit("SPRINT"))
    .drop("race_date", "race_name", "ingestion_timestamp", "source_file","created_timestamp", "updated_timestamp", "batch_id")
)

# COMMAND ----------

results_sprints_df = (
    results_df.unionByName(sprints_df)
)

# COMMAND ----------

display(results_df.count())

# COMMAND ----------

display(sprints_df.count())

# COMMAND ----------

display(results_sprints_df.count())

# COMMAND ----------

fact_session_results = (
    results_sprints_df
    .withColumn("is_win", functions.col("finish_position") == 1)
    .withColumn("is_podium", functions.col("finish_position").between(1,3))
    .withColumn("has_points", functions.col("points") > 0)
)

# COMMAND ----------

display(fact_session_results.filter("season = 2025"))

# COMMAND ----------

# (
#     fact_session_results
#     .write
#     .mode("overwrite")
#     .format("delta")
#     .saveAsTable(target_table)
# )

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {target_table}")

# COMMAND ----------

write_to_gold(
    fact_session_results,
    target_table,
    "t.season = s.season AND t.round = s.round AND t.session_type = s.session_type AND t.constructor_id = s.constructor_id AND t.driver_id = s.driver_id",
    [
        "grid_position",
        "completed_laps",
        "car_number",
        "points",
        "finish_position",
        "finish_position_text",
        "status",
        "is_win",
        "is_podium",
        "has_points"
    ]
)

# COMMAND ----------

display(spark.table(target_table))

# COMMAND ----------

