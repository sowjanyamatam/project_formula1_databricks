# Databricks notebook source
# MAGIC %md
# MAGIC # Read bronze table - circuits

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

bronze_table = f"{catalog_name}.{bronze_schema}.circuits"
bronze_table

# COMMAND ----------

silver_table = f"{catalog_name}.{silver_schema}.circuits"
silver_table

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read delta table using DataFrameReader API

# COMMAND ----------

# circuits_df_using_API = spark.read.option('versionAsOf',0).table(bronze_table)

# COMMAND ----------

# display(circuits_df_using_API)

# COMMAND ----------

# MAGIC %md
# MAGIC ## ANother method - spark session table

# COMMAND ----------

from pyspark.sql import functions

# COMMAND ----------

circuits_df = (
    spark.table(bronze_table).filter(functions.col("batch_id") == variable_batch_id)
)

# COMMAND ----------

display(circuits_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Keep only columns required for analytics

# COMMAND ----------

# MAGIC %md
# MAGIC ### using col strings

# COMMAND ----------

# circuits_select_df = circuits_df.select(
#     "circuitId",
#     "circuitName",
#     "lat",
#     "long",
#     "locality",
#     "country",
#     "ingestion_timestamp", 
#     "source_file"
# )

# COMMAND ----------

# MAGIC %md
# MAGIC ### another way - using col expressions

# COMMAND ----------

from pyspark.sql import functions
circuits_select_df = circuits_df.select(
    functions.col("circuitId"),
    functions.col("circuitName"),
    functions.col("lat"),
    functions.col("long"),
    functions.col("locality"),
    functions.col("country"), # can add other functions as col("").alias("CN") or .upper()
    functions.col("ingestion_timestamp"), 
    functions.col("source_file"),
    functions.col("batch_id")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Standardise column names - snake_case and meaningful column names

# COMMAND ----------

circuits_renamed_df = (
    circuits_select_df
    .withColumnsRenamed({
        "circuitId": "circuit_id", 
        "circuitName": "circuit_name", 
        "lat": "latitude", 
        "long": "longitude"
    })
    # .withColumnRenamed("circuitId", "circuit_id")
    # .withColumnRenamed("circuitName", "circuit_name")
    # .withColumnRenamed("lat", "latitude")
    # .withColumnRenamed("long", "longitude")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Remove null and duplicate records

# COMMAND ----------

display(circuits_renamed_df)

# COMMAND ----------

# circuits_valid_df = circuits_renamed_df.filter(
#     "circuit_id IS NOT NULL"
# )

# COMMAND ----------

circuits_valid_df = circuits_renamed_df.filter(
    functions.col("circuit_id").isNotNull()
)

# COMMAND ----------

display(circuits_valid_df)

# COMMAND ----------

# circuits_distinct_df = circuits_valid_df.distinct()

# COMMAND ----------

circuits_distinct_df = circuits_valid_df.dropDuplicates(["circuit_id"])

# COMMAND ----------

display(circuits_distinct_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Converting some col values to Title Case

# COMMAND ----------

circuits_final_df = (
    circuits_distinct_df
    .withColumn("circuit_name",functions.initcap(functions.col("circuit_name")))
    .withColumn("locality", functions.initcap(functions.col("locality")))
)

# COMMAND ----------

display(circuits_final_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write data to silver layer table

# COMMAND ----------

# circuits_final_df = (
#     circuits_final_df
#         .withColumn("created_timestamp", functions.current_timestamp())
#         .withColumn("updated_timestamp", functions.current_timestamp())
# )

# COMMAND ----------

# if not spark.catalog.tableExists(silver_table): # init type - the very first time, when silver table is still not created
#     (
#     circuits_final_df
#     .write
#     .mode("overwrite")
#     .format("delta")
#     .saveAsTable(silver_table)
#     )
# else:
#     from delta.tables import DeltaTable

#     delta_table = DeltaTable.forName(spark, silver_table)
#     (
#         delta_table.alias("t")
#             .merge(
#                 circuits_final_df.alias("s"),
#                 "t.circuit_id = s.circuit_id"
#             )
#             .whenMatchedUpdate(
#                 condition = "s.batch_id >= t.batch_id", #Older batches NOT to overwrite newer records.Newer batches to update older records.The same batch to update records when reprocessing that batch.
#                 set = {
#                     "circuit_name": "s.circuit_name",
#                     "latitude": "s.latitude",
#                     "longitude": "s.longitude",
#                     "locality": "s.locality",
#                     "country": "s.country",
#                     "ingestion_timestamp": "s.ingestion_timestamp",
#                     "source_file": "s.source_file",
#                     "batch_id": "s.batch_id",
#                     "updated_timestamp": "s.updated_timestamp"
#                     # created timestamp is not updated because we want to keep the original creation timestamp
#                 }
#             )
#             .whenNotMatchedInsertAll()
#             .execute()
#     )

# COMMAND ----------

write_to_silver(
    circuits_final_df,
    silver_table,
    "t.circuit_id = s.circuit_id",
    [
        "circuit_name",
        "circuit_id",
        "latitude",
        "longitude",
        "locality",
        "country",
        "ingestion_timestamp",
        "source_file",
        "batch_id"
    ]
)

# COMMAND ----------

display(spark.table(silver_table))

# COMMAND ----------

