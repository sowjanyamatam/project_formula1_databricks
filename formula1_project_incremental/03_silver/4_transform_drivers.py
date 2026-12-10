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

bronze_table = f"{catalog_name}.{bronze_schema}.drivers"
bronze_table

# COMMAND ----------

silver_table = f"{catalog_name}.{silver_schema}.drivers"
silver_table

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read Bronze table - drivers

# COMMAND ----------

drivers_df = spark.table(bronze_table).filter(functions.col("batch_id") == variable_batch_id)

# COMMAND ----------

display(drivers_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## remove unnncessary columns

# COMMAND ----------

from pyspark.sql import functions
drivers_drop_df = drivers_df.drop(
    functions.col("url")
)

# COMMAND ----------

display(drivers_drop_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Standardise

# COMMAND ----------

drivers_naming_df = (
    drivers_drop_df
    .withColumnsRenamed({
       "driverId": "driver_id",
       "dateOfBirth": "date_of_birth"
    })
)

# COMMAND ----------

display(drivers_naming_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Title case conversion and concatenate - given name and family name

# COMMAND ----------

drivers_concatenate_df = (
drivers_naming_df
    .withColumn("driver_name",
                functions.initcap(functions.concat_ws(" ", 
                                    functions.col("name.givenName"), 
                                    functions.col("name.familyName")
                                    )
                )
            )
    .drop("name")
    )

# COMMAND ----------

display(drivers_concatenate_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Quality checks - removing duplicate records based on primary key/composite key

# COMMAND ----------

drivers_valid_df = drivers_concatenate_df.dropDuplicates(["driver_id"])

# COMMAND ----------

display(drivers_valid_df)

# COMMAND ----------

drivers_final_df = (
    drivers_valid_df
    .withColumn("nationality", functions.initcap(functions.col("nationality")))
)

# COMMAND ----------

display(drivers_final_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Write data to silver layer table

# COMMAND ----------

# spark.sql(f"DROP TABLE IF EXISTS {silver_table}")

# COMMAND ----------

# (
#     drivers_final_df
#     .write
#     .mode("overwrite")
#     .format("delta")
#     .saveAsTable(silver_table)
# )

# COMMAND ----------

write_to_silver(
    drivers_final_df,
    silver_table,
    "t.driver_id = s.driver_id",
    [
        "driver_name",
        "date_of_birth",
        "nationality",
        "ingestion_timestamp",
        "source_file",
        "batch_id"
    ]
)

# COMMAND ----------

display(spark.table(silver_table))

# COMMAND ----------

