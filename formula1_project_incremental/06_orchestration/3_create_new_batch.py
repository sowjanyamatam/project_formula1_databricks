# Databricks notebook source
# MAGIC %run ../00_common_config/1_env_config

# COMMAND ----------

control_table = f"{catalog_name}.{batch_control_schema}.batch_control_table"

# COMMAND ----------

dbutils.widgets.text("parameter_batch_id", "")
variable_batch_id = dbutils.widgets.get("parameter_batch_id")
variable_batch_id

# COMMAND ----------

from pyspark.sql import Row
from pyspark.sql import functions as F

if variable_batch_id:
    in_progress_df = (
        spark.createDataFrame(
            [Row(batch_id=variable_batch_id, status="in_progress")]
        )
        .withColumn("created_timestamp", F.current_timestamp())
        .withColumn("updated_timestamp", F.current_timestamp())
    )

    (
        in_progress_df.write
            .format("delta")
            .mode("append")
            .saveAsTable(control_table)
    )

    print(f"Marked batch {variable_batch_id} as in_progress")
else:
    raise Exception("batch_id is missing")  

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from formula1_incremental_catalog.batch_control_schema.batch_control_table

# COMMAND ----------

# %sql
# delete from formula1_incremental_catalog.batch_control_schema.batch_control_table

# COMMAND ----------

