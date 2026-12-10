# Databricks notebook source
# MAGIC %run ../00_common_config/1_env_config

# COMMAND ----------

control_table = f"{catalog_name}.{batch_control_schema}.batch_control_table"

# COMMAND ----------

dbutils.widgets.text("parameter_batch_id", "")
variable_batch_id = dbutils.widgets.get("parameter_batch_id")
variable_batch_id

# COMMAND ----------

from delta.tables import DeltaTable
from pyspark.sql import functions as F

if variable_batch_id:
    delta_table = DeltaTable.forName(spark, control_table)

    source_df = (
        spark.createDataFrame([(variable_batch_id,)], ["batch_id"])
            .withColumn("status", F.lit("completed"))
            .withColumn("updated_timestamp", F.current_timestamp())
    )

    (
        delta_table.alias("t")
            .merge(
                source_df.alias("s"),
                "t.batch_id = s.batch_id AND t.status = 'in_progress'"
            )
            .whenMatchedUpdate(set={
                "status": "s.status",
                "updated_timestamp": "s.updated_timestamp"
            })
            .execute()
    )

    print(f"Marked batch {variable_batch_id} as completed")
else:
    raise Exception("batch_id is missing")  

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from formula1_incremental_catalog.batch_control_schema.batch_control_table

# COMMAND ----------

