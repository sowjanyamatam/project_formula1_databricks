# Databricks notebook source
# MAGIC %run ../00_common_config/1_env_config

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog_name}.{batch_control_schema}")

# COMMAND ----------

spark.sql(f"""
        CREATE table if not exists {catalog_name}.{batch_control_schema}.batch_control_table
        (
            batch_id string,
            status string,
            created_timestamp timestamp,
            updated_timestamp timestamp
        )
        """)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from formula1_incremental_catalog.batch_control_schema.batch_control_table

# COMMAND ----------

