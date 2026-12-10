# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS formula1_main_catalog.control_table_update
# MAGIC      MANAGED LOCATION 's3://db-aws-formula1-project/control_table_update';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS formula1_main_catalog.control_table_update.batch_load_events
# MAGIC (
# MAGIC     batch_id INT,
# MAGIC     event_timestamp TIMESTAMP
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO formula1_main_catalog.control_table_update.batch_load_events
# MAGIC VALUES(1, current_timestamp())

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * from formula1_main_catalog.control_table_update.batch_load_events

# COMMAND ----------

# MAGIC %sql
# MAGIC DELETE FROM formula1_main_catalog.control_table_update.batch_load_events
# MAGIC WHERE batch_id = 1

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO formula1_main_catalog.control_table_update.batch_load_events
# MAGIC VALUES (2, current_timestamp());

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO formula1_main_catalog.control_table_update.batch_load_events
# MAGIC VALUES (3, current_timestamp());

# COMMAND ----------

