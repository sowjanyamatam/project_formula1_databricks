# Databricks notebook source
# MAGIC %md
# MAGIC ### read races table -> read circuits table -> join 2 tables -> selec col an send to gold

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

target_table = f"{catalog_name}.{gold_schema}.dim_races"
target_table

# COMMAND ----------

# MAGIC %md
# MAGIC ### read source silver tables 

# COMMAND ----------

circuits_df = (
    spark.table(f"{catalog_name}.{silver_schema}.circuits")
    .filter(functions.col("batch_id") == variable_batch_id)
)

# COMMAND ----------

races_df = (
    spark.table(f"{catalog_name}.{silver_schema}.races")
    .filter(functions.col("batch_id") == variable_batch_id)
)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Join 2 df - cirucits and races

# COMMAND ----------

dim_races_df = (
    races_df
    .join(
        circuits_df, 
        races_df.circuit_id == circuits_df.circuit_id, 
        "inner"
    )
    .select(
        races_df.season,
        races_df.round,
        races_df.race_name,
        races_df.race_date,
        races_df.circuit_id,
        circuits_df.circuit_name,
        circuits_df.locality,
        circuits_df.country
    )
)

# COMMAND ----------

display(dim_races_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ### load to gold layer table - dim_races

# COMMAND ----------

# (
#     dim_races_df
#     .write
#     .format("delta")
#     .mode("overwrite")
#     .saveAsTable(target_table)
# )

# COMMAND ----------

write_to_gold(
    dim_races_df,
    target_table,
    "t.season = s.season AND t.round = s.round",
    [
        "race_name",
        "race_date",
        "circuit_name",
        "locality",
        "country"
    ]
)

# COMMAND ----------

display(spark.table(target_table))

# COMMAND ----------

