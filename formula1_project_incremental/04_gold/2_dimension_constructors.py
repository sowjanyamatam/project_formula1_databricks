# Databricks notebook source
# MAGIC %md
# MAGIC ### Join constructos and reference nationlity_region table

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

target_table = f"{catalog_name}.{gold_schema}.dim_contructors"
target_table

# COMMAND ----------

constructors_df = (
    spark.table(f"{catalog_name}.{silver_schema}.constructors")
    .filter(functions.col("batch_id") == variable_batch_id)
)

# COMMAND ----------

ref_nationality_region_df = spark.table(f"{catalog_name}.{gold_schema}.ref_nationality_region")

# COMMAND ----------

dim_constructors_df = (
    constructors_df
    .join(
        ref_nationality_region_df,
        constructors_df.nationality == ref_nationality_region_df.nationality,
        "left_outer"
    )
    .select(
        constructors_df.constructor_id,
        constructors_df.constructor_name,
        constructors_df.nationality,
        ref_nationality_region_df.region.alias("nationality_region")
    )
)

# COMMAND ----------

display(dim_constructors_df)

# COMMAND ----------

# (
#     dim_constructors_df
#     .write
#     .format("delta")
#     .mode("overwrite")
#     .saveAsTable(target_table)
# )

# COMMAND ----------

write_to_gold(
    dim_constructors_df,
    target_table,
    "t.constructor_id = s.constructor_id",
    [
        "constructor_name",
        "nationality",
        "nationality_region"
    ]
)

# COMMAND ----------

display(spark.table(target_table))

# COMMAND ----------

