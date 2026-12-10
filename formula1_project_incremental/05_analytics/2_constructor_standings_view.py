# Databricks notebook source
# MAGIC %md
# MAGIC ### Constructors standings per season per constructos
# MAGIC per season per constructor - race starts, total points, number of wins, number of podiums, standing position

# COMMAND ----------

df_constructor = spark.table("formula1_main_catalog.gold.dim_contructors")

# COMMAND ----------

df_fact = spark.table("formula1_main_catalog.gold.fact_session_results")

# COMMAND ----------

# MAGIC %sql
# MAGIC create or replace view formula1_main_catalog.gold.view_constructor_standings
# MAGIC as
# MAGIC with temp_table
# MAGIC as
# MAGIC (
# MAGIC SELECT 
# MAGIC     r.season,
# MAGIC     d.constructor_id,
# MAGIC     d.constructor_name,
# MAGIC     d.nationality,
# MAGIC     count(*) as race_starts,
# MAGIC     sum(r.points) as total_points,
# MAGIC     count_if(r.is_win) as number_of_wins,
# MAGIC     count_if(r.is_podium) as number_of_podiums
# MAGIC FROM
# MAGIC     formula1_main_catalog.gold.fact_session_results as r
# MAGIC     JOIN
# MAGIC     formula1_main_catalog.gold.dim_contructors as d
# MAGIC     ON r.constructor_id = d.constructor_id
# MAGIC group by 
# MAGIC     r.season,
# MAGIC     d.constructor_id,
# MAGIC     d.constructor_name,
# MAGIC     d.nationality
# MAGIC )
# MAGIC select 
# MAGIC     *,
# MAGIC     row_number() over(partition by season order by total_points desc, number_of_wins desc, number_of_podiums desc) as standing_position
# MAGIC from 
# MAGIC     temp_table

# COMMAND ----------

# MAGIC %sql
# MAGIC select 
# MAGIC     * 
# MAGIC from 
# MAGIC     formula1_main_catalog.gold.view_constructor_standings
# MAGIC where
# MAGIC     season = 2025;

# COMMAND ----------

