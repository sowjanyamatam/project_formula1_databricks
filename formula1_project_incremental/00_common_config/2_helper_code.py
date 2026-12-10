# Databricks notebook source
# Helper function
from pyspark.sql import functions
def add_ingestion_metadata(df):
    return (
        df.withColumn('ingestion_timestamp', functions.current_timestamp())
    .withColumn('source_file', functions.col('_metadata.file_path'))
    )


# COMMAND ----------

def write_to_bronze(
    input_df, 
    table_name,
    v_batch_id
):
    final_df = input_df.withColumn("batch_id", functions.lit(v_batch_id))
    (
        final_df
        .write
        .format('delta')
        .mode('overwrite') # append or overwrite the data
        .partitionBy('batch_id')
        .option('replaceWhere', f"batch_id = '{v_batch_id}'")
        # if table column batch_id is same as varibale batch id
        .saveAsTable(table_name)
    )

# COMMAND ----------

from pyspark.sql import functions
from delta.tables import DeltaTable

def write_to_silver(
    input_df,
    target_table,
    merge_condition,
    columns_to_update
):
    final_df = (
        input_df
        .withColumn("created_timestamp", functions.current_timestamp())
        .withColumn("updated_timestamp", functions.current_timestamp())
    )
    
    if not spark.catalog.tableExists(target_table): # init type - the very first time, when silver table is still not created
        (
            final_df
            .write
            .mode("overwrite")
            .format("delta")
            .saveAsTable(target_table)
        )
    else:

        delta_table = DeltaTable.forName(spark, target_table)
        update_map = {column: f"s.{column}" for column in columns_to_update}
        update_map["updated_timestamp"] = "s.updated_timestamp"
        (
            delta_table.alias("t")
                .merge(
                    final_df.alias("s"),
                    merge_condition
                )
                .whenMatchedUpdate(
                    condition = "s.batch_id >= t.batch_id", #Older batches NOT to overwrite newer records.Newer batches to update older records.The same batch to update records when reprocessing that batch.
                    set = update_map
                )
                .whenNotMatchedInsertAll()
                .execute()
        )

# COMMAND ----------

from pyspark.sql import functions
from delta.tables import DeltaTable

def write_to_gold(
    input_df,
    target_table,
    merge_condition,
    columns_to_update
):
    final_df = (
        input_df
        .withColumn("created_timestamp", functions.current_timestamp())
        .withColumn("updated_timestamp", functions.current_timestamp())
    )
    
    if not spark.catalog.tableExists(target_table): # init type - the very first time, when silver table is still not created
        (
            final_df
            .write
            .mode("overwrite")
            .format("delta")
            .saveAsTable(target_table)
        )
    else:

        delta_table = DeltaTable.forName(spark, target_table)
        update_map = {column: f"s.{column}" for column in columns_to_update}
        update_map["updated_timestamp"] = "s.updated_timestamp"
        (
            delta_table.alias("t")
                .merge(
                    final_df.alias("s"),
                    merge_condition
                )
                .whenMatchedUpdate(
                    # condition = "s.batch_id >= t.batch_id", # not required as silver tables are up-to-date
                    set = update_map
                )
                .whenNotMatchedInsertAll()
                .execute()
        )

# COMMAND ----------

