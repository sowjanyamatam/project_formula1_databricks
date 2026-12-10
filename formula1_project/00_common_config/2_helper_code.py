# Databricks notebook source
# Helper function
from pyspark.sql import functions
def add_ingestion_metadata(df):
    return (
        df.withColumn('ingestion_timestamp', functions.current_timestamp())
    .withColumn('source_file', functions.col('_metadata.file_path'))
    )


# COMMAND ----------

