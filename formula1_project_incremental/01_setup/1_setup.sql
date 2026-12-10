-- Databricks notebook source
-- MAGIC %md
-- MAGIC #Create External Location

-- COMMAND ----------

CREATE EXTERNAL LOCATION db_aws_formula1_project_incremental_ext_loc
URL 's3://db-aws-formula1-project-incremental/'
WITH (STORAGE CREDENTIAL `databricks-aws-sc-2026`);

-- COMMAND ----------

LIST 's3://db-aws-formula1-project-incremental/';

-- COMMAND ----------

LIST 's3://db-aws-formula1-project-incremental/landing/2025-01/';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # Understading metastoreID, catalogs and external locations

-- COMMAND ----------

SELECT current_metastore();

-- COMMAND ----------

SHOW CATALOGS

-- COMMAND ----------

SHOW EXTERNAL LOCATIONS

-- COMMAND ----------

DESCRIBE METASTORE;

-- COMMAND ----------

DESCRIBE CATALOG EXTENDED samples;

-- COMMAND ----------

DESCRIBE CATALOG EXTENDED system;

-- COMMAND ----------

DESCRIBE CATALOG EXTENDED workspace;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # create catalog

-- COMMAND ----------

CREATE CATALOG IF NOT EXISTS formula1_incremental_catalog
   MANAGED LOCATION 's3://db-aws-formula1-project-incremental/'
   COMMENT 'catalog for formula1 project (Incremental Loading)';

-- COMMAND ----------

SHOW CATALOGS

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # create schemas

-- COMMAND ----------

CREATE SCHEMA IF NOT EXISTS formula1_incremental_catalog.landing;
CREATE SCHEMA IF NOT EXISTS formula1_incremental_catalog.bronze
     MANAGED LOCATION 's3://db-aws-formula1-project-incremental/bronze';
CREATE SCHEMA IF NOT EXISTS formula1_incremental_catalog.silver
     MANAGED LOCATION 's3://db-aws-formula1-project-incremental/silver';
CREATE SCHEMA IF NOT EXISTS formula1_incremental_catalog.gold
     MANAGED LOCATION 's3://db-aws-formula1-project-incremental/gold';

-- COMMAND ----------

SHOW SCHEMAS;

-- COMMAND ----------

Select current_catalog();

-- COMMAND ----------

USE CATALOG formula1_incremental_catalog;

-- COMMAND ----------

Select current_catalog();

-- COMMAND ----------

SHOW SCHEMAS

-- COMMAND ----------

-- MAGIC %md
-- MAGIC # create volume for landing schemas - files

-- COMMAND ----------

CREATE EXTERNAL VOLUME formula1_incremental_catalog.landing.files
LOCATION 's3://db-aws-formula1-project-incremental/landing';

-- COMMAND ----------

-- MAGIC %md
-- MAGIC can access this volume as managed folder now

-- COMMAND ----------

-- MAGIC %fs ls /Volumes/formula1_incremental_catalog/landing/files

-- COMMAND ----------

-- MAGIC %fs ls s3://db-aws-formula1-project-incremental/landing

-- COMMAND ----------

DESCRIBE VOLUME
formula1_incremental_catalog.landing.files;

-- COMMAND ----------

