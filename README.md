# Formula 1 Data Engineering Project

## Project Overview

This project demonstrates an end-to-end data engineering solution using **AWS S3 and Databricks**, using Formula 1 racing data.

The project follows the Medallion Architecture (Bronze, Silver and Gold) and explores two different data loading approaches:

**Full Load**: Reloading and refreshing the complete dataset using overwrite operations.

**Incremental Load**: Processing incoming data in batches using batch IDs, allowing new data to be processed without reloading the entire dataset.

The project covers cloud storage integration, data ingestion, data transformation, incremental processing, workflow orchestration and analytical reporting.

## Architecture

The project uses AWS S3 as the cloud storage layer and Databricks for data processing, storage management and analytics.

- **Landing:** Stores the raw CSV and JSON source files in AWS S3.
- **Bronze:** Ingests raw source data into Delta tables, retaining source information and ingestion metadata.
- **Silver:** Cleans, validates and transforms the Bronze data into structured datasets.
- **Gold:** Creates business-oriented datasets designed for analytical queries and reporting.

## Key Components Implemented

### AWS S3 Integration
- Created S3 buckets and storage folders.
- Configured Databricks storage credentials using AWS IAM.
- Created Unity Catalog external locations.
- Integrated S3 storage with Databricks.

### Unity Catalog
- Created catalogs and schemas.
- Created tables and external volumes for accessing landing data (AWS S3).
- Organised data assets using Unity Catalog.

### Data Engineering
- Ingested CSV and JSON source files.
- Implemented Bronze, Silver and Gold transformations using PySpark and Delta Lake.
- Added ingestion metadata and data quality checks.
- Implemented incremental batch processing.

### Workflow Orchestration
Used Databricks Lakeflow Jobs to automate pipeline execution.

**Full Load**:
- Created separate notebook tasks for Bronze, Silver and Gold processing.
- Configured task dependencies to execute the pipeline in the correct order.
- Explored job scheduling and file arrival triggers.

**Incremental Load**:
- Created a batch identification and orchestration workflow.
- Used a batch control table to track processing status.
- Passed batch IDs between tasks using job parameters and notebook widgets.
- Created dependent tasks to process batches through Bronze, Silver and Gold.

### Analytics and Reporting
- Created analytical views using Databricks SQL.
- Developed Driver Standings and Constructor Standings.
- Built dashboards for Formula 1 analytics.

## Technologies Used

- Cloud: AWS S3, AWS IAM
- Data Platform: Databricks
- Programming Languages: PySpark, Python, SQL
- Storage Format: Delta Lake
- Unity Governance: Unity Catalog
- Orchestration: Lakeflow Jobs
- Version Control: Git and GitHub

## Repository Structure

- `formula1_project/` – Notebooks for complete data ingestion and transformation.
- `formula1_project_incremental/` - Notebooks for batch-based incremental data processing.
- `docs/` – Project architecture and documentation.
- `screenshots/` – Screenshots demonstrating the implemented solution.