# NYC Taxi Data Engineering Pipeline
 
A batch data engineering project built around NYC Yellow and Green Taxi trip records. The project explores how to design and orchestrate data pipelines using Apache Airflow, Apache Spark, and AWS services.

The primary objective was to gain practical experience with **data pipeline orchestration**, infrastructure provisioning, distributed data processing, and integrating different components of a modern data engineering stack.

> **Project status: Paused**
>
> Development was paused during the Spark transformation stage due to cloud infrastructure costs. The downstream dbt and Amazon Redshift stages represent the intended architecture and are not presented as completed implementations.

## Architecture

The intended architecture separates ingestion, orchestration, processing, storage, and analytical transformation.

```mermaid
flowchart LR
    A[NYC TLC Taxi Data<br/>Yellow & Green Parquet] --> B[Apache Airflow]
    B --> C[Amazon S3<br/>Raw Data]
    C --> D[Apache Spark<br/>Transformations]
    D --> E[Amazon S3<br/>Processed Data]
    E --> F[dbt<br/>SQL Transformations]
    F --> G[Amazon Redshift<br/>Data Warehouse]
```

### Pipeline workflow

1. **Data Source:** Retrieve NYC Yellow and Green Taxi trip records in Parquet format from the NYC Taxi and Limousine Commission (TLC) public dataset.
2. **Orchestration:** Use Apache Airflow to schedule and coordinate ingestion workflows, manage task dependencies, and support historical and incremental processing.
3. **Storage:** Use Amazon S3 as the data lake for storing raw and processed datasets.
4. **Processing:** Use Apache Spark for distributed data processing and transformations.
5. **Transformation:** The intended downstream layer uses dbt to manage SQL-based transformations.
6. **Analytics:** Amazon Redshift is the intended analytical warehouse for querying transformed datasets.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python | Pipeline implementation and ingestion logic |
| Apache Airflow | Workflow orchestration and scheduling |
| Apache Spark | Distributed data processing |
| Amazon S3 | Object storage and data lake |
| Amazon EMR Serverless | Managed Spark execution environment |
| AWS Glue | Data catalog and metadata management |
| Terraform | Infrastructure as Code |
| dbt Core / Cloud | Intended downstream SQL transformations |
| Amazon Redshift | Intended analytical data warehouse |
| Docker | Local development environment |

## Data Source

The project uses the publicly available NYC TLC Trip Record Data.

Source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

The datasets contain trip-level information, including:

- Pickup and drop-off timestamps.
- Pickup and drop-off location IDs.
- Passenger counts.
- Trip distances.
- Fare amounts.
- Payment types.
- Additional trip and rate information.

Both Yellow and Green Taxi datasets are included in the ingestion scope.

Data is distributed in Apache Parquet format.

## Airflow Orchestration

Apache Airflow is responsible for coordinating the pipeline workflows.

Two separate DAGs were designed:

### 1. Historical Ingestion DAG

`historical_taxi_dag.py`

Designed to retrieve historical Yellow and Green Taxi datasets across a configurable date range.

The workflow is intended to:

- Retrieve historical TLC Parquet files.
- Manage ingestion tasks.
- Store raw datasets in Amazon S3.
- Coordinate subsequent processing stages.

### 2. Incremental Ingestion DAG

`incremental_taxi_dag.py`

Designed to handle incremental ingestion of newly available taxi datasets.

The intention is to avoid treating every pipeline execution as a complete historical reload.

Both workflows are designed around reusable ingestion logic.

## Data Processing with Apache Spark

Apache Spark is the processing engine selected for transforming the ingested taxi datasets.

Separate processing entry points were designed for the two taxi datasets:

- `transform_yellow_data.py`
- `transform_green_data.py`

The intended transformation layer covers operations such as:

- Reading Parquet datasets.
- Handling missing and invalid records.
- Data type validation and standardization.
- Data cleaning and transformation.
- Aggregating trip-level information.
- Writing processed datasets back to Amazon S3.

Spark execution was intended to run through Amazon EMR Serverless rather than requiring a permanently running cluster.

**Development status:** This was the stage at which development was paused.

## AWS Infrastructure

Terraform was used to provision infrastructure required by the pipeline.

The infrastructure scope includes:

- Amazon S3 bucket for data lake storage.
- S3 bucket versioning.
- S3 public access protection.
- AWS Glue Data Catalog database.

The intended architecture also incorporates Amazon EMR Serverless for Spark execution.

Infrastructure configuration is managed separately from pipeline application logic.

## Repository Structure

```text
nyc_taxi_pipeline/
│
├── airflow_scripts/
│   ├── historical_taxi_dag.py
│   ├── incremental_taxi_dag.py
│   └── ...
│
├── src/
│   ├── fetch_data.py
│   ├── readers/
│   │   ├── green_reader.py
│   │   └── yellow_reader.py
│   │
│   └── spark_jobs/
│       ├── transform_green_data.py
│       └── transform_yellow_data.py
│
├── terraform/
│   ├── main.tf
│   └── variables.tf
│
├── requirements.txt
└── README.md
```

*Note: This is a logical overview of the project structure. Additional files, tests, configuration, and dependency lockfiles may be present.*

## Configuration

The project uses configurable parameters to avoid hardcoding environment-specific values throughout the pipeline.

Important Airflow configuration variables include:

| Variable | Purpose |
|---|---|
| `NYC_TAXI_BUCKET` | S3 bucket used for taxi datasets |
| `DEST_BUCKET` | Destination S3 bucket |
| `S3_TARGET_PATH` | Target S3 storage path |
| `NYC_TAXI_GLUE_DATABASE` | AWS Glue database name |
| `EMR_EXECUTION_ROLE_ARN` | IAM execution role for EMR Serverless |
| `EMR_LOGS` | S3 location for EMR execution logs |

Historical ingestion also uses configurable start and end dates to determine the datasets to retrieve.

Never commit AWS credentials, access keys, or other secrets to version control.

## Infrastructure Deployment

Terraform is used to manage the AWS infrastructure.

From the Terraform directory:

```bash
terraform init
terraform fmt
terraform validate
terraform plan
```

Review the execution plan before provisioning resources:

```bash
terraform apply
```

Make sure your AWS credentials and region are configured before running Terraform.

## Learning Objectives

This project was primarily built as a practical learning exercise to develop experience with:

- Designing data engineering pipeline architectures.
- Orchestrating workflows using Apache Airflow.
- Managing task dependencies and pipeline execution.
- Working with historical and incremental ingestion patterns.
- Processing Parquet datasets using Apache Spark.
- Understanding data lake storage patterns on Amazon S3.
- Provisioning cloud infrastructure using Terraform.
- Integrating AWS services into a data engineering workflow.
- Understanding the relationship between ingestion, processing, transformation, and analytical storage.

## Current Status and Future Work

The project was intended to be completed as an end-to-end data engineering pipeline. However, cloud infrastructure costs became a limiting factor, and development was paused during the Spark transformation stage.

The following are potential next steps:

- Complete and validate Yellow and Green Taxi Spark transformations.
- Implement processed-data storage and partitioning on Amazon S3.
- Integrate AWS Glue Catalog with processed datasets.
- Complete the downstream dbt transformation layer.
- Connect transformed datasets to Amazon Redshift.
- Add data quality checks and pipeline monitoring.
- Improve incremental processing and failure recovery.