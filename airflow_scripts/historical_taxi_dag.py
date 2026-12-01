import os
import pendulum
from datetime import timedelta

from airflow.sdk import DAG, task
from airflow.providers.amazon.aws.transfers.local_to_s3 import LocalFilesystemToS3Operator
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.emr import (
    EmrServerlessCreateApplicationOperator,
    EmrServerlessStartJobOperator,
    EmrServerlessStopApplicationOperator,
    EmrServerlessDeleteApplicationOperator,
)

import sys
sys.path.insert(0, "/opt/airflow/nyc_trip_data_pipeline")

from src.fetch_data import (
    generate_dataset_names,
    get_dataset_config,
    extract_data,
)


AWS_CONN_ID = os.getenv("AWS_CONN_ID")

GLUE_DATABASE = os.getenv("NYC_TAXI_GLUE_DATABASE")
EMR_EXECUTION_ROLE_ARN = os.getenv("EMR_EXECUTION_ROLE_ARN")
EMR_LOGS_BUCKET = os.getenv("EMR_LOGS")
S3_BUCKET = os.getenv("S3_BUCKET")
EMR_RELEASE_LABEL = "emr-6.7.0"
EMR_APPLICATION_NAME = os.getenv("EMR_APPLICATION_NAME")
S3_TARGET_PATH = os.getenv("S3_TARGET_PATH")

START_YEAR = 2021
END_YEAR = 2026
END_MONTH = 9

SPARK_SCRIPTS = {
    "yellow": "transform_yellow_data.py",
    "green": "transform_green_data.py",
}


def validate_config():
    required_configs = {
        "S3_TARGET_PATH": S3_TARGET_PATH,
        "NYC_TAXI_GLUE_DATABASE": GLUE_DATABASE,
        "EMR_EXECUTION_ROLE_ARN": EMR_EXECUTION_ROLE_ARN,
        "S3_BUCKET": S3_BUCKET,
        "EMR_LOGS": EMR_LOGS_BUCKET,
        "EMR_APPLICATION_NAME": EMR_APPLICATION_NAME,
    }

    for config_name, config_value in required_configs.items():
        if not config_value:
            raise ValueError(f"{config_name} is not configured")

    if not S3_TARGET_PATH.startswith("s3://"):
        raise ValueError("S3_TARGET_PATH must be a valid S3 URI.")

    bucket_and_prefix = S3_TARGET_PATH[5:].strip("/")
    target_bucket = bucket_and_prefix.split("/", 1)[0]

    if target_bucket != S3_BUCKET:
        raise ValueError(
            f"S3_TARGET_PATH bucket '{target_bucket}' "
            f"does not match S3_BUCKET '{S3_BUCKET}'."
        )


def get_monitoring_config():
    return {
        "monitoringConfiguration": {
            "s3MonitoringConfiguration": {
                "logUri": f"s3://{EMR_LOGS_BUCKET.strip('/')}/logs/"
            }
        }
    }


# S3 Helpers
def get_raw_s3_key(dataset: str) -> str:
    config = get_dataset_config(dataset)
    return f"raw/{config['s3_key'].lstrip('/')}"


def get_raw_s3_uri(dataset: str) -> str:
    return f"s3://{S3_BUCKET}/{get_raw_s3_key(dataset)}"


def get_processed_s3_uri(dataset: str) -> str:
    config = get_dataset_config(dataset)

    return (
        f"s3://{S3_BUCKET}/processed/"
        f"{config['taxi_type']}/"
        f"year={config['year']}/"
        f"month={config['month']:02d}/"
    )


def get_spark_entry_point(dataset: str) -> str:
    taxi_type = get_dataset_config(dataset)["taxi_type"]
    script = SPARK_SCRIPTS.get(taxi_type)

    if not script:
        raise ValueError(f"No Spark script configured for {taxi_type}")

    return f"s3://{S3_BUCKET}/spark_scripts/{script}"


with DAG(
    dag_id="historical_taxi_trip_ingestion",
    start_date=pendulum.datetime(2021, 1, 1, tz="Africa/Nairobi"),
    schedule=None,
    catchup=False,
    default_args={
        "owner": "taxi_trip_data",
        "retries": 3,
        "retry_delay": timedelta(minutes=3),
    },
    tags=["nyc-taxi", "historical", "spark", "emr-serverless", "glue"],
) as dag:

    # Discover datasets missing from S3
    @task
    def get_pending_datasets():
        validate_config()

        datasets = generate_dataset_names(
            start_year=START_YEAR,
            end_year=END_YEAR,
            end_month=END_MONTH,
        )

        s3_hook = S3Hook(aws_conn_id=AWS_CONN_ID)

        pending = [
            dataset
            for dataset in datasets
            if not s3_hook.check_for_key(
                key=get_raw_s3_key(dataset),
                bucket_name=S3_BUCKET,
            )
        ]

        print(f"Total historical datasets: {len(datasets)}")
        print(f"Datasets pending ingestion: {len(pending)}")

        return pending

    # Extract individual datasets
    @task
    def extract_dataset(dataset: str):
        filename = extract_data(dataset)

        print(f"Downloaded dataset: {dataset}")
        print(f"Local file: {filename}")

        return {
            "filename": str(filename),
            "dest_key": get_raw_s3_key(dataset),
        }

    # Build Spark job configurations
    @task
    def build_spark_configs(datasets: list, application_id: str):
        configs = []

        for dataset in datasets:
            input_uri = get_raw_s3_uri(dataset)
            output_uri = get_processed_s3_uri(dataset)

            configs.append({
                "application_id": application_id,
                "execution_role_arn": EMR_EXECUTION_ROLE_ARN,
                "name": f"nyc-taxi-{dataset}",
                "job_driver": {
                    "sparkSubmit": {
                        "entryPoint": get_spark_entry_point(dataset),
                        "entryPointArguments": [
                            "--dataset",
                            dataset,
                            "--input",
                            input_uri,
                            "--output",
                            output_uri,
                        ],
                        "sparkSubmitParameters": (
                            "--conf spark.executor.cores=1 "
                            "--conf spark.executor.memory=2g "
                            "--conf spark.driver.cores=1 "
                            "--conf spark.driver.memory=2g "
                            "--conf spark.executor.instances=1"
                        ),
                    }
                },
                "configuration_overrides": get_monitoring_config(),
                "wait_for_completion": True,
            })

            print(
                f"Dataset: {dataset} | "
                f"Input: {input_uri} | "
                f"Output: {output_uri}"
            )

        return configs

    # Discover historical datasets
    pending_datasets = get_pending_datasets()

    # Extract datasets using dynamic task mapping
    extracted_files = extract_dataset.expand(
        dataset=pending_datasets
    )

    # Upload raw datasets to S3
    upload_tasks = LocalFilesystemToS3Operator.partial(
        task_id="upload_raw_files",
        aws_conn_id=AWS_CONN_ID,
        dest_bucket=S3_BUCKET,
        replace=False,
    ).expand_kwargs(extracted_files)

    # Create EMR Serverless application
    create_spark_app = EmrServerlessCreateApplicationOperator(
        task_id="create_spark_application",
        aws_conn_id=AWS_CONN_ID,
        job_type="SPARK",
        release_label=EMR_RELEASE_LABEL,
        config={
            "name": EMR_APPLICATION_NAME,
        },
    )

    application_id = create_spark_app.output

    # Build Spark job configurations
    spark_configs = build_spark_configs(
        pending_datasets,
        application_id,
    )

    # Submit dynamically mapped Spark jobs
    spark_tasks = EmrServerlessStartJobOperator.partial(
        task_id="run_spark_jobs",
        aws_conn_id=AWS_CONN_ID,
    ).expand_kwargs(spark_configs)

    # Stop EMR Serverless application
    stop_spark_app = EmrServerlessStopApplicationOperator(
        task_id="stop_spark_application",
        aws_conn_id=AWS_CONN_ID,
        application_id=application_id,
        trigger_rule="all_done",
    )

    # Delete EMR Serverless application
    delete_spark_app = EmrServerlessDeleteApplicationOperator(
        task_id="delete_spark_application",
        aws_conn_id=AWS_CONN_ID,
        application_id=application_id,
        trigger_rule="all_done",
    )

    # Update Glue Data Catalog
    update_catalog = GlueCrawlerOperator(
        task_id="update_glue_catalog",
        aws_conn_id=AWS_CONN_ID,
        config={
            "Name": "nyc-taxi-historical-crawler",
            "Role": "GlueCrawlerRole",
            "DatabaseName": GLUE_DATABASE,
            "Targets": {
                "S3Targets": [
                    {
                        "Path": f"s3://{S3_BUCKET}/processed/yellow/"
                    },
                    {
                        "Path": f"s3://{S3_BUCKET}/processed/green/"
                    },
                ]
            },
        },
    )

    # Task dependencies
    upload_tasks >> create_spark_app
    upload_tasks >> spark_configs

    create_spark_app >> spark_configs

    spark_configs >> spark_tasks

    spark_tasks >> stop_spark_app
    stop_spark_app >> delete_spark_app

    spark_tasks >> update_catalog
    delete_spark_app >> update_catalog
