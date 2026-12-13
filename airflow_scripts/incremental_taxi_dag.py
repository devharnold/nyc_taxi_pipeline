import os
import sys
from datetime import timedelta
from pathlib import Path

import pendulum

from airflow.sdk import DAG, task
from airflow.providers.amazon.aws.transfers.local_to_s3 import LocalFilesystemToS3Operator
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.emr import (
    EmrServerlessCreateApplicationOperator,
    #EmrServerlessStartApplicationOperator,
    EmrServerlessStartJobOperator,
    EmrServerlessStopApplicationOperator,
    EmrServerlessDeleteApplicationOperator,
)

#sys.path.insert(0, "/opt/airflow/nyc_trip_data_pipeline")
#PROJECT_ROOT = str(Path(__file__).resolve().parent)
#
#if PROJECT_ROOT not in sys.path:
#    sys.path.insert(0, PROJECT_ROOT)

import sys
sys.path.insert(0, "/opt/airflow/nyc_taxi_pipeline")

from src.fetch_data import (
    get_recent_available_datasets,
    get_dataset_config,
    extract_data,
)

# Configuration
AWS_CONN_ID = os.getenv("AWS_CONN_ID")
S3_TARGET_PATH = os.getenv("S3_TARGET_PATH")
GLUE_DATABASE = os.getenv("NYC_TAXI_GLUE_DATABASE")
EMR_EXECUTION_ROLE_ARN = os.getenv("EMR_EXECUTION_ROLE_ARN")
EMR_LOGS_BUCKET = os.getenv("EMR_LOGS")
S3_BUCKET = os.getenv("S3_BUCKET")
EMR_RELEASE_LABEL = "emr-6.7.0"
EMR_APPLICATION_NAME = os.getenv("EMR_APPLICATION_NAME")

LOOKBACK_MONTHS = 6
localtz = pendulum.timezone("Africa/Nairobi")

SPARK_SCRIPTS = {
    "yellow": "transform_yellow_data.py",
    "green": "transform_green_data.py",
}


def validate_config():
    """Runs inside a task, so a missing variable fails one task instead of
    breaking DAG parsing for the whole Airflow instance."""
    required_configs = {
        "AWS_CONN_ID": AWS_CONN_ID,
        "S3_BUCKET": S3_BUCKET,
        "S3_TARGET_PATH": S3_TARGET_PATH,
        "NYC_TAXI_GLUE_DATABASE": GLUE_DATABASE,
        "EMR_EXECUTION_ROLE_ARN": EMR_EXECUTION_ROLE_ARN,
        "EMR_LOGS": EMR_LOGS_BUCKET,
        "EMR_APPLICATION_NAME": EMR_APPLICATION_NAME,
    }

    for name, value in required_configs.items():
        if not value:
            raise ValueError(f"{name} is not configured")

    if not S3_TARGET_PATH.startswith("s3://"):
        raise ValueError("S3_TARGET_PATH must be a valid S3 URI")

    target_bucket, _, target_prefix = S3_TARGET_PATH[5:].partition("/")

    if target_bucket != S3_BUCKET:
        raise ValueError(
            f"S3_TARGET_PATH bucket '{target_bucket}' "
            f"does not match S3_BUCKET '{S3_BUCKET}'"
        )

    if not target_prefix.strip("/"):
        raise ValueError(
            "S3_TARGET_PATH must include a prefix after the bucket "
            "(e.g. s3://bucket/processed)"
        )


def get_monitoring_config():
    return {
        "monitoringConfiguration": {
            "s3MonitoringConfiguration": {
                "logUri": f"s3://{EMR_LOGS_BUCKET.strip('/')}/logs/"
            }
        }
    }


# S3 helpers
def get_raw_s3_key(dataset: str) -> str:
    return get_dataset_config(dataset)["s3_key"].lstrip("/")


def get_raw_s3_uri(dataset: str) -> str:
    return f"s3://{S3_BUCKET}/{get_raw_s3_key(dataset)}"


def get_processed_s3_key(dataset: str) -> str:
    config = get_dataset_config(dataset)
    base_prefix = S3_TARGET_PATH[5:].partition("/")[2].strip("/")
    return (
        f"{base_prefix}/"
        f"{config['taxi_type']}/"
        f"year={config['year']}/"
        f"month={config['month']:02d}/"
    )


def get_processed_s3_uri(dataset: str) -> str:
    return f"s3://{S3_BUCKET}/{get_processed_s3_key(dataset)}"


def get_spark_entry_point(dataset: str) -> str:
    taxi_type = get_dataset_config(dataset)["taxi_type"]
    script = SPARK_SCRIPTS.get(taxi_type)

    if not script:
        raise ValueError(f"No Spark script configured for {taxi_type}")

    return f"s3://{S3_BUCKET}/spark_scripts/{script}"


with DAG(
    dag_id="incremental_taxi_trip_ingestion",
    start_date=pendulum.datetime(2026, 1, 1, tz=localtz),
    schedule="@monthly",
    catchup=False,
    default_args={
        "owner": "taxi_trip_data",
        "retries": 3,
        "retry_delay": timedelta(minutes=3),
    },
    tags=["nyc_taxi", "incremental", "s3", "emr_serverless", "glue"],
) as dag:

    # 1. Discover recently published datasets
    @task
    def get_available_datasets():
        validate_config()

        datasets = get_recent_available_datasets(lookback_months=LOOKBACK_MONTHS)
        print(f"Available datasets: {len(datasets)}")
        return datasets

    # 2. Datasets missing from raw S3
    @task
    def get_pending_raw_datasets(datasets: list):
        s3_hook = S3Hook(aws_conn_id=AWS_CONN_ID)

        pending = [
            dataset
            for dataset in datasets
            if not s3_hook.check_for_key(
                key=get_raw_s3_key(dataset),
                bucket_name=S3_BUCKET,
            )
        ]

        print(f"Datasets pending raw ingestion: {len(pending)}")
        return pending

    # 3. Datasets missing processed output. Based on the processed
    #    _SUCCESS marker, so a failed Spark run is retried on the next run
    #    even though its raw file already exists.
    @task
    def get_pending_spark_datasets(datasets: list):
        s3_hook = S3Hook(aws_conn_id=AWS_CONN_ID)

        pending = [
            dataset
            for dataset in datasets
            if not s3_hook.check_for_key(
                key=f"{get_processed_s3_key(dataset)}_SUCCESS",
                bucket_name=S3_BUCKET,
            )
        ]

        print(f"Datasets pending Spark processing: {len(pending)}")
        return pending

    # 4. Download one dataset
    @task
    def extract_dataset(dataset: str):
        local_file = extract_data(dataset)

        print(f"Downloaded dataset: {dataset}")
        print(f"Local file: {local_file}")

        return {
            "filename": str(local_file),
            "dest_key": get_raw_s3_key(dataset),
        }

    # 5. EMR Serverless application
    create_spark_app = EmrServerlessCreateApplicationOperator(
        task_id="create_spark_application",
        aws_conn_id=AWS_CONN_ID,
        job_type="SPARK",
        release_label=EMR_RELEASE_LABEL,
        config={"name": EMR_APPLICATION_NAME},
        # Retrying a create can leave orphaned applications behind.
        retries=0,
    )

    application_id = create_spark_app.output

    #start_spark_app = EmrServerlessStartApplicationOperator(
    #    task_id="start_spark_application",
    #    aws_conn_id=AWS_CONN_ID,
    #    application_id=application_id,
    #    wait_for_completion=True,
    #)

    # 6. Spark job configs
    @task(trigger_rule="none_failed")
    def build_spark_configs(datasets: list, emr_application_id: str) -> list:
        s3_hook = S3Hook(aws_conn_id=AWS_CONN_ID)
        configs = []

        for dataset in datasets:
            # Never submit Spark if the raw file is missing.
            if not s3_hook.check_for_key(
                key=get_raw_s3_key(dataset),
                bucket_name=S3_BUCKET,
            ):
                raise ValueError(f"Raw dataset is missing from S3: {dataset}")

            input_uri = get_raw_s3_uri(dataset)
            output_uri = get_processed_s3_uri(dataset)
            entry_point = get_spark_entry_point(dataset)

            configs.append(
                {
                    "application_id": emr_application_id,
                    "execution_role_arn": EMR_EXECUTION_ROLE_ARN,
                    "name": f"nyc-taxi-{dataset}",
                    "job_driver": {
                        "sparkSubmit": {
                            "entryPoint": entry_point,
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
                                "--conf spark.executor.memory=4g "
                                "--conf spark.driver.cores=1 "
                                "--conf spark.driver.memory=4g "
                                "--conf spark.executor.instances=1"
                            ),
                        }
                    },
                    "configuration_overrides": get_monitoring_config(),
                    "wait_for_completion": True,
                }
            )

            print(f"Dataset: {dataset} | Input: {input_uri} | Output: {output_uri}")

        print(f"Spark jobs to submit: {len(configs)}")
        return configs

    # 7. Cleanup
    stop_spark_app = EmrServerlessStopApplicationOperator(
        task_id="stop_spark_application",
        aws_conn_id=AWS_CONN_ID,
        application_id=application_id,
        trigger_rule="all_done",
        wait_for_completion=True,
    )

    delete_spark_app = EmrServerlessDeleteApplicationOperator(
        task_id="delete_spark_application",
        aws_conn_id=AWS_CONN_ID,
        application_id=application_id,
        trigger_rule="all_done",
    )

    # 8. Glue Data Catalog
    update_catalog = GlueCrawlerOperator(
        task_id="update_glue_catalog",
        aws_conn_id=AWS_CONN_ID,
        config={
            "Name": "nyc-taxi-data-crawler",
            "Role": "GlueCrawlerRole",
            "DatabaseName": GLUE_DATABASE,
            "Targets": {
                "S3Targets": [
                    {"Path": f"{S3_TARGET_PATH.rstrip('/')}/yellow/"},
                    {"Path": f"{S3_TARGET_PATH.rstrip('/')}/green/"},
                ]
            },
        },
        pool="glue_catalog_pool",
        trigger_rule="none_failed",
    )

    # 9. Wire the pipeline
    available_datasets = get_available_datasets()
    raw_datasets = get_pending_raw_datasets(available_datasets)
    spark_datasets = get_pending_spark_datasets(available_datasets)

    extracted_files = extract_dataset.expand(dataset=raw_datasets)

    upload_tasks = LocalFilesystemToS3Operator.partial(
        task_id="upload_taxi_data_to_s3",
        aws_conn_id=AWS_CONN_ID,
        dest_bucket=S3_BUCKET,
        replace=False,
    ).expand_kwargs(extracted_files)

    spark_configs = build_spark_configs(spark_datasets, application_id)

    # Config building waits for raw uploads and for EMR to be started.
    upload_tasks >> spark_configs
    create_spark_app >> spark_configs

    spark_tasks = EmrServerlessStartJobOperator.partial(
        task_id="spark_transform_new_data",
        aws_conn_id=AWS_CONN_ID,
        retries=2,
        retry_delay=timedelta(minutes=5),
    ).expand_kwargs(spark_configs)

    # Cleanup runs whether Spark succeeds or fails.
    spark_tasks >> stop_spark_app >> delete_spark_app

    # Catalog refresh only after Spark finished without failures.
    spark_tasks >> update_catalog