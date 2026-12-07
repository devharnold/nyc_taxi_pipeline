
import os
import sys
from pathlib import Path
from datetime import timedelta

import pendulum

from airflow.sdk import DAG, task
from airflow.providers.amazon.aws.transfers.local_to_s3 import (
    LocalFilesystemToS3Operator,
)
from airflow.providers.amazon.aws.operators.glue_crawler import (
    GlueCrawlerOperator,
)
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.emr import (
    EmrServerlessCreateApplicationOperator,
    EmrServerlessStartApplicationOperator,
    EmrServerlessStartJobOperator,
    EmrServerlessStopApplicationOperator,
    EmrServerlessDeleteApplicationOperator,
)

# Resolve the project root relative to this DAG file.
PROJECT_ROOT = str(Path(__file__).resolve().parents[1])

if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from src.fetch_data import (
    generate_dataset_names,
    get_dataset_config,
    extract_data,
)


# --------------------------------------------------
# Configuration
# --------------------------------------------------

AWS_CONN_ID = os.getenv("AWS_CONN_ID")

GLUE_DATABASE = os.getenv("NYC_TAXI_GLUE_DATABASE")
EMR_EXECUTION_ROLE_ARN = os.getenv("EMR_EXECUTION_ROLE_ARN")
EMR_LOGS_BUCKET = os.getenv("EMR_LOGS")

S3_BUCKET = os.getenv("S3_BUCKET")
S3_TARGET_PATH = os.getenv("S3_TARGET_PATH")

EMR_RELEASE_LABEL = "emr-6.7.0"
EMR_APPLICATION_NAME = os.getenv("EMR_APPLICATION_NAME")

START_YEAR = 2021
END_YEAR = 2026
END_MONTH = 9

SPARK_SCRIPTS = {
    "yellow": "transform_yellow_data.py",
    "green": "transform_green_data.py",
}

# Validation
def validate_config():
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

    target_bucket = S3_TARGET_PATH[5:].split("/", 1)[0]

    if target_bucket != S3_BUCKET:
        raise ValueError(
            f"S3_TARGET_PATH bucket '{target_bucket}' "
            f"does not match S3_BUCKET '{S3_BUCKET}'"
        )



# S3 Helpers
def get_raw_s3_key(dataset: str) -> str:
    return get_dataset_config(dataset)["s3_key"].lstrip("/")

def get_raw_s3_uri(dataset: str) -> str:
    return f"s3://{S3_BUCKET}/{get_raw_s3_key(dataset)}"

def get_processed_s3_key(dataset: str) -> str:
    config = get_dataset_config(dataset)
    base_prefix = S3_TARGET_PATH[5:].split("/", 1)[1].rstrip("/")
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


def get_monitoring_config():
    return {
        "monitoringConfiguration": {
            "s3MonitoringConfiguration": {
                "logUri": (
                    f"s3://{EMR_LOGS_BUCKET.strip('/')}/logs/"
                )
            }
        }
    }


# DAG
with DAG(
    dag_id="historical_taxi_trip_ingestion",
    start_date=pendulum.datetime(
        2021, 1, 1, tz="Africa/Nairobi"
    ),
    schedule=None,
    catchup=False,
    default_args={
        "owner": "taxi_trip_data",
        "retries": 3,
        "retry_delay": timedelta(minutes=3),
    },
    tags=[
        "nyc-taxi",
        "historical",
        "spark",
        "emr-serverless",
        "glue",
    ],
) as dag:
    # 1. Generate all historical datasets
    @task
    def get_historical_datasets():
        validate_config()

        datasets = generate_dataset_names(
            start_year=START_YEAR,
            end_year=END_YEAR,
            end_month=END_MONTH,
        )

        print(f"Total historical datasets: {len(datasets)}")

        return datasets

    # 2. Find datasets missing from raw S3
    @task
    def get_pending_raw_datasets(datasets: list):
        s3_hook = S3Hook(aws_conn_id=AWS_CONN_ID)

        pending = []

        for dataset in datasets:
            raw_key = get_raw_s3_key(dataset)

            if not s3_hook.check_for_key(
                key=raw_key,
                bucket_name=S3_BUCKET,
            ):
                pending.append(dataset)

        print(f"Datasets requiring raw ingestion: {len(pending)}")

        return pending

    # 3. Find datasets missing processed output
    @task
    def get_pending_spark_datasets(datasets: list):
        s3_hook = S3Hook(aws_conn_id=AWS_CONN_ID)

        pending = []

        for dataset in datasets:
            output_prefix = get_processed_s3_key(dataset)
            success_key = f"{output_prefix}_SUCCESS"
            if not s3_hook.check_for_key(
                key=success_key,
                bucket_name=S3_BUCKET,
            ):
                pending.append(dataset)

        print(f"Datasets requiring Spark processing: {len(pending)}")

        return pending

    # 4. Download missing raw datasets
    @task
    def extract_dataset(dataset: str):
        filename = extract_data(dataset)

        print(f"Downloaded dataset: {dataset}")
        print(f"Local file: {filename}")

        return {
            "filename": str(filename),
            "dest_key": get_raw_s3_key(dataset),
        }

    # 5. Create EMR Serverless application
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

    start_spark_app = EmrServerlessStartApplicationOperator(
        task_id="start_spark_application",
        aws_conn_id=AWS_CONN_ID,
        application_id=application_id,
        wait_for_completion=True,
    )

    # 6. Build Spark job configurations
    @task(trigger_rule="none_failed")
    def build_spark_configs(datasets: list, application_id: str):
        s3_hook = S3Hook(aws_conn_id=AWS_CONN_ID)
        configs = []
        for dataset in datasets:
            # Never submit Spark if the raw file is missing.
            raw_key = get_raw_s3_key(dataset)
            if not s3_hook.check_for_key(
                key=raw_key,
                bucket_name=S3_BUCKET,
            ):
                raise ValueError(
                    f"Raw dataset is missing from S3: {dataset}"
                )

            input_uri = get_raw_s3_uri(dataset)
            output_uri = get_processed_s3_uri(dataset)

            configs.append(
                {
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
                }
            )

            print(
                f"Spark dataset: {dataset} | "
                f"Input: {input_uri} | "
                f"Output: {output_uri}"
            )

        print(f"Spark jobs to submit: {len(configs)}")

        return configs

    # 7. Submit dynamically mapped Spark jobs
    spark_tasks = EmrServerlessStartJobOperator.partial(
        task_id="run_spark_jobs",
        aws_conn_id=AWS_CONN_ID,
        retries=2,
        retry_delay=timedelta(minutes=5),
    ).expand_kwargs(configs)

    # 8. Stop and delete EMR application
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

    
    # 9. Update Glue Data Catalog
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
                        "Path": f"{S3_TARGET_PATH.rstrip('/')}/yellow/"
                    },
                    {
                        "Path": f"{S3_TARGET_PATH.rstrip('/')}/green/"
                    },
                ]
            },
        },
        trigger_rule="none_failed",
    )

    # 10. Connect the pipeline
    all_datasets = get_historical_datasets()
    raw_datasets = get_pending_raw_datasets(all_datasets)
    spark_datasets = get_pending_spark_datasets(all_datasets)
    # Download only missing raw datasets.
    extracted_files = extract_dataset.expand(dataset=raw_datasets)

    # Upload only missing raw datasets.
    upload_tasks = LocalFilesystemToS3Operator.partial(
        task_id="upload_raw_files",
        aws_conn_id=AWS_CONN_ID,
        dest_bucket=S3_BUCKET,
        replace=False,
    ).expand_kwargs(extracted_files)

    # Build Spark configurations for all unprocessed datasets.
    spark_configs = build_spark_configs(
        spark_datasets,
        application_id,
    )

    # Ensure raw uploads finish before Spark configuration proceeds.
    upload_tasks >> spark_configs

    # Ensure EMR application is started before Spark submission.
    start_spark_app >> spark_configs

    # Spark jobs depend on the generated configurations.
    spark_tasks

    # Cleanup after Spark jobs finish.
    spark_tasks >> stop_spark_app
    stop_spark_app >> delete_spark_app

    # Update Glue only after successful Spark processing.
    spark_tasks >> update_catalog

    # Spark must wait for both raw uploads and EMR startup.
    upload_tasks >> spark_configs
    start_spark_app >> spark_configs

    spark_tasks = EmrServerlessStartJobOperator.partial(
        task_id="run_spark_jobs",
        aws_conn_id=AWS_CONN_ID,
    ).expand_kwargs(spark_configs)

    spark_tasks >> stop_spark_app
    stop_spark_app >> delete_spark_app

    spark_tasks >> update_catalog
