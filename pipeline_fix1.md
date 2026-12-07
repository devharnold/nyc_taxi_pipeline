# NYC Taxi Pipeline: Root Causes and Changes

Scope: `historical_taxi_trip_ingestion` DAG, `incremental_taxi_trip_ingestion` DAG, and the Yellow/Green Spark transformation scripts.

## 1. Symptom

After the first historical run failed in `run_spark_jobs` (bad EMR execution role ARN) and the ARN was corrected, re-running the DAG showed all upstream tasks green but `run_spark_jobs` marked **skipped**.

## 2. Root causes

### RC1: Spark work was selected by raw-file existence
`get_pending_datasets` returned datasets whose **raw** file was missing from S3, and the same list drove both the download and the Spark stage.

- Run 1 uploaded all raw files, then Spark failed.
- Run 2 found every raw file present, so the pending list was `[]`.
- `build_spark_configs([])` returned `[]`, and a dynamically mapped task with zero inputs is **skipped** by Airflow.

The pipeline had no way to express "raw exists but processed output does not." A failed Spark run could never be retried by re-running the DAG. The incremental DAG had the same flaw.

### RC2: Spark scripts ignored the arguments the DAG passed
The DAG passes `--dataset`, `--input`, `--output` per month. Both scripts:

- ignored those arguments;
- read the whole `raw/<type>/` prefix and overwrote the whole `processed/<type>/` prefix on every job (N jobs each rewriting everything);
- wrote with `partitionBy("pickup_year", "pickup_month")`, producing `processed/<type>/pickup_year=.../`, not the `year=/month=` layout the DAG expects.

As a result no per-month `_SUCCESS` marker could exist, so any "already processed" check keyed on it could never work.

### RC3: Cleanup and catalog tasks broke when upstream was skipped (incremental DAG)
- `create_spark_application` was downstream of `upload_taxi_data_to_s3`. If nothing needed uploading, create was skipped, and stop/delete (`all_done`) ran with no application ID and errored.
- `build_spark_configs` used the default `all_success` rule, so skipped uploads skipped it too.
- `update_glue_catalog` required both Spark and delete to succeed with `all_success`, so a no-op run skipped it.

### RC4: Duplicate and invalid DAG definitions (historical DAG, original file)
- `run_spark_jobs` was defined twice (duplicate `task_id`).
- The first definition called `.expand_kwargs(configs)` where `configs` was undefined.
- Dependency statements were duplicated.

### RC5: Smaller issues
- Config validation ran at import time in the incremental DAG, so a missing environment variable broke DAG parsing instance-wide. The error text also referenced a nonexistent `NYC_TAXI_BUCKET`.
- `EMR_APPLICATION_NAME` and `AWS_CONN_ID` were not validated.
- A `S3_TARGET_PATH` with no prefix (`s3://bucket`) raised `IndexError` in key helpers.
- Output and crawler paths were hardcoded to `processed/` in the incremental DAG, while the historical DAG derived them from `S3_TARGET_PATH`.
- `create_spark_application` inherited `retries=3`; a retried create can leave orphaned EMR applications.
- The Spark upload command in the script comments (`scripts/transform_yellow.py`) does not match the path the DAG reads (`spark_scripts/transform_yellow_data.py`).

## 3. Changes

### `historical_taxi_trip_ingestion.py`
| Change | Fixes |
|---|---|
| Split pending logic into `get_pending_raw_datasets` (raw missing) and `get_pending_spark_datasets` (processed `_SUCCESS` missing) | RC1 |
| `build_spark_configs` uses `trigger_rule="none_failed"` and raises if a raw file is missing | RC1, RC3 |
| Single `run_spark_jobs` definition, built after `spark_configs`, with `retries=2`, `retry_delay=5m` | RC4 |
| Consolidated dependencies: `upload >> configs`, `start_app >> configs`, `jobs >> stop >> delete`, `jobs >> catalog` | RC4 |
| Explicit `EmrServerlessStartApplicationOperator`; stop uses `wait_for_completion=True` | RC3 |
| `update_glue_catalog` uses `trigger_rule="none_failed"` | RC3 |
| `create_spark_application` has `retries=0` | RC5 |
| `validate_config` now checks the target prefix is non-empty; key helpers use `partition()` | RC5 |

### `incremental_taxi_trip_ingestion.py`
| Change | Fixes |
|---|---|
| Same raw/processed pending split | RC1 |
| Create/start EMR application made independent of the upload tasks | RC3 |
| `build_spark_configs` uses `none_failed`, checks raw file exists, depends on `start_spark_application` | RC3 |
| `update_glue_catalog` depends on Spark only, `none_failed`; delete no longer gates it | RC3 |
| Validation moved from import time into the first task; adds `AWS_CONN_ID` and `EMR_APPLICATION_NAME`; fixed error text | RC5 |
| Processed paths and crawler targets derived from `S3_TARGET_PATH` | RC5 |
| `retries=0` on create; Spark job retries 2 with 5m delay | RC5 |

### `transform_yellow_data.py`, `transform_green_data.py`
| Change | Fixes |
|---|---|
| Parse `--dataset`, `--input`, `--output` with `argparse` | RC2 |
| Read only the single month file in `--input` | RC2 |
| Write to `--output` with `mode("overwrite")`, no `partitionBy` (path already carries `year=/month=`); `pickup_year`/`pickup_month` kept as data columns | RC2 |

Transformation logic (column renames, validity filters, date window, duration filter) is unchanged.

## 4. Behaviour after the change

- Re-running after a Spark failure reprocesses only months lacking `processed/<type>/year=YYYY/month=MM/_SUCCESS`.
- When every month is already processed, `run_spark_jobs` is **expected to be skipped** (zero mapped inputs). Stop, delete and the Glue crawler still run.
- To force reprocessing of a month, delete its processed prefix and trigger the DAG.

## 5. Deployment notes

1. Upload both scripts to `s3://<S3_BUCKET>/spark_scripts/` (not `scripts/`).
2. Remove old output written by the previous scripts (`processed/<type>/pickup_year=*`) so Glue does not catalog mixed layouts.
3. Confirm the Airflow pool `glue_catalog_pool` exists (used by the incremental DAG).
4. The two DAGs use different Glue crawler names over the same targets; avoid running them concurrently.
5. `S3_TARGET_PATH` must include a prefix, e.g. `s3://<bucket>/processed`.

## 6. Verification status

These changes have **not been executed** against Airflow or EMR Serverless. Suggested checks:

- `airflow dags list-import-errors` shows no errors for both DAGs.
- Trigger the historical DAG with one month pending; confirm `_SUCCESS` appears under `year=/month=`.
- Re-trigger; confirm `run_spark_jobs` is skipped and stop/delete/catalog succeed.
- Delete one month's processed prefix; re-trigger; confirm only that month runs.
- Trigger the incremental DAG with nothing pending; confirm no task errors.

## 7. Out of scope / open items

- `emr-6.7.0` is old; consider a current 7.x release label.
- Glue crawler name and role (`GlueCrawlerRole`) are hardcoded.
- All monthly Spark jobs are submitted in parallel; add `max_active_tis_per_dag` if EMR capacity limits are hit.
- Local files downloaded by `extract_dataset` are not cleaned up after upload.
- `src/fetch_data.py` was not reviewed; assumes `get_recent_available_datasets` returns names accepted by `get_dataset_config`.