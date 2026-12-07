import argparse
from datetime import date

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, year, month, unix_timestamp

START_DATE = "2021-01-01"


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True)
    return parser.parse_args()


def main():
    args = parse_args()

    spark = (
        SparkSession.builder
        .appName(f"Yellow-Taxi-Transformation-{args.dataset}")
        .getOrCreate()
    )

    # Read only this month's raw Yellow Taxi file
    df = spark.read.parquet(args.input)

    # Standardize column names
    df = (
        df
        .withColumnRenamed("tpep_pickup_datetime", "pickup_datetime")
        .withColumnRenamed("tpep_dropoff_datetime", "dropoff_datetime")
    )

    # Remove invalid records
    df = df.filter(
        col("pickup_datetime").isNotNull()
        & col("dropoff_datetime").isNotNull()
        & (col("trip_distance") > 0)
        & (col("total_amount") > 0)
    )

    # Keep records from January 2021 up to the ingestion date
    df = df.filter(
        (col("pickup_datetime") >= START_DATE)
        & (col("pickup_datetime") < date.today().isoformat())
    )

    # Trip duration in minutes
    df = df.withColumn(
        "trip_duration_minutes",
        (unix_timestamp("dropoff_datetime") - unix_timestamp("pickup_datetime")) / 60,
    )

    # Remove unreasonable durations
    df = df.filter(
        (col("trip_duration_minutes") > 0) & (col("trip_duration_minutes") <= 1440)
    )

    # Temporal columns (kept as data columns; the output path already
    # carries year=/month= partitioning)
    df = (
        df
        .withColumn("pickup_year", year("pickup_datetime"))
        .withColumn("pickup_month", month("pickup_datetime"))
    )

    # Overwrite only this month's prefix, so reruns are idempotent
    df.write.mode("overwrite").parquet(args.output)

    print(f"Yellow Taxi transformation completed for {args.dataset}.")

    spark.stop()


if __name__ == "__main__":
    main()