"""
Airflow DAG: archive curated data after a certain age

This DAG runs manually and include the following tasks:
1. download the curated data from the MinIO bucket curated,
2. copy the dimension table production_lines to the bucket archive
3. copy the latest month of the dimension table time to the bucket archive
4. copy the latest month of the fact table to the bucket archive

Key features:
- Documentation for tasks and DAG
"""

import dotenv
from airflow.sdk import dag
from boto3.session import Session
import os
from airflow.providers.standard.operators.python import PythonOperator
import pendulum

import pandas as pd
import io
from enum import StrEnum


class ProductionLine(StrEnum):
    A = "A"
    B = "B"
    C = "C"
    D = "D"
    E = "E"


@dag(
    dag_id="archive_curated_date_from_oldest_month",
    schedule=None,
    start_date=pendulum.datetime(2026, 6, 1, tz="UTC"),
    catchup=False,
    tags=["minio", "archive"],
)
def archive_curated_date_from_oldest_month():
    """
    This DAG runs manually and include the following tasks:
    1. download the staged data from the MinIO bucket staging,
    2. create the dimension tables (time and line)
    3. create the fact table
    4. upload the tables back to the MinIO nucket curated
    """

    # TODO: improve logic by archiving (Y,M) - 6M and not oldest month with a regular scheduling every month

    # Set-up DAG environment
    # ----------------------
    dotenv.load_dotenv()
    BUCKET_NAME_CURATED = os.environ["BUCKET_NAME_CURATED"]
    BUCKET_NAME_ARCHIVE = os.environ["BUCKET_NAME_ARCHIVE"]

    # Set-up a session as data engineer
    data_engineer_session = Session(
        aws_access_key_id=os.environ["MINIO_DATAING_USER"],
        aws_secret_access_key=os.environ["MINIO_DATAING_PASSWORD"],
    )

    # Start the S3 client
    s3 = data_engineer_session.resource("s3", endpoint_url="http://minio:9000")

    # First task callable
    # -------------------
    def archive_curated_time_dimension():
        """
        Download curated time dimension table for the latest month and
        store it in archive.
        """
        # List all objects in the curated bucket
        objects = s3.Bucket(BUCKET_NAME_CURATED).objects.all()

        # Filter objects to get only those associated to the time dimension table
        dim_time_objects = [
            obj for obj in objects if obj.key.startswith("production/dim/time")
        ]

        # Extract year and month from the object keys
        partitions = []
        for obj in dim_time_objects:
            parts = obj.key.split("/")
            if parts[3].split("=")[0] == "year":
                year = parts[3].split("=")[1]
            else:
                continue
            if parts[4].split("=")[0] == "month":
                month = parts[4].split("=")[1]
            else:
                continue
            partitions.append((int(year), int(month)))
            if len(partitions) == 0:
                raise KeyError(
                    f"No partition found in production/dim/time in bucket {BUCKET_NAME_CURATED}."
                )

        # Find the oldest partition
        oldest_partition = min(partitions)

        # Set the oldest partition as parameters
        params = {
            "year": oldest_partition[0],
            "month": oldest_partition[1],
        }

        # Download the file from MinIO as a dataframe
        try:
            obj = (
                s3.Bucket(BUCKET_NAME_CURATED)
                .Object(
                    f"production/dim/time/year={params["year"]}/month={params["month"]}/dim_time.parquet"
                )
                .get()
            )
        except s3.meta.client.exceptions.NoSuchKey:
            raise FileNotFoundError(
                f"Curated time dimension table file for {params['year']}-{params['month']} not found in bucket {BUCKET_NAME_CURATED}"
            )
        df = pd.read_parquet(io.BytesIO(obj["Body"].read()))

        # Upload to archive bucket
        s3.Bucket(BUCKET_NAME_ARCHIVE).put_object(
            Key=f"production/dim/time/year={params["year"]}/month={params["month"]}/dim_time.parquet",
            Body=io.BytesIO(df.to_parquet(index=True)),
        )

        return f"Archive time dimension for {params["year"]}-{params["month"]}"

    # Second task callable
    # --------------------
    def archive_curated_production_line_dimension():
        """
        Download curated production line dimension table
        and upload the new entries to the archive bucket.
        """
        # Download the file from MinIO as a dataframe
        try:
            obj = (
                s3.Bucket(BUCKET_NAME_CURATED)
                .Object(f"production/dim/production_line/dim_production_line.parquet")
                .get()
            )
        except s3.meta.client.exceptions.NoSuchKey:
            raise FileNotFoundError(
                f"Curated production line dimension table file not found in bucket {BUCKET_NAME_CURATED}"
            )
        line_df = pd.read_parquet(io.BytesIO(obj["Body"].read()))

        # Check if dim_production_line.parquet exists in curated bucket
        try:
            obj = (
                s3.Bucket(BUCKET_NAME_ARCHIVE)
                .Object("production/dim/production_line/dim_production_line.parquet")
                .get()
            )
            line_df_origin = pd.read_parquet(io.BytesIO(obj["Body"].read()))
        except:
            line_df_origin = None

        # Extract production_lines and create dimension table
        if line_df_origin is not None:
            # Merge both dataframes
            line_df = pd.concat([line_df, line_df_origin]).drop_duplicates()

        # Upload to curated bucket
        s3.Bucket(BUCKET_NAME_ARCHIVE).put_object(
            Key=f"production/dim/production_line/dim_production_line.parquet",
            Body=io.BytesIO(line_df.to_parquet(index=True)),
        )

        return f"Update production line dimension in archive"

    # Third task callable
    # -------------------
    def archive_curated_fact_table():
        """
        Download curated fact table for the latest month and
        store it in archive.
        """
        # List all objects in the curated bucket
        objects = s3.Bucket(BUCKET_NAME_CURATED).objects.all()

        # Filter objects to get only those associated to the time dimension table
        fact_objects = [obj for obj in objects if obj.key.startswith("production/fact")]

        # Extract year and month from the object keys
        partitions = []
        for obj in fact_objects:
            parts = obj.key.split("/")
            if parts[2].split("=")[0] == "year":
                year = parts[2].split("=")[1]
            else:
                continue
            if parts[3].split("=")[0] == "month":
                month = parts[3].split("=")[1]
            else:
                continue
            partitions.append((int(year), int(month)))
            if len(partitions) == 0:
                raise KeyError(
                    f"No partition found in production/fact in bucket {BUCKET_NAME_CURATED}."
                )

        # Find the oldest partition
        oldest_partition = min(partitions)

        # Set the oldest partition as parameters
        params = {
            "year": oldest_partition[0],
            "month": oldest_partition[1],
        }

        # Download the file from MinIO as a dataframe
        try:
            obj = (
                s3.Bucket(BUCKET_NAME_CURATED)
                .Object(
                    f"production/fact/year={params["year"]}/month={params["month"]}/fact_table.parquet"
                )
                .get()
            )
        except s3.meta.client.exceptions.NoSuchKey:
            raise FileNotFoundError(
                f"Curated fact table file for {params['year']}-{params['month']} not found in bucket {BUCKET_NAME_CURATED}"
            )
        df = pd.read_parquet(io.BytesIO(obj["Body"].read()))

        # Upload to archive bucket
        s3.Bucket(BUCKET_NAME_CURATED).put_object(
            Key=f"production/fact/year={params["year"]}/month={params["month"]}/fact_table.parquet",
            Body=io.BytesIO(df.to_parquet(index=True)),
        )

        return f"Archive fact table for {params["year"]}-{params["month"]}"

    archive_time_dimension = PythonOperator(
        task_id="archive_time_dimension",
        python_callable=archive_curated_time_dimension,
    )

    archive_production_line_dimension = PythonOperator(
        task_id="archive_production_line_dimension",
        python_callable=archive_curated_production_line_dimension,
    )

    archive_fact_table = PythonOperator(
        task_id="archive_fact_table",
        python_callable=archive_curated_fact_table,
    )

    archive_time_dimension >> archive_production_line_dimension >> archive_fact_table


archive_curated_date_from_oldest_month()
