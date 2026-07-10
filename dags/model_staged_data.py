"""
Airflow DAG: model staged data in a star structure

This DAG runs manually and include the following tasks:
1. download the staged data from the MinIO bucket staging,
2. create the dimension tables (time and line)
3. create the fact table
4. upload the tables back to the MinIO nucket curated

Key features:
- Documentation for tasks and DAG
- 5 parallel tasks for standardization, 1 task for union and partitioning
"""

import dotenv
from airflow.sdk import dag, Param, get_current_context
from boto3.session import Session
import os
from airflow.providers.standard.operators.python import PythonOperator
import pendulum

import pandas as pd
import io
from enum import StrEnum
import uuid


class ProductionLine(StrEnum):
    A = "A"
    B = "B"
    C = "C"
    D = "D"
    E = "E"


@dag(
    dag_id="model_staged_data_for_analytics",
    schedule=None,
    start_date=pendulum.datetime(2026, 6, 1, tz="UTC"),
    catchup=False,
    tags=["minio", "model"],
    params={
        "year": Param(pendulum.today().year, type="integer", minimum=2020),
        "month": Param(pendulum.today().month, type="integer", minimum=1, maximum=12),
    },
)
def model_staged_data_for_analytics():
    """
    This DAG runs manually and include the following tasks:
    1. download the staged data from the MinIO bucket staging,
    2. create the dimension tables (time and line)
    3. create the fact table
    4. upload the tables back to the MinIO nucket curated
    """

    # Set-up DAG environment
    # ----------------------
    dotenv.load_dotenv()
    BUCKET_NAME_STAGING = os.environ["BUCKET_NAME_STAGING"]
    BUCKET_NAME_CURATED = os.environ["BUCKET_NAME_CURATED"]

    # Set-up a session as data engineer
    data_engineer_session = Session(
        aws_access_key_id=os.environ["MINIO_DATAING_USER"],
        aws_secret_access_key=os.environ["MINIO_DATAING_PASSWORD"],
    )

    # Start the S3 client
    s3 = data_engineer_session.resource("s3", endpoint_url="http://minio:9000")

    # First task callable
    # -------------------
    def download_staging_and_process_time_dimension():
        """
        Download staged data, extract timestamps to create a time dimension table,
        and upload the result to the curated bucket.
        """
        ctx = get_current_context()

        # Download the file from MinIO as a dataframe
        try:
            obj = (
                s3.Bucket(BUCKET_NAME_STAGING)
                .Object(
                    f"production/year={ctx["params"]["year"]}/month={ctx["params"]["month"]}/staged_IoT_industry.parquet"
                )
                .get()
            )
        except s3.meta.client.exceptions.NoSuchKey:
            raise FileNotFoundError(
                f"Staged file for {ctx['params']['year']}-{ctx['params']['month']} not found in bucket {BUCKET_NAME_STAGING}"
            )
        df = pd.read_parquet(io.BytesIO(obj["Body"].read()))

        # Extract timestamps and create dimension table
        timestamps = df["timestamp"]
        origin = pd.Series(pd.Timestamp(1970, 1, 1, 0, 0, 0), index=timestamps.index)
        time_df = pd.DataFrame(
            {
                "timestamp": timestamps,
                "year": timestamps.dt.year,
                "month": timestamps.dt.month,
                "day": timestamps.dt.day,
                "ordinalDay": (timestamps - origin).dt.days,
                "hour": timestamps.dt.hour,
                "minute": timestamps.dt.minute,
                "second": timestamps.dt.second,
                "ordinalTime": (timestamps - origin).dt.seconds,
            }
        )

        # Remove duplicates
        time_df = time_df.drop_duplicates().set_index("timestamp")

        # Check non-null values in the time dimension table
        if time_df.isnull().any().any():
            raise ValueError(
                f"Time dimension table contains null values for {ctx["params"]["year"]}-{ctx["params"]["month"]}"
            )

        # Check positive values in the time dimension table
        if (
            (
                time_df[
                    [
                        "year",
                        "month",
                        "day",
                        "ordinalDay",
                        "hour",
                        "minute",
                        "second",
                        "ordinalTime",
                    ]
                ]
                < 0
            )
            .any()
            .any()
        ):
            raise ValueError(
                f"Time dimension table contains negative values for {ctx["params"]["year"]}-{ctx["params"]["month"]}"
            )

        # Control type of each column using unsigned integers to save memory
        time_df = time_df.astype(
            {
                "year": "uint16",
                "month": "uint8",
                "day": "uint8",
                "ordinalDay": "uint32",
                "hour": "uint8",
                "minute": "uint8",
                "second": "uint8",
                "ordinalTime": "uint32",
            }
        )

        # Upload to curated bucket
        s3.Bucket(BUCKET_NAME_CURATED).put_object(
            Key=f"production/dim/time/year={ctx["params"]["year"]}/month={ctx["params"]["month"]}/dim_time.parquet",
            Body=io.BytesIO(time_df.to_parquet(index=True)),
        )

        return f"Processed time dimension for {ctx["params"]["year"]}-{ctx["params"]["month"]}"

    # Second task callable
    # --------------------
    def download_staging_and_process_line_dimension():
        """
        Download staged data, extract production_lines to create a production_line dimension table,
        and upload the result to the curated bucket.
        """
        ctx = get_current_context()

        # Download the file from MinIO as a dataframe
        try:
            obj = (
                s3.Bucket(BUCKET_NAME_STAGING)
                .Object(
                    f"production/year={ctx["params"]["year"]}/month={ctx["params"]["month"]}/staged_IoT_industry.parquet"
                )
                .get()
            )
        except s3.meta.client.exceptions.NoSuchKey:
            raise FileNotFoundError(
                f"Staged file for {ctx['params']['year']}-{ctx['params']['month']} not found in bucket {BUCKET_NAME_STAGING}"
            )
        df = pd.read_parquet(io.BytesIO(obj["Body"].read()))

        # Check if dim_production_line.parquet exists in curated bucket
        try:
            obj = (
                s3.Bucket(BUCKET_NAME_CURATED)
                .Object("production/dim/production_line/dim_production_line.parquet")
                .get()
            )
            line_df_origin = pd.read_parquet(io.BytesIO(obj["Body"].read()))
        except:
            line_df_origin = None

        # Extract production_lines and create dimension table
        production_lines = df["production_line"].unique()
        line_df = pd.DataFrame(
            {"production_line": production_lines},
        ).set_index("production_line")

        if line_df_origin is not None:
            # Merge both dataframes
            line_df = pd.concat([line_df, line_df_origin]).drop_duplicates()

        # Upload to curated bucket
        s3.Bucket(BUCKET_NAME_CURATED).put_object(
            Key=f"production/dim/production_line/dim_production_line.parquet",
            Body=io.BytesIO(line_df.to_parquet(index=True)),
        )

        return f"Update production line dimension for {ctx["params"]["year"]}-{ctx["params"]["month"]}"

    # Third task callable
    # -------------------
    def copy_staging_as_facts():
        """
        Copy the staging parquet file into the
        fact table parquet file of the bucket curated.
        """
        ctx = get_current_context()

        # Download the file from MinIO as a dataframe
        try:
            obj = (
                s3.Bucket(BUCKET_NAME_STAGING)
                .Object(
                    f"production/year={ctx["params"]["year"]}/month={ctx["params"]["month"]}/staged_IoT_industry.parquet"
                )
                .get()
            )
        except s3.meta.client.exceptions.NoSuchKey:
            raise FileNotFoundError(
                f"Staged file for {ctx['params']['year']}-{ctx['params']['month']} not found in bucket {BUCKET_NAME_STAGING}"
            )
        df = pd.read_parquet(io.BytesIO(obj["Body"].read()))

        # Check that the production_line column is valid
        if df["production_line"].isnull().any():
            raise ValueError(
                f"Production line column contains null values for {ctx["params"]["year"]}-{ctx["params"]["month"]}"
            )
        if not df["production_line"].isin(ProductionLine.__members__.values()).all():
            raise ValueError(
                f"Invalid production line value in file for {ctx["params"]["year"]}-{ctx["params"]["month"]}: {df['production_line'].unique()}"
            )

        # Add constraint to ensure temperature and pressure columns are valid
        if df["temperature"].isnull().any():
            raise ValueError(
                f"Temperature column contains null values for {ctx["params"]["year"]}-{ctx["params"]["month"]}"
            )
        if df["pressure"].isnull().any():
            raise ValueError(
                f"Pressure column contains null values for {ctx["params"]["year"]}-{ctx["params"]["month"]}"
            )
        if (df["temperature"] < 0).any():
            raise ValueError(
                f"Temperature column contains negative values for {ctx["params"]["year"]}-{ctx["params"]["month"]}"
            )
        if (df["pressure"] < 0).any():
            raise ValueError(
                f"Pressure column contains negative values for {ctx["params"]["year"]}-{ctx["params"]["month"]}"
            )

        # Add constraint to ensure that isAnomaly column is not null
        if df["isanomaly"].isnull().any():
            raise ValueError(
                f"isAnomaly column contains null values for {ctx["params"]["year"]}-{ctx["params"]["month"]}"
            )

        # Add constraint to ensure that for column elapsed_time, when value is not null must be positive
        if (df["elapsed_time"] < 0).any():
            raise ValueError(
                f"Elapsed time column contains negative values for {ctx["params"]["year"]}-{ctx["params"]["month"]}"
            )

        # Upload to curated bucket
        s3.Bucket(BUCKET_NAME_CURATED).put_object(
            Key=f"production/fact/year={ctx["params"]["year"]}/month={ctx["params"]["month"]}/fact_table.parquet",
            Body=io.BytesIO(df.to_parquet(index=True)),
        )

        return f"Copied fact table for {ctx["params"]["year"]}-{ctx["params"]["month"]}"

    process_time_dimension = PythonOperator(
        task_id="process_time_dimension",
        python_callable=download_staging_and_process_time_dimension,
    )

    update_production_line_dimension = PythonOperator(
        task_id="update_production_line_dimension",
        python_callable=download_staging_and_process_line_dimension,
    )

    copy_fact_table = PythonOperator(
        task_id="copy_fact_table",
        python_callable=copy_staging_as_facts,
    )

    process_time_dimension >> update_production_line_dimension >> copy_fact_table


model_staged_data_for_analytics()
