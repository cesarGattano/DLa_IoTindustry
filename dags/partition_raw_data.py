"""
Airflow DAG: partition raw data and standardize them

This DAG runs manually and include the following tasks:
1. download the raw data from the MinIO bucket raw,
2. standardize the raw data:
    * Create a uuid column as the primary key,
    * convert timestamp column into datetime [s],
    * rename the columns (lower case),
    * convert column label to isAnomaly (bool), and
    * add colume production_line (strEnum {A, B, C, D, E})
3. partition the table by year and month
4. upload the partitioned data back to the MinIO bucket staged

Key features:
- Documentation for tasks and DAG
- 5 parallel tasks for standardization, 1 task for union and partitioning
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
import uuid


class ProductionLine(StrEnum):
    A = "A"
    B = "B"
    C = "C"
    D = "D"
    E = "E"


@dag(
    dag_id="normalize_and_partition_raw_data",
    schedule=None,
    start_date=pendulum.datetime(2026, 6, 1, tz="UTC"),
    catchup=False,
    tags=["minio", "partition", "normalize"],
)
def normalize_and_partition_raw_data():
    """
    This DAG runs manually and include the following tasks:
    1. download the raw data from the MinIO bucket raw,
    2. standardize the raw data:
        * convert timestamp column into datetime [s],
        * rename the columns (lower case),
        * convert column label to isAnomaly (bool), and
        * add colume production_line (strEnum {A, B, C, D, E})
    3. partition the table by year and month
    4. upload the partitioned data back to the MinIO bucket staged
    """

    # Set-up DAG environment
    # ----------------------
    dotenv.load_dotenv()
    BUCKET_NAME_RAW = os.environ["BUCKET_NAME_RAW"]
    BUCKET_NAME_STAGING = os.environ["BUCKET_NAME_STAGING"]

    # Set-up a session as data engineer
    data_engineer_session = Session(
        aws_access_key_id=os.environ["MINIO_DATAING_USER"],
        aws_secret_access_key=os.environ["MINIO_DATAING_PASSWORD"],
    )

    # Start the S3 client
    s3 = data_engineer_session.resource("s3", endpoint_url="http://minio:9000")

    # First task callable (parallelizable on file_name)
    # -------------------------------------------------
    def download_raw_file_and_transform(file_name: str):
        """
        Downloads a file from a specified bucket in MinIO.

        Args:
            file_name (str): The name of the file to download from the bucket.

        Raises:
            s3.meta.client.exceptions.NoSuchKey: If the file does not exist in the bucket.
            Exception: For any other errors that occur during the download process.
        """

        # Download the file from MinIO as a dataframe
        obj = s3.Bucket(BUCKET_NAME_RAW).Object(file_name).get()
        df = pd.read_csv(io.StringIO(obj["Body"].read().decode("utf-8")))

        # Create a universal unique identifier column as the primary key
        df["uuid"] = [uuid.uuid4().hex for _ in range(len(df))]
        df.set_index("uuid", inplace=True)

        # Lower case the column names
        df.columns = [col.lower() for col in df.columns]

        # Convert timestamp column into datetime [s]
        df["timestamp"] = pd.to_datetime(
            df["timestamp"], format="%Y-%m-%d %H:%M:%S"
        ).astype("datetime64[s]")

        # Add constraint to ensure timestamp column contains unique values
        if not df["timestamp"].is_unique:
            raise ValueError(
                f"Timestamp column contains duplicate values in file {file_name}"
            )

        # Add column production_line (strEnum {A, B, C, D, E})
        production_line = ProductionLine(file_name.split("/")[1][-1])
        df["production_line"] = production_line

        # Check that the production_line column is valid
        if df["production_line"].isnull().any():
            raise ValueError(
                f"Production line column contains null values in file {file_name}"
            )
        if not df["production_line"].isin(ProductionLine.__members__.values()).all():
            raise ValueError(
                f"Invalid production line value in file {file_name}: {df['production_line'].unique()}"
            )

        # Add constraint to ensure temperature and pressure columns are valid
        if df["temperature"].isnull().any():
            raise ValueError(
                f"Temperature column contains null values in file {file_name}"
            )
        if df["pressure"].isnull().any():
            raise ValueError(
                f"Pressure column contains null values in file {file_name}"
            )
        if (df["temperature"] < 0).any():
            raise ValueError(
                f"Temperature column contains negative values in file {file_name}"
            )
        if (df["pressure"] < 0).any():
            raise ValueError(
                f"Pressure column contains negative values in file {file_name}"
            )

        # Convert column label to isAnomaly (bool)
        df["isanomaly"] = df["label"].astype(bool)
        df.drop(columns=["label"], inplace=True)

        # Add constraint to ensure that isAnomaly column is not null
        if df["isanomaly"].isnull().any():
            raise ValueError(
                f"isAnomaly column contains null values in file {file_name}"
            )

        # Add optional elapsed_time column if not present
        if "elapsed_time" not in df.columns:
            df["elapsed_time"] = pd.NA
        else:
            # Add constraint to ensure that elapsed_time is valid
            if df["elapsed_time"].isnull().any():
                raise ValueError(
                    f"Elapsed time column contains null values in file {file_name}"
                )
            if (df["elapsed_time"] < 0).any():
                raise ValueError(
                    f"Elapsed time column contains negative values in file {file_name}"
                )

        # Upload dataframe as temporary file to MinIO
        s3.Bucket(BUCKET_NAME_RAW).put_object(
            Key="tmp/"
            + "transformed_"
            + file_name.split("/")[-1].split(".")[0]
            + ".parquet",
            Body=io.BytesIO(df.to_parquet(index=True)),
        )

        return f"Processed raw file {file_name}"

    # Second task callable
    # --------------------
    def union_raw_transformed_partition_and_stage():
        """
        This function reads the transformed files from the temporary location in MinIO,
        concatenates them into a single DataFrame, partitions the data by year and month,
        and uploads the partitioned data back to the MinIO bucket.
        """
        # List all transformed files in the temporary location
        bucket = s3.Bucket(BUCKET_NAME_RAW)
        transformed_files = [obj.key for obj in bucket.objects.filter(Prefix="tmp/")]

        # Read and concatenate all transformed files into a single DataFrame
        df_list = []
        for file in transformed_files:
            obj = bucket.Object(file).get()
            df = pd.read_parquet(io.BytesIO(obj["Body"].read()))
            df_list.append(df)
        combined_df = pd.concat(df_list)

        # Partition the data by year and month
        combined_df["year"] = combined_df["timestamp"].dt.year
        combined_df["month"] = combined_df["timestamp"].dt.month

        # Upload partitioned data back to MinIO
        for (year, month), group in combined_df.groupby(["year", "month"]):
            partition_path = (
                f"production/year={year}/month={month}/staged_IoT_industry.parquet"
            )
            s3.Bucket(BUCKET_NAME_STAGING).put_object(
                Key=partition_path,
                Body=io.BytesIO(group.to_parquet(index=True)),
            )

        # Clean up temporary files
        for file in transformed_files:
            s3.Object(BUCKET_NAME_RAW, file).delete()

        return "Partition raw data by year and month"

    # Define the tasks in the DAG
    # ---------------------------
    union_partition_stage = PythonOperator(
        task_id="partition_and_stage",
        python_callable=union_raw_transformed_partition_and_stage,
    )

    for file_name in [
        "production_lines/lineA/LineA_Stable_10K.csv",
        "production_lines/lineB/LineB_Flux.csv",
        "production_lines/lineC/LineC_Turbulent.csv",
        "production_lines/lineD/LineD_SpikeControl.csv",
        "production_lines/lineE/LineE_SmoothRun.csv",
    ]:
        download_transform = PythonOperator(
            task_id=f"transform_{file_name.split('/')[-1].split('.')[0]}",
            python_callable=download_raw_file_and_transform,
            op_kwargs={"file_name": file_name},
        )

        download_transform >> union_partition_stage


normalize_and_partition_raw_data()
