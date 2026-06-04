"""
Airflow DAG: partition raw data and standardize them

This DAG runs manually and include the following tasks:
1. download the raw data from the MinIO bucket raw,
2. standardize the raw data:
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
from airflow.sdk import dag, task
from boto3.session import Session
import os
from airflow.providers.standard.operators.python import PythonOperator
import pendulum

import pandas as pd
import io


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

    dotenv.load_dotenv()
    BUCKET_NAME = os.environ["BUCKET_NAME_RAW"]

    # Set-up a session as data engineer
    data_engineer_session = Session(
        aws_access_key_id=os.environ["MINIO_DATAING_USER"],
        aws_secret_access_key=os.environ["MINIO_DATAING_PASSWORD"],
    )

    # Start the S3 client
    s3 = data_engineer_session.resource("s3", endpoint_url="http://minio:9000")

    def download_raw_file(file_name: str):
        """
        Downloads a file from a specified bucket in MinIO.

        Args:
            file_name (str): The name of the file to download from the bucket.

        Raises:
            s3.meta.client.exceptions.NoSuchKey: If the file does not exist in the bucket.
            Exception: For any other errors that occur during the download process.
        """

        # Download the file from MinIO
        obj = s3.Bucket(BUCKET_NAME).Object(file_name).get()
        df = pd.read_csv(io.StringIO(obj["Body"].read().decode("utf-8")))
        print(df)
        # with open(download_path, "wb") as f:
        #     f.write(obj["Body"].read())

    # def print_context(ds=None, **kwargs):
    #     """Print the Airflow context and ds variable from the context."""
    #     print("::group::All kwargs")
    #     print(kwargs)
    #     print("::endgroup::")
    #     print("::group::Context variable ds")
    #     print(ds)
    #     print("::endgroup::")
    #     return "Whatever you return gets printed in the logs"

    # run_this = PythonOperator(
    #     task_id="print_the_context", python_callable=print_context
    # )

    # # Generate 5 sleeping tasks, sleeping from 0.0 to 0.4 seconds respectively
    # def my_sleeping_function(random_base):
    #     """This is a function that will run within the DAG execution"""
    #     time.sleep(random_base)

    # for i in range(5):
    #     sleeping_task = PythonOperator(
    #         task_id=f"sleep_for_{i}",
    #         python_callable=my_sleeping_function,
    #         op_kwargs={"random_base": i / 10},
    #     )

    # run_this >> sleeping_task

    download = PythonOperator(
        task_id="download_raw_file",
        python_callable=download_raw_file,
        op_kwargs={"file_name": "production_lines/lineA/LineA_Stable_10K.csv"},
    )

    download


normalize_and_partition_raw_data()
