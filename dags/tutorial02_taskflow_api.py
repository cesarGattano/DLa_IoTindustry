"""
# Airflow DAG Tutorial
#
# This DAG demonstrates basic Airflow concepts including:
# TaskFlow API, DAG, task, multiple_outputs, JSON parsing, data pipeline, manual scheduling, UTC timezone, tags, documentation, data extraction, data transformation, data loading, total order value calculation
# - DAG definition with TaskFlow API
# - Task creation using @task decorator
# - Task dependencies through function calls
# - Task documentation
# - Manual scheduling (schedule=None)
#
# The DAG runs manually and includes three tasks to process order data:
# 1. extract: Parses a JSON string to extract order data
# 2. transform: Calculates the total order value from the extracted data
# 3. load: Prints the total order value to the console
#
# Key features:
# - Documentation for tasks and DAG
# - Task dependencies defined through function calls
# - Manual scheduling (schedule=None)
#
# It includes documentation links to the official Airflow TaskFlow API tutorial.
#
# Tags: tutorial
"""

import json

import pendulum

from airflow.sdk import dag, task


@dag(
    dag_id="tutorial_taskflow_api",
    schedule=None,
    start_date=pendulum.datetime(2025, 9, 1, tz="UTC"),
    catchup=False,
    tags=["tutorial"],
)
def tutorial_taskflow_api():
    """
    ### TaskFlow API Tutorial Documentation
    This is a simple data pipeline example which demonstrates the use of
    the TaskFlow API using three simple tasks for Extract, Transform, and Load.
    Documentation that goes along with the Airflow TaskFlow API tutorial is
    located
    [here](https://airflow.apache.org/docs/apache-airflow/stable/tutorial_taskflow_api.html)
    """

    @task()
    def extract() -> dict:
        """
        #### Extract task
        A simple Extract task to get data ready for the rest of the data
        pipeline. In this case, getting data is simulated by reading from a
        hardcoded JSON string.
        """
        data_string = '{"1001": 301.27, "1002": 433.21, "1003": 502.22}'

        order_data_dict = json.loads(data_string)
        return order_data_dict

    @task(multiple_outputs=True)
    def transform(order_data_dict: dict) -> dict:
        """
        #### Transform task
        A simple Transform task which takes in the collection of order data and
        computes the total order value.
        """
        total_order_value = 0

        for value in order_data_dict.values():
            total_order_value += value

        return {"total_order_value": total_order_value}

    @task()
    def load(total_order_value: float):
        """
        #### Load task
        A simple Load task which takes in the result of the Transform task and
        instead of saving it to end user review, just prints it out.
        """

        print(f"Total order value is: {total_order_value:.2f}")

    order_data = extract()
    order_summary = transform(order_data)
    load(order_summary["total_order_value"])


tutorial_taskflow_api()
