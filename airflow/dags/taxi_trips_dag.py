from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.apache.spark.operators.spark_submit import (
    SparkSubmitOperator,
)

SCRIPTS = "/opt/airflow/scripts"

with DAG(
    dag_id="taxi_trips_pipeline",
    description="Taxi trips data pipeline: Bronze, Silver and Gold",
    start_date=datetime(2023, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
    },
) as dag:

    # 1. Extract API data into HDFS Bronze
    bronze = BashOperator(
        task_id="ingest_bronze",
        bash_command=f"python {SCRIPTS}/extract_data.py",
    )

    # 2. Transform Bronze CSV into Silver Parquet
    silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        application=f"{SCRIPTS}/bronze_to_silver.py",
        application_args=[
            "--run_date",
            "{{ ds }}",
        ],
        conn_id="spark_local",
        name="TaxiTrips_BronzeToSilver",
        verbose=True,
    )

    # 3. Generate Gold analytical datasets
    gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        application=f"{SCRIPTS}/silver_to_gold.py",
        conn_id="spark_local",
        name="TaxiTrips_SilverToGold",
        verbose=True,
    )

    bronze >> silver >> gold
