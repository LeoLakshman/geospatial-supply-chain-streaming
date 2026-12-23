"""Apache Airflow DAG for Geospatial Supply Chain Streaming & Quality Checks."""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from src.pipeline import run_geospatial_pipeline

default_args = {
    "owner": "geospatial-data-eng",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

with DAG(
    dag_id="geospatial_supply_chain_streaming_15m",
    default_args=default_args,
    description="Kafka micro-batch -> Great Expectations GPS gate -> Spark GIS anomaly marts",
    schedule="*/15 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["kafka", "spark", "gis", "great-expectations"],
) as dag:
    run_stream_batch = PythonOperator(
        task_id="process_kafka_geospatial_microbatch",
        python_callable=run_geospatial_pipeline,
    )
