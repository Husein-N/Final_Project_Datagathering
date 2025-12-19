from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import sys
import os

# 👇 ABSOLUTE PATH to your project
PROJECT_ROOT = "/home/husein/dpc/final"
sys.path.append(PROJECT_ROOT)

from src.job1_producer import run


default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 1, 1),
    "retries": 0
}

with DAG(
    dag_id="job1_crypto_ingestion",
    default_args=default_args,
    schedule_interval="*/1 * * * *",  # every minute
    catchup=False,
    tags=["crypto", "kafka"]
) as dag:

    ingest = PythonOperator(
        task_id="run_crypto_producer",
        python_callable=run
    )