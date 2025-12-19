from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import sys

PROJECT_ROOT = "/home/husein/dpc/final"
sys.path.append(PROJECT_ROOT)

from src.job2_cleaner import run

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 1, 1),
    "retries": 0
}

with DAG(
    dag_id="job2_crypto_clean_store",
    default_args=default_args,
    schedule_interval="@hourly",
    catchup=False,
    tags=["crypto", "kafka", "cleaning"]
) as dag:

    clean_and_store = PythonOperator(
        task_id="clean_and_store_crypto_data",
        python_callable=run
    )
