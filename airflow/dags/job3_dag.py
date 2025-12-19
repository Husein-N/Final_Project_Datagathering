from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import sys

#  ABSOLUTE PATH to your project root
PROJECT_ROOT = "/home/husein/dpc/final"
sys.path.append(PROJECT_ROOT)

from src.job3_analytics import run_daily_analytics

default_args = {
    "owner": "airflow",
    "start_date": datetime(2025, 1, 1),
    "retries": 0
}

with DAG(
    dag_id="job3_crypto_daily_summary",
    default_args=default_args,
    schedule_interval="@daily",
    catchup=False,
    tags=["crypto", "analytics", "daily"]
) as dag:

    daily_summary = PythonOperator(
        task_id="run_daily_crypto_analytics",
        python_callable=run_daily_analytics,
        op_kwargs={
            "ds": "{{ ds }}"
        }
    )

    daily_summary
