"""Weekly Delta Lake maintenance."""
from __future__ import annotations

import pendulum
from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="dhaka_aq_maintenance",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Dhaka"),
    schedule="0 4 * * 0",
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "maintenance"],
) as dag:
    BashOperator(task_id="optimize_and_vacuum", bash_command="python -m dhaka_aq.spark_jobs.maintenance", retries=2)
