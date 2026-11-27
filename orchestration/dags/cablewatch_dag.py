"""Airflow version of the `pipeline` service in docker-compose.

The producer and the spark stream run all the time, Airflow only runs the batch part.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

default_args = {"retries": 1, "retry_delay": timedelta(minutes=2)}

with DAG(
    dag_id="cablewatch_micro_batch",
    start_date=datetime(2026, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["ais", "baltic"],
) as dag:
    run = BashOperator(task_id="silver_checks_dbt_export", bash_command="cablewatch run")

with DAG(
    dag_id="cablewatch_infrastructure",
    start_date=datetime(2026, 1, 1),
    schedule="@weekly",  # EMODnet updates the cable data about once a year
    catchup=False,
    tags=["ais", "baltic"],
) as infra_dag:
    infra = BashOperator(task_id="download_cables_and_pipelines", bash_command="cablewatch infra")
