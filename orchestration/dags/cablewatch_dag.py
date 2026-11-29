"""Batch part of the pipeline.

The producer and the spark stream run all the time in docker compose, Airflow only runs the batch steps.
Each step is a `cablewatch step <name>` command, so it can also be run by hand.
"""

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

# airflow has its own virtualenv in the image, our project is installed in the normal python
CW = "cablewatch step"

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=20),
}

with DAG(
    dag_id="cablewatch_micro_batch",
    description="silver, quality checks, weather, dbt and export every 5 minutes",
    start_date=datetime(2026, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["ais", "baltic"],
):
    silver = BashOperator(task_id="silver", bash_command=f"{CW} silver")
    checks = BashOperator(task_id="quality_checks", bash_command=f"{CW} checks")
    weather = BashOperator(task_id="weather", bash_command=f"{CW} weather")
    dbt = BashOperator(task_id="dbt_build", bash_command=f"{CW} dbt")
    export = BashOperator(task_id="export_gold", bash_command=f"{CW} export")
    # skips itself if the tables were compacted less than an hour ago
    optimize = BashOperator(task_id="optimize_delta", bash_command=f"{CW} optimize")

    silver >> checks
    [checks, weather] >> dbt >> export >> optimize

with DAG(
    dag_id="cablewatch_infrastructure",
    description="download cables, pipelines and ports from EMODnet",
    start_date=datetime(2026, 1, 1),
    schedule="@weekly",  # EMODnet updates the cable data about once a year
    catchup=False,
    default_args=default_args,
    tags=["ais", "baltic"],
):
    BashOperator(task_id="download_infrastructure", bash_command=f"{CW} infra")
