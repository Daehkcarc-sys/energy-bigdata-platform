"""Daily DAG of the energy platform (cahier des charges §11.6).

    sqoop_import (regions -> tariffs -> households -> meters)
        >> spark_batch_daily >> hive_msck_repair >> sqoop_export_energy_kpi_daily

Every task calls a project script, so each step can also be run by hand.
The imports run one after the other: each Sqoop job starts MapReduce containers and the
VM has 4 GB for YARN (§12.1).
"""
import os
from datetime import datetime, timedelta
from pathlib import Path

try:                                    # Airflow 3
    from airflow.sdk import DAG, TaskGroup
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:                     # Airflow 2.x
    from airflow import DAG
    from airflow.operators.bash import BashOperator
    from airflow.utils.task_group import TaskGroup

# dags/ is a symlink to <project>/airflow/dags: resolve() gives the real project folder
PROJECT = os.environ.get("ENERGY_PROJECT_ROOT", str(Path(__file__).resolve().parents[2]))
ENV = f"source {PROJECT}/infra/vm/env.sh && cd {PROJECT}"

default_args = {
    "owner": "energy-team",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="energy_daily_pipeline",
    description="Sqoop import -> Spark batch -> Hive MSCK -> Sqoop export",
    start_date=datetime(2026, 11, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["energy", "sqoop", "spark", "hive"],
) as dag:

    with TaskGroup("sqoop_import", tooltip="MySQL energy_db -> HDFS raw zone (incremental)") as sqoop_import:
        previous = None
        for table in ["regions", "tariffs", "households", "meters"]:
            task = BashOperator(
                task_id=f"import_{table}",
                bash_command=f"{ENV} && bash sqoop/sqoop_jobs.sh import {table}",
            )
            if previous:
                previous >> task
            previous = task

    spark_batch_daily = BashOperator(
        task_id="spark_batch_daily",
        bash_command=f"{ENV} && bash spark/batch/run_batch.sh",
        execution_timeout=timedelta(minutes=30),
    )

    hive_msck_repair = BashOperator(
        task_id="hive_msck_repair",
        bash_command=f"{ENV} && bash hive/hive_ctl.sh repair",
    )

    sqoop_export = BashOperator(
        task_id="sqoop_export_energy_kpi_daily",
        bash_command=f"{ENV} && bash sqoop/sqoop_jobs.sh export",
    )

    sqoop_import >> spark_batch_daily >> hive_msck_repair >> sqoop_export
