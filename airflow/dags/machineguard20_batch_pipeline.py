
from datetime import datetime
import logging
import csv
import os
from pathlib import Path

import pymysql
from dotenv import load_dotenv

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from docker.types import Mount
from airflow.providers.docker.operators.docker import DockerOperator


logger = logging.getLogger("machineguard20.pipeline")

PROJECT_PATH = r"C:\Users\Dell\Desktop\MachineGuard 2.0"
WORKSPACE = Path("/workspace")
SPARK_IMAGE = "apache/spark:4.3.0-java21-python3"

project_mount = Mount(
    source=PROJECT_PATH,
    target="/workspace",
    type="bind"
)


# Load project database configuration.
load_dotenv(WORKSPACE / ".env")


# Task-level monitoring
def task_success_monitor(context):
    ti = context["task_instance"]

    logger.info(
        "MACHINEGUARD TASK SUCCESS | "
        "DAG: %s | Task: %s | Run: %s | Attempt: %s",
        ti.dag_id,
        ti.task_id,
        ti.run_id,
        ti.try_number,
    )


def task_failure_monitor(context):
    ti = context["task_instance"]
    exception = context.get("exception")

    logger.error(
        "MACHINEGUARD TASK FAILURE | "
        "DAG: %s | Task: %s | Run: %s | Attempt: %s | Error: %s",
        ti.dag_id,
        ti.task_id,
        ti.run_id,
        ti.try_number,
        exception,
    )


# DAG-level monitoring
def pipeline_success_monitor(context):
    dag_run = context.get("dag_run")

    logger.info(
        "MACHINEGUARD PIPELINE SUCCESS | DAG: %s | Run: %s",
        dag_run.dag_id,
        dag_run.run_id,
    )


def pipeline_failure_monitor(context):
    dag_run = context.get("dag_run")
    exception = context.get("exception")

    logger.error(
        "MACHINEGUARD PIPELINE FAILURE | DAG: %s | Run: %s | Error: %s",
        dag_run.dag_id,
        dag_run.run_id,
        exception,
    )


default_args = {
    "owner": "machineguard20",
    "retries": 1,
}


# Common Spark task factory
def spark_task(task_id, script):
    return DockerOperator(
        task_id=task_id,
        image=SPARK_IMAGE,
        command=[
            "/opt/spark/bin/spark-submit",
            "--master",
            "local[2]",
            f"/workspace/src/{script}",
        ],
        docker_url="unix://var/run/docker.sock",
        mounts=[project_mount],
        working_dir="/workspace",
        user="root",
        auto_remove="success",
        mount_tmp_dir=False,
        on_success_callback=task_success_monitor,
        on_failure_callback=task_failure_monitor,
    )


# Verify MySQL record count against the exported Silver CSV.
def verify_mysql_load():
    export_path = (
        WORKSPACE
        / "data"
        / "staging"
        / "silver_mysql_export"
    )

    csv_files = list(export_path.glob("part-*.csv"))

    if not csv_files:
        raise FileNotFoundError(
            f"No exported CSV found in {export_path}"
        )

    with csv_files[0].open(
        "r",
        newline="",
        encoding="utf-8"
    ) as file:
        expected_count = sum(1 for _ in csv.DictReader(file))

    connection = pymysql.connect(
        host=os.getenv("MYSQL_HOST"),
        port=int(os.getenv("MYSQL_PORT")),
        user=os.getenv("MYSQL_USER"),
        password=os.getenv("MYSQL_PASSWORD"),
        database=os.getenv("MYSQL_DATABASE"),
        connect_timeout=10,
    )

    try:
        with connection.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) FROM machines")
            actual_count = cursor.fetchone()[0]

        print("Expected Silver records:", expected_count)
        print("MySQL records:", actual_count)

        if actual_count != expected_count:
            raise ValueError(
                f"MySQL verification failed: "
                f"expected {expected_count}, found {actual_count}"
            )

        print("MYSQL LOAD VERIFICATION SUCCESSFUL")

    finally:
        connection.close()


with DAG(
    dag_id="machineguard20_batch_pipeline",
    default_args=default_args,
    description=(
        "Bronze to Silver to Gold batch pipeline "
        "with MySQL integration and monitoring"
    ),
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=[
        "machineguard20",
        "spark",
        "batch",
        "data-quality",
        "monitoring",
        "mysql",
    ],
    on_success_callback=pipeline_success_monitor,
    on_failure_callback=pipeline_failure_monitor,
) as dag:

    # Bronze layer
    bronze_ingestion = spark_task(
        "bronze_ingestion",
        "bronze_ingestion.py"
    )

    verify_bronze = spark_task(
        "verify_bronze",
        "verify_bronze.py"
    )

    # Silver layer
    silver_transformation = spark_task(
        "silver_transformation",
        "silver_transformation.py"
    )

    verify_silver = spark_task(
        "verify_silver",
        "verify_silver.py"
    )

    # Gold layer
    gold_aggregation = spark_task(
        "gold_aggregation",
        "gold_aggregation.py"
    )

    verify_gold = spark_task(
        "verify_gold",
        "verify_gold.py"
    )

    # Export Silver Parquet data for MySQL
    export_silver_for_mysql = spark_task(
        "export_silver_for_mysql",
        "export_silver_for_mysql.py"
    )

    # Load exported records into MySQL
    load_silver_to_mysql = BashOperator(
        task_id="load_silver_to_mysql",
        bash_command="python /workspace/src/load_silver_to_mysql.py",
        on_success_callback=task_success_monitor,
        on_failure_callback=task_failure_monitor,
    )

    # Verify MySQL record count
    verify_mysql = PythonOperator(
        task_id="verify_mysql_load",
        python_callable=verify_mysql_load,
        on_success_callback=task_success_monitor,
        on_failure_callback=task_failure_monitor,
    )

    (
        bronze_ingestion
        >> verify_bronze
        >> silver_transformation
        >> verify_silver
        >> gold_aggregation
        >> verify_gold
        >> export_silver_for_mysql
        >> load_silver_to_mysql
        >> verify_mysql
    )
