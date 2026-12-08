from datetime import datetime, timedelta, timezone
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.insert(0, "/opt/airflow/hw_2/src")
from gleif_pipeline import build_staging, ingest_raw, run_warehouse_step


with DAG(
    dag_id="gleif_company_links",
    description="Load a GLEIF sample into PostgreSQL and track direct-parent history",
    start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=10)},
    tags=["gleif", "hw2"],
) as dag:
    ingest = PythonOperator(
        task_id="ingest_raw", python_callable=ingest_raw, do_xcom_push=False
    )
    stage = PythonOperator(
        task_id="build_staging", python_callable=build_staging, do_xcom_push=False
    )
    quality = PythonOperator(
        task_id="check_quality",
        python_callable=run_warehouse_step,
        op_kwargs={"query": "SELECT ops.check_batch(%s)"},
        retries=0,
        do_xcom_push=False,
    )
    apply = PythonOperator(
        task_id="apply_history",
        python_callable=run_warehouse_step,
        op_kwargs={"query": "SELECT ops.apply_batch(%s)"},
        do_xcom_push=False,
    )
    verify = PythonOperator(
        task_id="verify_result",
        python_callable=run_warehouse_step,
        op_kwargs={"query": "SELECT ops.check_history(%s)"},
        do_xcom_push=False,
    )
    ingest >> stage >> quality >> apply >> verify
