"""Airflow DAG orchestrating the daily VN Market Data batch ETL pipeline."""

from datetime import datetime, timedelta
from pathlib import Path
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.extract import run_extract
from pipelines.load import run_load
from pipelines.transform import run_transform
from pipelines.validate import run_validate

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="vn_market_data_pipeline",
    description="Daily batch ETL for VN stocks, crypto, and FX rates into PostgreSQL",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    # 11:00 UTC = 18:00 Asia/Ho_Chi_Minh (after HOSE/HNX close; daily for 24/7 crypto).
    schedule="0 11 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["etl", "vietnam-stock", "crypto", "postgresql"],
) as dag:
    extract_task = PythonOperator(
        task_id="extract",
        python_callable=run_extract,
    )

    transform_task = PythonOperator(
        task_id="transform",
        python_callable=run_transform,
    )

    load_task = PythonOperator(
        task_id="load",
        python_callable=run_load,
    )

    validate_task = PythonOperator(
        task_id="validate",
        python_callable=run_validate,
    )

    extract_task >> transform_task >> load_task >> validate_task
