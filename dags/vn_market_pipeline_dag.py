"""Airflow DAG orchestrating the daily VN Market Data batch ETL pipeline."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys

from airflow import DAG

try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2.x compatibility
    from airflow.operators.python import PythonOperator

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.extract import run_crypto_extract, run_fx_extract, run_stock_extract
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
    "execution_timeout": timedelta(minutes=30),
}

with DAG(
    dag_id="vn_market_data_pipeline",
    description="Daily batch ETL for VN stocks, crypto, and FX rates into PostgreSQL",
    default_args=default_args,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    # 11:00 UTC = 18:00 Asia/Ho_Chi_Minh (after HOSE/HNX close; daily for 24/7 crypto).
    schedule="0 11 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["etl", "vietnam-stock", "crypto", "postgresql"],
) as dag:
    extract_stocks_task = PythonOperator(
        task_id="extract_stocks",
        python_callable=run_stock_extract,
    )

    extract_crypto_task = PythonOperator(
        task_id="extract_crypto",
        python_callable=run_crypto_extract,
    )

    extract_fx_task = PythonOperator(
        task_id="extract_fx",
        python_callable=run_fx_extract,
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

    for extract_task in (extract_stocks_task, extract_crypto_task, extract_fx_task):
        extract_task >> transform_task
    transform_task >> load_task >> validate_task
