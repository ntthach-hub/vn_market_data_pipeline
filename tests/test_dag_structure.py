"""Verify Airflow DAG definition and parallel task wiring without requiring Airflow installed."""

from datetime import timedelta, timezone
import importlib.util
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

from pipelines.extract import run_crypto_extract, run_fx_extract, run_stock_extract
from pipelines.load import run_load
from pipelines.transform import run_transform
from pipelines.validate import run_validate


class _FakeDAG:
    def __init__(self, **kwargs):
        self.attrs = kwargs
        self.tasks = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False


class _FakePythonOperator:
    def __init__(self, task_id, python_callable):
        self.task_id = task_id
        self.python_callable = python_callable
        self.downstream = []

    def __rshift__(self, other):
        self.downstream.append(other)
        return other


@pytest.mark.parametrize("airflow_major", [2, 3])
def test_vn_market_pipeline_dag_structure(monkeypatch, airflow_major):
    created_tasks = []

    class _TrackingOperator(_FakePythonOperator):
        def __init__(self, task_id, python_callable):
            super().__init__(task_id=task_id, python_callable=python_callable)
            created_tasks.append(self)

    monkeypatch.setitem(sys.modules, "airflow", SimpleNamespace(DAG=_FakeDAG))
    if airflow_major == 3:
        monkeypatch.setitem(sys.modules, "airflow.providers", SimpleNamespace())
        monkeypatch.setitem(sys.modules, "airflow.providers.standard", SimpleNamespace())
        monkeypatch.setitem(sys.modules, "airflow.providers.standard.operators", SimpleNamespace())
        monkeypatch.setitem(
            sys.modules,
            "airflow.providers.standard.operators.python",
            SimpleNamespace(PythonOperator=_TrackingOperator),
        )
    else:
        monkeypatch.setitem(sys.modules, "airflow.operators", SimpleNamespace())
        monkeypatch.setitem(
            sys.modules,
            "airflow.operators.python",
            SimpleNamespace(PythonOperator=_TrackingOperator),
        )

    dag_path = Path(__file__).resolve().parents[1] / "dags" / "vn_market_pipeline_dag.py"
    spec = importlib.util.spec_from_file_location(f"vn_market_pipeline_dag_v{airflow_major}", dag_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    assert module.dag.attrs["dag_id"] == "vn_market_data_pipeline"
    assert module.dag.attrs["catchup"] is False
    assert module.dag.attrs["max_active_runs"] == 1
    assert module.dag.attrs["start_date"].tzinfo is timezone.utc
    assert module.dag.attrs["default_args"]["retries"] == 2
    assert module.dag.attrs["default_args"]["execution_timeout"] == timedelta(minutes=30)

    assert [t.task_id for t in created_tasks] == [
        "extract_stocks",
        "extract_crypto",
        "extract_fx",
        "transform",
        "load",
        "validate",
    ]

    by_id = {t.task_id: t for t in created_tasks}
    assert by_id["extract_stocks"].python_callable is run_stock_extract
    assert by_id["extract_crypto"].python_callable is run_crypto_extract
    assert by_id["extract_fx"].python_callable is run_fx_extract
    assert by_id["transform"].python_callable is run_transform
    assert by_id["load"].python_callable is run_load
    assert by_id["validate"].python_callable is run_validate

    # All three extract branches fan into transform sequentially followed by load -> validate.
    assert by_id["extract_stocks"].downstream == [by_id["transform"]]
    assert by_id["extract_crypto"].downstream == [by_id["transform"]]
    assert by_id["extract_fx"].downstream == [by_id["transform"]]
    assert by_id["transform"].downstream == [by_id["load"]]
    assert by_id["load"].downstream == [by_id["validate"]]
