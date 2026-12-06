"""Shared pytest configuration and environment isolation fixtures."""

import pytest

from pipelines.db import dispose_engine

_ISOLATED_ENV_VARS = (
    "STOCK_SOURCE",
    "STOCK_CSV_DIR",
    "VNSTOCK_SOURCE",
    "STOCK_PRICE_UNIT",
    "STRICT_FRESHNESS",
    "LOG_LEVEL",
    "SSI_API_KEY",
    "SSI_API_SECRET",
    "DNSE_API_KEY",
    "DNSE_API_SECRET",
    "FHSC_API_KEY",
    "TCBS_API_KEY",
)


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "integration: tests requiring a live PostgreSQL instance (RUN_POSTGRES_TESTS=1).",
    )


@pytest.fixture(autouse=True)
def isolate_pipeline_env(monkeypatch):
    """Prevent values loaded from a local .env file from leaking into unit tests."""
    for var in _ISOLATED_ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    dispose_engine()
    yield
    dispose_engine()
