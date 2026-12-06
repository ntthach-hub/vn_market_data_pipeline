"""Unit tests for database URL validation, engine caching, and record normalization."""

from datetime import date, datetime
from decimal import Decimal

import numpy as np
import pandas as pd
import pytest

from pipelines import db


def _set_valid_db_env(monkeypatch, **overrides):
    defaults = {
        "DB_USER": "postgres",
        "DB_PASSWORD": "secret",
        "DB_HOST": "localhost",
        "DB_PORT": "5434",
        "DB_NAME": "vn_market_db",
    }
    defaults.update(overrides)
    for key, value in defaults.items():
        if value is None:
            monkeypatch.delenv(key, raising=False)
        else:
            monkeypatch.setenv(key, value)


def test_build_database_url_encodes_special_characters(monkeypatch):
    _set_valid_db_env(monkeypatch, DB_USER="dev@user", DB_PASSWORD="p@ss:w/rd#1")
    url = db.build_database_url()
    assert url == "postgresql+psycopg2://dev%40user:p%40ss%3Aw%2Frd%231@localhost:5434/vn_market_db"


def test_build_database_url_reports_missing_vars(monkeypatch):
    _set_valid_db_env(monkeypatch, DB_PASSWORD=None, DB_NAME="")
    with pytest.raises(ValueError, match="DB_PASSWORD.*DB_NAME"):
        db.build_database_url()


@pytest.mark.parametrize("bad_port", ["abc", "0", "-1", "70000"])
def test_build_database_url_rejects_invalid_port(monkeypatch, bad_port):
    _set_valid_db_env(monkeypatch, DB_PORT=bad_port)
    with pytest.raises(ValueError, match="DB_PORT"):
        db.build_database_url()


def test_get_engine_caches_and_dispose_clears(monkeypatch):
    _set_valid_db_env(monkeypatch)
    created = []

    class _FakeEngine:
        def __init__(self, url, **kwargs):
            self.url = url
            self.kwargs = kwargs
            self.disposed = False

        def dispose(self):
            self.disposed = True

    def _fake_create_engine(url, **kwargs):
        eng = _FakeEngine(url, **kwargs)
        created.append(eng)
        return eng

    monkeypatch.setattr(db, "create_engine", _fake_create_engine)
    e1 = db.get_engine()
    e2 = db.get_engine()
    assert e1 is e2
    assert len(created) == 1
    assert e1.kwargs["pool_pre_ping"] is True

    db.dispose_engine()
    assert e1.disposed is True

    e3 = db.get_engine()
    assert e3 is not e1
    assert len(created) == 2


def test_normalize_records_handles_nulls_timestamps_and_does_not_mutate():
    df = pd.DataFrame(
        {
            "symbol": ["FPT", "BTC"],
            "trade_date": [date(2026, 1, 1), date(2026, 1, 2)],
            "price": [96.5, np.nan],
            "volume": pd.Series([1000, pd.NA], dtype="Int64"),
            "rate": [Decimal("25000.5"), None],
            "ts": pd.to_datetime(["2026-01-01 12:30:00", None]),
        }
    )
    original_ts_dtype = df["ts"].dtype

    records = db.normalize_records(df)

    # Caller's DataFrame stays untouched.
    assert df["ts"].dtype == original_ts_dtype
    assert pd.isna(df.loc[1, "price"])
    assert pd.isna(df.loc[1, "volume"])

    assert records[0]["symbol"] == "FPT"
    assert records[0]["trade_date"] == date(2026, 1, 1)
    assert records[0]["price"] == 96.5
    assert type(records[0]["price"]) is float
    assert records[0]["volume"] == 1000
    assert type(records[0]["volume"]) is int
    assert records[0]["rate"] == Decimal("25000.5")
    assert isinstance(records[0]["ts"], datetime)
    assert not isinstance(records[0]["ts"], pd.Timestamp)

    assert records[1]["price"] is None
    assert records[1]["volume"] is None
    assert records[1]["rate"] is None
    assert records[1]["ts"] is None


def test_upsert_dataframe_handles_empty_and_invalid_batch_size():
    empty = pd.DataFrame(columns=["symbol", "time"])
    assert db.upsert_dataframe(None, empty, "raw", "stock_prices", ["symbol", "time"]) == 0

    with pytest.raises(ValueError, match="batch_size"):
        db.upsert_dataframe(None, empty, "raw", "stock_prices", ["symbol", "time"], batch_size=0)
