from datetime import date

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from pipelines import load, transform


def test_transform_stock_normalizes_and_deduplicates(monkeypatch):
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text("ATTACH DATABASE ':memory:' AS raw"))
        conn.execute(text("""
            CREATE TABLE raw.stock_prices (
                id INTEGER, symbol TEXT, time DATE, open NUMERIC, high NUMERIC,
                low NUMERIC, close NUMERIC, volume BIGINT, ingested_at TEXT
            )
        """))
        conn.execute(text("""
            INSERT INTO raw.stock_prices VALUES
                (1, ' fpt ', '2026-01-01', 95, 98, 94, 96, 1000, '2026-01-01 18:00:00'),
                (2, 'FPT',   '2026-01-01', 95, 98, 94, 99, 1200, '2026-01-01 19:00:00'),
                (3, 'vcb',   '2026-01-02', 60, 62, 59, 61, 500,  '2026-01-02 18:00:00')
        """))

    monkeypatch.setattr(transform, "get_engine", lambda: engine)
    df = transform.transform_stock()

    assert list(df.columns) == [
        "symbol", "date", "open", "high", "low", "close", "volume", "processed_at"
    ]
    assert len(df) == 2
    assert set(df["symbol"]) == {"FPT", "VCB"}
    assert df.loc[df["symbol"] == "FPT", "close"].item() == 96
    engine.dispose()


def test_transform_stock_rejects_null_close(monkeypatch):
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text("ATTACH DATABASE ':memory:' AS raw"))
        conn.execute(text("""
            CREATE TABLE raw.stock_prices (
                id INTEGER, symbol TEXT, time DATE, open NUMERIC, high NUMERIC,
                low NUMERIC, close NUMERIC, volume BIGINT, ingested_at TEXT
            )
        """))
        conn.execute(text("""
            INSERT INTO raw.stock_prices VALUES
                (1, 'FPT', '2026-01-01', 95, 98, 94, NULL, 1000, '2026-01-01 18:00:00')
        """))

    monkeypatch.setattr(transform, "get_engine", lambda: engine)
    with pytest.raises(AssertionError, match="NULL"):
        transform.transform_stock()
    engine.dispose()


def test_transform_exchange_rates_normalizes_and_deduplicates(monkeypatch):
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text("ATTACH DATABASE ':memory:' AS raw"))
        conn.execute(text("""
            CREATE TABLE raw.exchange_rates (
                id INTEGER, base TEXT, target TEXT, rate NUMERIC, date DATE, ingested_at TEXT
            )
        """))
        conn.execute(text("""
            INSERT INTO raw.exchange_rates VALUES
                (1, ' usd ', ' vnd ', 25000, '2026-01-01', '2026-01-01 12:00:00'),
                (2, 'USD',   'VND',   25100, '2026-01-01', '2026-01-01 13:00:00'),
                (3, 'usd',   'eur',   0.92,  '2026-01-01', '2026-01-01 12:00:00')
        """))

    monkeypatch.setattr(transform, "get_engine", lambda: engine)
    df = transform.transform_exchange_rates()

    assert len(df) == 2
    assert set(zip(df["base"], df["target"])) == {("USD", "VND"), ("USD", "EUR")}
    assert df.loc[df["target"] == "VND", "rate"].item() == 25000
    engine.dispose()


def test_build_daily_summary_computes_pct_change_per_symbol(monkeypatch):
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text("ATTACH DATABASE ':memory:' AS staging"))
        conn.execute(text("CREATE TABLE staging.stock_prices (date DATE, symbol TEXT, close NUMERIC, volume BIGINT)"))
        conn.execute(text(
            "CREATE TABLE staging.crypto_prices (symbol TEXT, date DATE, hour INT, price_usd NUMERIC, price_vnd NUMERIC)"
        ))
        conn.execute(text("""
            INSERT INTO staging.stock_prices VALUES
                ('2026-01-01', 'FPT', 100, 1000),
                ('2026-01-02', 'FPT', 110, 1200),
                ('2026-01-01', 'VCB', 50,  800),
                ('2026-01-02', 'VCB', 45,  900)
        """))

    monkeypatch.setattr(load, "get_engine", lambda: engine)
    summary = load.build_daily_summary().set_index(["symbol", "date"])

    jan1 = pd.Timestamp(date(2026, 1, 1))
    jan2 = pd.Timestamp(date(2026, 1, 2))
    assert pd.isna(summary.loc[("FPT", jan1), "price_change_pct"])
    assert summary.loc[("FPT", jan2), "price_change_pct"] == pytest.approx(10.0)
    assert pd.isna(summary.loc[("VCB", jan1), "price_change_pct"])
    assert summary.loc[("VCB", jan2), "price_change_pct"] == pytest.approx(-10.0)
    assert summary.loc[("VCB", jan1), "close_price_vnd"] == 50_000
    engine.dispose()
