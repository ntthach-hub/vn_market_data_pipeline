from datetime import date
from decimal import Decimal
import logging
from unittest.mock import Mock

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from pipelines import load, transform


def test_transform_stock_normalizes_and_keeps_latest_ingestion(monkeypatch):
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text("ATTACH DATABASE ':memory:' AS raw"))
        conn.execute(text("""
            CREATE TABLE raw.stock_prices (
                id INTEGER, symbol TEXT, time DATE, open NUMERIC, high NUMERIC,
                low NUMERIC, close NUMERIC, volume BIGINT, ingested_at TEXT
            )
        """))
        # Insert newer ingested_at first to prove deduplication does not rely on row order.
        conn.execute(text("""
            INSERT INTO raw.stock_prices VALUES
                (2, 'FPT',   '2026-01-01', 95, 100, 94, 99, 1200, '2026-01-01 19:00:00'),
                (1, ' fpt ', '2026-01-01', 95,  98, 94, 96, 1000, '2026-01-01 18:00:00'),
                (3, 'vcb',   '2026-01-02', 60,  62, 59, 61,  500, '2026-01-02 18:00:00')
        """))

    monkeypatch.setattr(transform, "get_engine", lambda: engine)
    df = transform.transform_stock()

    assert list(df.columns) == [
        "symbol", "date", "open", "high", "low", "close", "volume", "processed_at"
    ]
    assert len(df) == 2
    assert set(df["symbol"]) == {"FPT", "VCB"}
    assert df.loc[df["symbol"] == "FPT", "close"].item() == 99
    assert df.loc[df["symbol"] == "FPT", "date"].item() == date(2026, 1, 1)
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
    with pytest.raises(ValueError, match="NULL"):
        transform.transform_stock()
    engine.dispose()


def test_transform_stock_rejects_invalid_ohlc(monkeypatch):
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
                (1, 'FPT', '2026-01-01', 95, 93, 94, 96, 1000, '2026-01-01 18:00:00')
        """))

    monkeypatch.setattr(transform, "get_engine", lambda: engine)
    with pytest.raises(ValueError, match="OHLC bounds"):
        transform.transform_stock()
    engine.dispose()


def test_transform_exchange_rates_normalizes_and_keeps_latest_ingestion(monkeypatch):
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
                (2, 'USD',   'VND',   25100, '2026-01-01', '2026-01-01 13:00:00'),
                (1, ' usd ', ' vnd ', 25000, '2026-01-01', '2026-01-01 12:00:00'),
                (3, 'usd',   'eur',   0.92,  '2026-01-01', '2026-01-01 12:00:00')
        """))

    monkeypatch.setattr(transform, "get_engine", lambda: engine)
    df = transform.transform_exchange_rates()

    assert len(df) == 2
    assert set(zip(df["base"], df["target"])) == {("USD", "VND"), ("USD", "EUR")}
    assert df.loc[df["target"] == "VND", "rate"].item() == 25100
    engine.dispose()


def test_transform_crypto_handles_decimal_and_duplicate_case_variant_fx(monkeypatch):
    df_crypto_raw = pd.DataFrame({
        "id": [1],
        "symbol": [" btc "],
        "timestamp_ms": [int(pd.Timestamp("2026-01-01 12:00Z").timestamp() * 1000)],
        "price_usd": [Decimal("100.5")],
        "ingested_at": ["2026-01-01 12:05:00"],
    })
    df_rates_raw = pd.DataFrame({
        "id": [1, 2],
        "base": [" usd ", "USD"],
        "target": ["vnd", "VND"],
        "date": ["2026-01-01", "2026-01-01"],
        "rate": [Decimal("25000"), Decimal("25200")],
        "ingested_at": ["2026-01-01 10:00:00", "2026-01-01 14:00:00"],
    })

    fake_engine = Mock()
    fake_engine.connect.return_value.__enter__ = Mock(return_value=Mock())
    fake_engine.connect.return_value.__exit__ = Mock(return_value=False)
    monkeypatch.setattr(transform, "get_engine", lambda: fake_engine)
    monkeypatch.setattr(transform.pd, "read_sql", Mock(side_effect=[df_crypto_raw, df_rates_raw]))

    result = transform.transform_crypto()
    assert len(result) == 1
    assert result.loc[0, "symbol"] == "BTC"
    assert result.loc[0, "price_vnd"] == pytest.approx(100.5 * 25200)


def test_build_daily_summary_computes_pct_change_per_asset_type_and_symbol(monkeypatch):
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
                ('2026-01-02', 'VCB', 45,  900),
                ('2026-01-01', 'GAS', 80,  400),
                ('2026-01-02', 'GAS', 88,  500)
        """))
        # Same ticker symbol 'GAS' as crypto must not mix with stock pct_change.
        conn.execute(text("""
            INSERT INTO staging.crypto_prices VALUES
                ('GAS', '2026-01-01', 23, 5.0, 125000),
                ('GAS', '2026-01-02', 23, 4.0, 100000)
        """))

    monkeypatch.setattr(load, "get_engine", lambda: engine)
    summary = load.build_daily_summary().set_index(["asset_type", "symbol", "date"])

    jan1 = pd.Timestamp(date(2026, 1, 1))
    jan2 = pd.Timestamp(date(2026, 1, 2))
    assert pd.isna(summary.loc[("stock", "FPT", jan1), "price_change_pct"])
    assert summary.loc[("stock", "FPT", jan2), "price_change_pct"] == pytest.approx(10.0)
    assert pd.isna(summary.loc[("stock", "VCB", jan1), "price_change_pct"])
    assert summary.loc[("stock", "VCB", jan2), "price_change_pct"] == pytest.approx(-10.0)
    assert summary.loc[("stock", "VCB", jan1), "close_price_vnd"] == 50_000
    assert summary.loc[("stock", "GAS", jan2), "price_change_pct"] == pytest.approx(10.0)
    assert summary.loc[("crypto", "GAS", jan2), "price_change_pct"] == pytest.approx(-20.0)
    engine.dispose()


def test_build_daily_summary_respects_stock_price_unit_and_warns(monkeypatch, caplog):
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text("ATTACH DATABASE ':memory:' AS staging"))
        conn.execute(text("CREATE TABLE staging.stock_prices (date DATE, symbol TEXT, close NUMERIC, volume BIGINT)"))
        conn.execute(text(
            "CREATE TABLE staging.crypto_prices (symbol TEXT, date DATE, hour INT, price_usd NUMERIC, price_vnd NUMERIC)"
        ))
        conn.execute(text("INSERT INTO staging.stock_prices VALUES ('2026-01-01', 'FPT', 95000, 1000)"))

    monkeypatch.setattr(load, "get_engine", lambda: engine)

    with caplog.at_level(logging.WARNING, logger="pipelines.load"):
        summary_default = load.build_daily_summary()
    assert summary_default.loc[0, "close_price_vnd"] == 95_000_000
    assert "STOCK_PRICE_UNIT=vnd" in caplog.text

    monkeypatch.setenv("STOCK_PRICE_UNIT", "vnd")
    summary_vnd = load.build_daily_summary()
    assert summary_vnd.loc[0, "close_price_vnd"] == 95_000
    engine.dispose()


def test_build_daily_summary_handles_empty_staging(monkeypatch):
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text("ATTACH DATABASE ':memory:' AS staging"))
        conn.execute(text("CREATE TABLE staging.stock_prices (date DATE, symbol TEXT, close NUMERIC, volume BIGINT)"))
        conn.execute(text(
            "CREATE TABLE staging.crypto_prices (symbol TEXT, date DATE, hour INT, price_usd NUMERIC, price_vnd NUMERIC)"
        ))
    monkeypatch.setattr(load, "get_engine", lambda: engine)
    summary = load.build_daily_summary()
    assert summary.empty
    assert "price_change_pct" in summary.columns
    engine.dispose()


def test_load_to_analytics_uses_composite_key_with_asset_type(monkeypatch):
    fake_engine = Mock()
    upsert_mock = Mock(return_value=1)
    monkeypatch.setattr(load, "get_engine", lambda: fake_engine)
    monkeypatch.setattr(load, "upsert_dataframe", upsert_mock)

    df = pd.DataFrame({"date": [date(2026, 1, 1)], "symbol": ["FPT"], "asset_type": ["stock"]})
    load.load_to_analytics(df)

    upsert_mock.assert_called_once_with(
        fake_engine,
        df,
        "analytics",
        "daily_market_summary",
        ("date", "asset_type", "symbol"),
        preserve_cols=("id", "created_at"),
    )
