"""Regression tests for data quality checks using in-memory SQLite databases."""

from datetime import date
import logging
from unittest.mock import Mock

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from pipelines import validate


def _create_full_sqlite_db():
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text("ATTACH DATABASE ':memory:' AS raw"))
        conn.execute(text("ATTACH DATABASE ':memory:' AS staging"))
        conn.execute(text("ATTACH DATABASE ':memory:' AS analytics"))
        conn.execute(text("""
            CREATE TABLE raw.stock_prices (
                symbol TEXT, time DATE, open NUMERIC, high NUMERIC, low NUMERIC, close NUMERIC, volume BIGINT
            )
        """))
        conn.execute(text("""
            CREATE TABLE raw.crypto_prices (
                symbol TEXT, timestamp_ms BIGINT, price_usd NUMERIC
            )
        """))
        conn.execute(text("""
            CREATE TABLE raw.exchange_rates (
                base TEXT, target TEXT, rate NUMERIC, date DATE
            )
        """))
        conn.execute(text("""
            CREATE TABLE staging.stock_prices (
                symbol TEXT, date DATE, open NUMERIC, high NUMERIC, low NUMERIC, close NUMERIC, volume BIGINT
            )
        """))
        conn.execute(text("""
            CREATE TABLE staging.crypto_prices (
                symbol TEXT, date DATE, hour INT, price_usd NUMERIC, price_vnd NUMERIC
            )
        """))
        conn.execute(text("""
            CREATE TABLE staging.exchange_rates (
                base TEXT, target TEXT, rate NUMERIC, date DATE
            )
        """))
        conn.execute(text("""
            CREATE TABLE analytics.daily_market_summary (
                date DATE, symbol TEXT, asset_type TEXT, close_price NUMERIC,
                close_price_vnd NUMERIC, volume BIGINT, price_change_pct NUMERIC
            )
        """))
    return engine


def _seed_valid_full_db(conn, *, day: str = "2026-12-05"):
    # Include a 23:59:59.999Z timestamp to verify integer epoch division avoids midnight rounding.
    ts_btc = int(pd.Timestamp(f"{day} 23:59:59.999Z").timestamp() * 1000)
    ts_eth = int(pd.Timestamp(f"{day} 12:15:00Z").timestamp() * 1000)

    for sym in ("VNM", "VCB", "FPT"):
        conn.execute(
            text("INSERT INTO raw.stock_prices VALUES (:s, :d, 95, 98, 94, 96, 1000)"),
            {"s": sym, "d": day},
        )
        conn.execute(
            text("INSERT INTO staging.stock_prices VALUES (:s, :d, 95, 98, 94, 96, 1000)"),
            {"s": sym, "d": day},
        )
        conn.execute(
            text(
                "INSERT INTO analytics.daily_market_summary "
                "VALUES (:d, :s, 'stock', 96, 96000, 1000, NULL)"
            ),
            {"s": sym, "d": day},
        )

    conn.execute(
        text("INSERT INTO raw.crypto_prices VALUES ('BTC', :tb, 90000), ('ETH', :te, 3000)"),
        {"tb": ts_btc, "te": ts_eth},
    )
    conn.execute(
        text(
            "INSERT INTO staging.crypto_prices VALUES "
            "('BTC', :d, 23, 90000, 2250000000), ('ETH', :d, 12, 3000, 75000000)"
        ),
        {"d": day},
    )
    conn.execute(
        text(
            "INSERT INTO analytics.daily_market_summary VALUES "
            "(:d, 'BTC', 'crypto', 90000, 2250000000, NULL, NULL), "
            "(:d, 'ETH', 'crypto', 3000, 75000000, NULL, NULL)"
        ),
        {"d": day},
    )

    for target, rate in (("VND", 25000), ("EUR", 0.92), ("JPY", 150)):
        conn.execute(
            text("INSERT INTO raw.exchange_rates VALUES ('USD', :t, :r, :d)"),
            {"t": target, "r": rate, "d": day},
        )
        conn.execute(
            text("INSERT INTO staging.exchange_rates VALUES ('USD', :t, :r, :d)"),
            {"t": target, "r": rate, "d": day},
        )


def test_empty_table_fails():
    conn = Mock()
    conn.execute.return_value.scalar_one.return_value = 0
    with pytest.raises(ValueError, match="raw.stock_prices"):
        validate.check_row_counts(conn)


def test_all_tables_must_have_rows():
    conn = Mock()
    conn.execute.return_value.scalar_one.side_effect = [1, 1, 1, 1, 1, 1, 0]
    with pytest.raises(ValueError, match="analytics.daily_market_summary"):
        validate.check_row_counts(conn)


def test_null_data_fails():
    conn = Mock()
    conn.execute.return_value.scalar_one.return_value = 1
    with pytest.raises(ValueError, match="NULL"):
        validate.check_nulls(conn)


@pytest.mark.parametrize(
    "raw_symbol,staging_symbol,expect_error",
    [
        ("FPT", "FPT", False),
        (" fpt ", "FPT", False),
        ("FPT", "VCB", True),
        ("FPT", None, True),
    ],
)
def test_stock_keys_must_match_even_when_counts_match(raw_symbol, staging_symbol, expect_error):
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text("ATTACH DATABASE ':memory:' AS raw"))
        conn.execute(text("ATTACH DATABASE ':memory:' AS staging"))
        conn.execute(text("CREATE TABLE raw.stock_prices (symbol TEXT, time DATE)"))
        conn.execute(text("CREATE TABLE staging.stock_prices (symbol TEXT, date DATE)"))
        conn.execute(
            text("INSERT INTO raw.stock_prices VALUES (:symbol, '2026-01-01')"),
            {"symbol": raw_symbol},
        )
        if staging_symbol is not None:
            conn.execute(
                text("INSERT INTO staging.stock_prices VALUES (:symbol, '2026-01-01')"),
                {"symbol": staging_symbol},
            )
        if expect_error:
            with pytest.raises(ValueError, match="business key"):
                validate.check_stock_consistency(conn)
        else:
            validate.check_stock_consistency(conn)
    engine.dispose()


def test_full_validation_suite_passes_on_valid_data():
    engine = _create_full_sqlite_db()
    with engine.begin() as conn:
        _seed_valid_full_db(conn, day="2026-12-05")
        validate.check_row_counts(conn)
        validate.check_nulls(conn)
        validate.check_valid_values(conn)
        validate.check_expected_symbols(conn)
        validate.check_row_consistency(conn)
        validate.check_freshness(conn, reference_date=date(2026, 12, 6), strict=True)
    engine.dispose()


@pytest.mark.parametrize(
    "sql_mutation,error_pattern",
    [
        ("UPDATE staging.stock_prices SET close = 0 WHERE symbol = 'FPT'", "price <= 0"),
        ("UPDATE staging.stock_prices SET high = 93 WHERE symbol = 'FPT'", "OHLC"),
        ("UPDATE staging.stock_prices SET volume = -1 WHERE symbol = 'FPT'", "negative volume"),
        ("UPDATE staging.stock_prices SET symbol = 'HPG' WHERE symbol = 'FPT'", "unexpected symbol"),
        ("UPDATE staging.crypto_prices SET price_usd = -10 WHERE symbol = 'BTC'", "Crypto"),
        ("UPDATE staging.crypto_prices SET price_vnd = 0 WHERE symbol = 'BTC'", "Crypto"),
        ("UPDATE staging.crypto_prices SET hour = 24 WHERE symbol = 'BTC'", "hour outside"),
        ("UPDATE staging.crypto_prices SET symbol = 'DOGE' WHERE symbol = 'BTC'", "unexpected symbol"),
        ("UPDATE staging.exchange_rates SET rate = 0 WHERE target = 'VND'", "Exchange rate"),
    ],
)
def test_check_valid_values_rejects_invalid_rows(sql_mutation, error_pattern):
    engine = _create_full_sqlite_db()
    with engine.begin() as conn:
        _seed_valid_full_db(conn)
        conn.execute(text(sql_mutation))
        with pytest.raises(ValueError, match=error_pattern):
            validate.check_valid_values(conn)
    engine.dispose()


@pytest.mark.parametrize(
    "sql_delete,error_pattern",
    [
        ("DELETE FROM staging.stock_prices WHERE symbol = 'VNM'", "VNM"),
        ("DELETE FROM staging.crypto_prices WHERE symbol = 'ETH'", "ETH"),
        ("DELETE FROM staging.exchange_rates WHERE target = 'JPY'", "JPY"),
        ("DELETE FROM analytics.daily_market_summary WHERE symbol = 'VCB'", "VCB"),
        ("DELETE FROM analytics.daily_market_summary WHERE symbol = 'BTC'", "BTC"),
    ],
)
def test_check_expected_symbols_rejects_missing_assets(sql_delete, error_pattern):
    engine = _create_full_sqlite_db()
    with engine.begin() as conn:
        _seed_valid_full_db(conn)
        conn.execute(text(sql_delete))
        with pytest.raises(ValueError, match=error_pattern):
            validate.check_expected_symbols(conn)
    engine.dispose()


@pytest.mark.parametrize(
    "sql_mutation,error_pattern",
    [
        ("DELETE FROM staging.exchange_rates WHERE target = 'EUR'", "exchange_rates"),
        ("DELETE FROM staging.crypto_prices WHERE symbol = 'BTC'", "Raw/staging crypto"),
        ("DELETE FROM analytics.daily_market_summary WHERE symbol = 'FPT'", "Staging/analytics stock"),
        ("DELETE FROM analytics.daily_market_summary WHERE symbol = 'ETH'", "Staging/analytics crypto"),
    ],
)
def test_check_row_consistency_catches_cross_layer_drift(sql_mutation, error_pattern):
    engine = _create_full_sqlite_db()
    with engine.begin() as conn:
        _seed_valid_full_db(conn)
        conn.execute(text(sql_mutation))
        with pytest.raises(ValueError, match=error_pattern):
            validate.check_row_consistency(conn)
    engine.dispose()


def test_check_freshness_warns_by_default_and_fails_when_strict(caplog):
    engine = _create_full_sqlite_db()
    with engine.begin() as conn:
        _seed_valid_full_db(conn, day="2026-11-01")

        with caplog.at_level(logging.WARNING, logger="pipelines.validate"):
            validate.check_freshness(conn, reference_date=date(2026, 12, 6), strict=False)
        assert "Freshness warning" in caplog.text

        with pytest.raises(ValueError, match="Freshness check failed"):
            validate.check_freshness(conn, reference_date=date(2026, 12, 6), strict=True)
    engine.dispose()
