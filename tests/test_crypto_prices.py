from datetime import date

import pandas as pd
import pytest
from sqlalchemy import create_engine, text

from pipelines import load, transform


def test_latest_sample_and_exact_date_fx_reach_daily_summary(monkeypatch):
    engine = create_engine("sqlite://")
    with engine.begin() as conn:
        conn.execute(text("ATTACH DATABASE ':memory:' AS raw"))
        conn.execute(text("ATTACH DATABASE ':memory:' AS staging"))
        conn.execute(text("""
            CREATE TABLE raw.crypto_prices (
                id INTEGER, symbol TEXT, timestamp_ms BIGINT, price_usd NUMERIC, ingested_at TEXT
            )
        """))
        conn.execute(text("CREATE TABLE raw.exchange_rates (base TEXT, target TEXT, date DATE, rate NUMERIC)"))
        conn.execute(text("CREATE TABLE staging.stock_prices (date DATE, symbol TEXT, close NUMERIC, volume BIGINT)"))
        conn.execute(text("INSERT INTO staging.stock_prices VALUES ('2026-01-01', 'FPT', 100, 1000)"))
        conn.execute(text("""
            INSERT INTO raw.exchange_rates VALUES
                ('USD', 'VND', '2026-01-01', 25000),
                ('USD', 'VND', '2026-01-03', 26000),
                ('EUR', 'VND', '2026-01-02', 29000)
        """))
        # Deliberately insert two measurements from the same hour out of timestamp order.
        for index, (instant, price) in enumerate([
            ("2026-01-01 23:50Z", 110), ("2026-01-01 23:10Z", 105),
            ("2026-01-01 20:00Z", 100), ("2026-01-02 00:05Z", 121),
        ]):
            conn.execute(
                text("INSERT INTO raw.crypto_prices VALUES (:id, 'BTC', :ts, :price, NULL)"),
                {"id": index, "ts": int(pd.Timestamp(instant).timestamp() * 1000), "price": price},
            )

    monkeypatch.setattr(transform, "get_engine", lambda: engine)
    monkeypatch.setattr(load, "get_engine", lambda: engine)
    hourly = transform.transform_crypto()
    assert len(hourly) == 3
    assert hourly.loc[hourly["hour"] == 23, "price_usd"].item() == 110
    hourly.to_sql("crypto_prices", engine, schema="staging", index=False)

    summary = load.build_daily_summary().set_index(["symbol", "date"])
    jan1 = pd.Timestamp(date(2026, 1, 1))
    jan2 = pd.Timestamp(date(2026, 1, 2))
    assert summary.loc[("BTC", jan1), "close_price"] == 110
    assert summary.loc[("BTC", jan1), "close_price_vnd"] == 110 * 25_000
    assert summary.loc[("BTC", jan2), "close_price"] == 121
    assert pd.isna(summary.loc[("BTC", jan2), "close_price_vnd"])
    assert summary.loc[("BTC", jan2), "price_change_pct"] == pytest.approx(10)
    assert summary.loc[("FPT", jan1), "close_price_vnd"] == 100_000
    engine.dispose()
