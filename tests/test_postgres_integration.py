"""PostgreSQL 15 integration tests verifying DDL, migration, UPSERT idempotency, and validation.

Skipped automatically unless RUN_POSTGRES_TESTS=1 is set with valid DB_* variables.
"""

from datetime import date
import os
from pathlib import Path

import pandas as pd
import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from pipelines import db, extract, load, transform, validate

REPO_ROOT = Path(__file__).resolve().parents[1]
CREATE_TABLE_SQL = (REPO_ROOT / "sql" / "create_table.sql").read_text(encoding="utf-8")
MIGRATION_001_SQL = (
    REPO_ROOT / "sql" / "migrations" / "001_harden_constraints.sql"
).read_text(encoding="utf-8")

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        os.getenv("RUN_POSTGRES_TESTS") != "1",
        reason="Set RUN_POSTGRES_TESTS=1 with a running PostgreSQL instance to execute.",
    ),
]


def _exec_raw_sql(engine, sql_text: str) -> None:
    with engine.connect().execution_options(
        isolation_level="AUTOCOMMIT",
        no_parameters=True,
    ) as conn:
        conn.exec_driver_sql(sql_text)


def _reset_schemas(engine) -> None:
    with engine.begin() as conn:
        conn.execute(text("DROP SCHEMA IF EXISTS analytics CASCADE"))
        conn.execute(text("DROP SCHEMA IF EXISTS staging CASCADE"))
        conn.execute(text("DROP SCHEMA IF EXISTS raw CASCADE"))


def test_create_table_sql_is_idempotent_and_enforces_checks():
    engine = db.get_engine()
    _reset_schemas(engine)

    # Running DDL twice must succeed without duplicate constraint errors.
    _exec_raw_sql(engine, CREATE_TABLE_SQL)
    _exec_raw_sql(engine, CREATE_TABLE_SQL)

    with pytest.raises(IntegrityError):
        with engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO raw.stock_prices (symbol, time, open, high, low, close, volume) "
                    "VALUES ('FPT', '2026-12-01', 95, 90, 94, 96, 100)"
                )
            )


def test_migration_001_upgrades_legacy_schema_without_data_loss():
    engine = db.get_engine()
    _reset_schemas(engine)

    legacy_ddl = """
        CREATE SCHEMA raw;
        CREATE SCHEMA staging;
        CREATE SCHEMA analytics;
        CREATE TABLE raw.stock_prices (
            id SERIAL PRIMARY KEY, symbol VARCHAR(10), time DATE,
            open NUMERIC, high NUMERIC, low NUMERIC, close NUMERIC,
            volume BIGINT, ingested_at TIMESTAMP DEFAULT NOW()
        );
        ALTER TABLE raw.stock_prices ADD CONSTRAINT uq_stock_symbol_time UNIQUE (symbol, time);
        CREATE TABLE raw.crypto_prices (
            id SERIAL PRIMARY KEY, symbol VARCHAR(20), timestamp_ms BIGINT,
            price_usd NUMERIC, ingested_at TIMESTAMP DEFAULT NOW()
        );
        ALTER TABLE raw.crypto_prices ADD CONSTRAINT uq_crypto_symbol_ts UNIQUE (symbol, timestamp_ms);
        CREATE TABLE raw.exchange_rates (
            id SERIAL PRIMARY KEY, base VARCHAR(10), target VARCHAR(10),
            rate NUMERIC, date DATE, ingested_at TIMESTAMP DEFAULT NOW()
        );
        ALTER TABLE raw.exchange_rates ADD CONSTRAINT uq_fx_base_target_date UNIQUE (base, target, date);
        CREATE TABLE staging.stock_prices (
            id SERIAL PRIMARY KEY, symbol VARCHAR(10), date DATE,
            open NUMERIC, high NUMERIC, low NUMERIC, close NUMERIC,
            volume BIGINT, processed_at TIMESTAMP DEFAULT NOW()
        );
        ALTER TABLE staging.stock_prices ADD CONSTRAINT uq_staging_stock_symbol_date UNIQUE (symbol, date);
        CREATE TABLE staging.crypto_prices (
            id SERIAL PRIMARY KEY, symbol VARCHAR(20), date DATE, hour INT,
            price_usd NUMERIC, price_vnd NUMERIC, processed_at TIMESTAMP DEFAULT NOW()
        );
        ALTER TABLE staging.crypto_prices ADD CONSTRAINT uq_staging_crypto_symbol_date_hour UNIQUE (symbol, date, hour);
        CREATE TABLE staging.exchange_rates (
            id SERIAL PRIMARY KEY, base VARCHAR(10), target VARCHAR(10),
            rate NUMERIC, date DATE, processed_at TIMESTAMP DEFAULT NOW()
        );
        ALTER TABLE staging.exchange_rates ADD CONSTRAINT uq_staging_fx_base_target_date UNIQUE (base, target, date);
        CREATE TABLE analytics.daily_market_summary (
            id SERIAL PRIMARY KEY, date DATE, symbol VARCHAR(20), asset_type VARCHAR(10),
            close_price NUMERIC, close_price_vnd NUMERIC, volume BIGINT,
            price_change_pct NUMERIC, created_at TIMESTAMP DEFAULT NOW()
        );
        ALTER TABLE analytics.daily_market_summary ADD CONSTRAINT uq_summary_date UNIQUE (date, symbol);
        INSERT INTO analytics.daily_market_summary (date, symbol, asset_type, close_price, close_price_vnd, volume)
        VALUES ('2026-12-01', 'FPT', 'stock', 96, 96000, 1000);
    """
    _exec_raw_sql(engine, legacy_ddl)

    # Apply migration twice to confirm idempotency and data preservation.
    _exec_raw_sql(engine, MIGRATION_001_SQL)
    _exec_raw_sql(engine, MIGRATION_001_SQL)

    with engine.connect() as conn:
        count = conn.execute(
            text("SELECT COUNT(*) FROM analytics.daily_market_summary WHERE symbol = 'FPT'")
        ).scalar_one()
        assert count == 1

        con_names = {
            row[0]
            for row in conn.execute(
                text(
                    "SELECT conname FROM pg_constraint "
                    "WHERE conrelid = 'analytics.daily_market_summary'::regclass"
                )
            )
        }
        assert "uq_summary_date_asset_symbol" in con_names
        assert "uq_summary_date" not in con_names


def test_end_to_end_pipeline_is_idempotent_on_postgres(tmp_path, monkeypatch):
    engine = db.get_engine()
    _reset_schemas(engine)
    _exec_raw_sql(engine, CREATE_TABLE_SQL)

    # Prepare CSV stock snapshots for 2 trading days per ticker.
    def _write_csvs(fpt_day2_close: float):
        for symbol, c1, c2 in (("VNM", 65.0, 66.0), ("VCB", 90.0, 91.0), ("FPT", 100.0, fpt_day2_close)):
            (tmp_path / f"{symbol}.csv").write_text(
                "Ticker,Date,Open,High,Low,Close,Volume\n"
                f"{symbol},2026-12-01,{c1},{c1 + 2},{c1 - 1},{c1},1000\n"
                f"{symbol},2026-12-02,{c2},{c2 + 2},{c2 - 1},{c2},1500\n",
                encoding="utf-8-sig",
            )

    _write_csvs(110.0)
    monkeypatch.setenv("STOCK_CSV_DIR", str(tmp_path))

    ts_d1 = int(pd.Timestamp("2026-12-01 23:59:59.999Z").timestamp() * 1000)
    ts_d2_early = int(pd.Timestamp("2026-12-02 22:10:00Z").timestamp() * 1000)
    ts_d2_late = int(pd.Timestamp("2026-12-02 22:50:00Z").timestamp() * 1000)

    def _fake_fetch_json(source, url, *, params=None, expected_type=dict):
        if "bitcoin" in url:
            return {"prices": [[ts_d1, 90000], [ts_d2_early, 91000], [ts_d2_late, 99000]]}
        if "ethereum" in url:
            return {"prices": [[ts_d1, 3000], [ts_d2_late, 3300]]}
        return {"date": "2026-12-02", "rates": {"VND": 25000, "EUR": 0.92, "JPY": 150}}

    monkeypatch.setattr(extract, "fetch_json", _fake_fetch_json)

    # First run
    extract.run_extract()
    transform.run_transform()
    load.run_load()
    validate.run_validate()

    with engine.connect() as conn:
        first_created = conn.execute(
            text(
                "SELECT created_at FROM analytics.daily_market_summary "
                "WHERE symbol = 'FPT' AND date = '2026-12-02'"
            )
        ).scalar_one()
        btc_d1_vnd = conn.execute(
            text(
                "SELECT close_price_vnd FROM analytics.daily_market_summary "
                "WHERE symbol = 'BTC' AND date = '2026-12-01'"
            )
        ).scalar_one()
        btc_d2 = conn.execute(
            text(
                "SELECT close_price, close_price_vnd, price_change_pct "
                "FROM analytics.daily_market_summary "
                "WHERE symbol = 'BTC' AND date = '2026-12-02'"
            )
        ).one()
        assert btc_d1_vnd is None
        assert float(btc_d2[0]) == pytest.approx(99000.0)
        assert float(btc_d2[1]) == pytest.approx(99000.0 * 25000.0)
        assert float(btc_d2[2]) == pytest.approx(10.0)

    # Second run with revised FPT close price on 2026-12-02: row count stays identical,
    # value updates, original created_at is preserved.
    _write_csvs(120.0)
    extract.run_extract()
    transform.run_transform()
    load.run_load()
    validate.run_validate()

    with engine.connect() as conn:
        counts = {
            t: conn.execute(text(f"SELECT COUNT(*) FROM {t}")).scalar_one()
            for t in (
                "raw.stock_prices",
                "raw.crypto_prices",
                "raw.exchange_rates",
                "staging.stock_prices",
                "staging.crypto_prices",
                "staging.exchange_rates",
                "analytics.daily_market_summary",
            )
        }
        assert counts == {
            "raw.stock_prices": 6,
            "raw.crypto_prices": 5,
            "raw.exchange_rates": 3,
            "staging.stock_prices": 6,
            "staging.crypto_prices": 4,
            "staging.exchange_rates": 3,
            "analytics.daily_market_summary": 10,
        }

        fpt_d2 = conn.execute(
            text(
                "SELECT close_price, close_price_vnd, price_change_pct, created_at "
                "FROM analytics.daily_market_summary "
                "WHERE symbol = 'FPT' AND date = '2026-12-02'"
            )
        ).one()
        assert float(fpt_d2[0]) == pytest.approx(120.0)
        assert float(fpt_d2[1]) == pytest.approx(120_000.0)
        assert float(fpt_d2[2]) == pytest.approx(20.0)
        assert fpt_d2[3] == first_created

    # Verify batch chunking works cleanly with batch_size=2.
    chunk_df = pd.DataFrame(
        [
            {
                "symbol": "FPT",
                "time": date(2026, 12, d),
                "open": 100.0,
                "high": 102.0,
                "low": 99.0,
                "close": 101.0,
                "volume": 500,
            }
            for d in range(3, 8)
        ]
    )
    upserted = db.upsert_dataframe(
        engine,
        chunk_df,
        "raw",
        "stock_prices",
        ["symbol", "time"],
        preserve_cols=("id", "ingested_at"),
        batch_size=2,
    )
    assert upserted == 5
    with engine.connect() as conn:
        assert conn.execute(text("SELECT COUNT(*) FROM raw.stock_prices")).scalar_one() == 11
