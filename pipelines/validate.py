"""Validate phase: automated data quality checks across raw, staging, and analytics."""

from __future__ import annotations

from datetime import date, datetime
import logging

from sqlalchemy import bindparam, text

from pipelines.config import (
    CRYPTO_SYMBOLS,
    DEFAULT_MAX_CRYPTO_AGE_DAYS,
    DEFAULT_MAX_FX_AGE_DAYS,
    DEFAULT_MAX_STOCK_AGE_DAYS,
    FX_BASE,
    FX_TARGETS,
    STOCK_SYMBOLS,
    VN_TIMEZONE,
    is_strict_freshness,
    setup_logging,
)
from pipelines.db import dispose_engine, get_engine

logger = logging.getLogger(__name__)

_EXPECTED_TABLES: tuple[tuple[str, str], ...] = (
    ("raw", "stock_prices"),
    ("raw", "crypto_prices"),
    ("raw", "exchange_rates"),
    ("staging", "stock_prices"),
    ("staging", "crypto_prices"),
    ("staging", "exchange_rates"),
    ("analytics", "daily_market_summary"),
)


def _coerce_to_date(value) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    return date.fromisoformat(str(value)[:10])


def _assert_bidirectional_key_match(conn, label: str, left_sql: str, right_sql: str) -> None:
    for direction, source_sql, target_sql in (
        ("left->right", left_sql, right_sql),
        ("right->left", right_sql, left_sql),
    ):
        mismatch = conn.execute(
            text(f"SELECT COUNT(*) FROM ({source_sql} EXCEPT {target_sql}) AS unmatched")
        ).scalar_one()
        if mismatch != 0:
            raise ValueError(
                f"{label} has {mismatch} unmatched business key(s) ({direction})!"
            )


def check_row_counts(conn) -> None:
    """Ensure all 7 tables across raw, staging, and analytics are non-empty."""
    logger.info("[1/6] Checking row counts...")
    for schema, table in _EXPECTED_TABLES:
        count = conn.execute(text(f"SELECT COUNT(*) FROM {schema}.{table}")).scalar_one()
        logger.info("  %s.%s: %d rows", schema, table, count)
        if count == 0:
            raise ValueError(f"{schema}.{table} has no rows!")
    logger.info("Row count check passed.")


def check_nulls(conn) -> None:
    """Ensure required business-key and numeric columns contain no NULL values."""
    logger.info("[2/6] Checking NULL values in critical columns...")
    checks = [
        (
            "staging.stock_prices",
            "symbol IS NULL OR date IS NULL OR open IS NULL OR high IS NULL "
            "OR low IS NULL OR close IS NULL OR volume IS NULL",
        ),
        (
            "staging.crypto_prices",
            "symbol IS NULL OR date IS NULL OR hour IS NULL OR price_usd IS NULL",
        ),
        (
            "staging.exchange_rates",
            "base IS NULL OR target IS NULL OR date IS NULL OR rate IS NULL",
        ),
        (
            "analytics.daily_market_summary",
            "date IS NULL OR symbol IS NULL OR asset_type IS NULL OR close_price IS NULL",
        ),
    ]
    for table, condition in checks:
        count = conn.execute(
            text(f"SELECT COUNT(*) FROM {table} WHERE {condition}")
        ).scalar_one()
        if count != 0:
            raise ValueError(f"{table} has {count} row(s) with NULL in required columns!")
        logger.info("  %s: no NULLs in required columns", table)
    logger.info("Null check passed.")


def check_valid_values(conn) -> None:
    """Check domain constraints: positive prices/rates, OHLC bounds, hours, volumes, symbols."""
    logger.info("[3/6] Checking value domains...")

    invalid_stock = conn.execute(
        text(
            """
            SELECT COUNT(*) FROM staging.stock_prices
            WHERE close <= 0 OR open <= 0 OR high <= 0 OR low <= 0
            """
        )
    ).scalar_one()
    if invalid_stock != 0:
        raise ValueError(f"Stock has {invalid_stock} row(s) with price <= 0!")

    invalid_ohlc = conn.execute(
        text(
            """
            SELECT COUNT(*) FROM staging.stock_prices
            WHERE high < low OR high < open OR high < close
               OR low > open OR low > close
            """
        )
    ).scalar_one()
    if invalid_ohlc != 0:
        raise ValueError(f"Stock has {invalid_ohlc} row(s) violating OHLC range!")

    invalid_volume = conn.execute(
        text("SELECT COUNT(*) FROM staging.stock_prices WHERE volume < 0")
    ).scalar_one()
    if invalid_volume != 0:
        raise ValueError(f"Stock has {invalid_volume} row(s) with negative volume!")

    invalid_crypto = conn.execute(
        text(
            """
            SELECT COUNT(*) FROM staging.crypto_prices
            WHERE price_usd <= 0 OR (price_vnd IS NOT NULL AND price_vnd <= 0)
            """
        )
    ).scalar_one()
    if invalid_crypto != 0:
        raise ValueError(f"Crypto has {invalid_crypto} row(s) with price <= 0!")

    invalid_hour = conn.execute(
        text("SELECT COUNT(*) FROM staging.crypto_prices WHERE hour < 0 OR hour > 23")
    ).scalar_one()
    if invalid_hour != 0:
        raise ValueError(f"Crypto has {invalid_hour} row(s) with hour outside 0..23!")

    invalid_rate = conn.execute(
        text("SELECT COUNT(*) FROM staging.exchange_rates WHERE rate <= 0")
    ).scalar_one()
    if invalid_rate != 0:
        raise ValueError(f"Exchange rate has {invalid_rate} row(s) with rate <= 0!")

    stock_stmt = text(
        "SELECT COUNT(*) FROM staging.stock_prices WHERE symbol NOT IN :symbols"
    ).bindparams(bindparam("symbols", expanding=True))
    invalid_stock_symbol = conn.execute(stock_stmt, {"symbols": list(STOCK_SYMBOLS)}).scalar_one()
    if invalid_stock_symbol != 0:
        raise ValueError(f"Stock has {invalid_stock_symbol} row(s) with unexpected symbol!")

    crypto_stmt = text(
        "SELECT COUNT(*) FROM staging.crypto_prices WHERE symbol NOT IN :symbols"
    ).bindparams(bindparam("symbols", expanding=True))
    invalid_crypto_symbol = conn.execute(
        crypto_stmt, {"symbols": list(CRYPTO_SYMBOLS)}
    ).scalar_one()
    if invalid_crypto_symbol != 0:
        raise ValueError(f"Crypto has {invalid_crypto_symbol} row(s) with unexpected symbol!")

    logger.info("Value domain checks passed.")


def check_expected_symbols(conn) -> None:
    """Verify every configured stock, crypto, and FX pair is represented in staging and analytics."""
    logger.info("[4/6] Checking expected symbol coverage...")

    staging_stocks = {
        row[0] for row in conn.execute(text("SELECT DISTINCT symbol FROM staging.stock_prices"))
    }
    missing_staging_stocks = sorted(set(STOCK_SYMBOLS) - staging_stocks)
    if missing_staging_stocks:
        raise ValueError(
            f"staging.stock_prices is missing expected symbol(s): {', '.join(missing_staging_stocks)}"
        )

    staging_crypto = {
        row[0] for row in conn.execute(text("SELECT DISTINCT symbol FROM staging.crypto_prices"))
    }
    missing_staging_crypto = sorted(set(CRYPTO_SYMBOLS) - staging_crypto)
    if missing_staging_crypto:
        raise ValueError(
            f"staging.crypto_prices is missing expected symbol(s): {', '.join(missing_staging_crypto)}"
        )

    fx_stmt = text(
        "SELECT DISTINCT target FROM staging.exchange_rates WHERE base = :base"
    )
    staging_fx = {row[0] for row in conn.execute(fx_stmt, {"base": FX_BASE})}
    missing_fx = sorted(set(FX_TARGETS) - staging_fx)
    if missing_fx:
        raise ValueError(
            f"staging.exchange_rates is missing expected {FX_BASE} pair(s): {', '.join(missing_fx)}"
        )

    analytics_stocks = {
        row[0]
        for row in conn.execute(
            text("SELECT DISTINCT symbol FROM analytics.daily_market_summary WHERE asset_type = 'stock'")
        )
    }
    missing_analytics_stocks = sorted(set(STOCK_SYMBOLS) - analytics_stocks)
    if missing_analytics_stocks:
        raise ValueError(
            "analytics.daily_market_summary is missing expected stock symbol(s): "
            f"{', '.join(missing_analytics_stocks)}"
        )

    analytics_crypto = {
        row[0]
        for row in conn.execute(
            text("SELECT DISTINCT symbol FROM analytics.daily_market_summary WHERE asset_type = 'crypto'")
        )
    }
    missing_analytics_crypto = sorted(set(CRYPTO_SYMBOLS) - analytics_crypto)
    if missing_analytics_crypto:
        raise ValueError(
            "analytics.daily_market_summary is missing expected crypto symbol(s): "
            f"{', '.join(missing_analytics_crypto)}"
        )

    logger.info("Expected symbol coverage check passed.")


def _raw_crypto_hourly_key_sql(conn) -> str:
    dialect_name = getattr(getattr(conn, "dialect", None), "name", "postgresql")
    if dialect_name == "sqlite":
        return (
            "SELECT DISTINCT UPPER(TRIM(symbol)) AS symbol, "
            "strftime('%Y-%m-%d', timestamp_ms / 1000, 'unixepoch') AS date, "
            "CAST(strftime('%H', timestamp_ms / 1000, 'unixepoch') AS INTEGER) AS hour "
            "FROM raw.crypto_prices"
        )
    return (
        "SELECT DISTINCT UPPER(TRIM(symbol)) AS symbol, "
        "(to_timestamp(timestamp_ms / 1000) AT TIME ZONE 'UTC')::date AS date, "
        "EXTRACT(HOUR FROM (to_timestamp(timestamp_ms / 1000) AT TIME ZONE 'UTC'))::int AS hour "
        "FROM raw.crypto_prices"
    )


def check_stock_consistency(conn) -> None:
    """Verify raw.stock_prices and staging.stock_prices share identical normalized business keys."""
    _assert_bidirectional_key_match(
        conn,
        "Raw/staging stock",
        "SELECT DISTINCT UPPER(TRIM(symbol)), time FROM raw.stock_prices",
        "SELECT symbol, date FROM staging.stock_prices",
    )


def check_row_consistency(conn) -> None:
    """Verify bidirectional business-key consistency across raw, staging, and analytics."""
    logger.info("[5/6] Checking cross-layer business-key consistency...")

    check_stock_consistency(conn)
    logger.info("  raw.stock_prices <-> staging.stock_prices: matched")

    _assert_bidirectional_key_match(
        conn,
        "Raw/staging exchange_rates",
        "SELECT DISTINCT UPPER(TRIM(base)), UPPER(TRIM(target)), date FROM raw.exchange_rates",
        "SELECT base, target, date FROM staging.exchange_rates",
    )
    logger.info("  raw.exchange_rates <-> staging.exchange_rates: matched")

    _assert_bidirectional_key_match(
        conn,
        "Raw/staging crypto",
        _raw_crypto_hourly_key_sql(conn),
        "SELECT symbol, date, hour FROM staging.crypto_prices",
    )
    logger.info("  raw.crypto_prices <-> staging.crypto_prices: matched")

    _assert_bidirectional_key_match(
        conn,
        "Staging/analytics stock",
        "SELECT date, symbol FROM staging.stock_prices",
        "SELECT date, symbol FROM analytics.daily_market_summary WHERE asset_type = 'stock'",
    )
    logger.info("  staging.stock_prices <-> analytics (stock): matched")

    _assert_bidirectional_key_match(
        conn,
        "Staging/analytics crypto",
        "SELECT DISTINCT date, symbol FROM staging.crypto_prices",
        "SELECT date, symbol FROM analytics.daily_market_summary WHERE asset_type = 'crypto'",
    )
    logger.info("  staging.crypto_prices <-> analytics (crypto): matched")

    logger.info("Cross-layer consistency check passed.")


def check_freshness(
    conn,
    *,
    reference_date: date | None = None,
    strict: bool | None = None,
    max_stock_age_days: int = DEFAULT_MAX_STOCK_AGE_DAYS,
    max_crypto_age_days: int = DEFAULT_MAX_CRYPTO_AGE_DAYS,
    max_fx_age_days: int = DEFAULT_MAX_FX_AGE_DAYS,
) -> None:
    """Check recency of latest dates in staging; warn by default, raise if strict=True."""
    logger.info("[6/6] Checking data freshness...")
    ref_date = reference_date or datetime.now(VN_TIMEZONE).date()
    enforce = is_strict_freshness() if strict is None else strict

    thresholds = [
        ("staging.stock_prices", max_stock_age_days),
        ("staging.crypto_prices", max_crypto_age_days),
        ("staging.exchange_rates", max_fx_age_days),
    ]
    stale_messages: list[str] = []
    for table, max_age in thresholds:
        latest_raw = conn.execute(text(f"SELECT MAX(date) FROM {table}")).scalar_one()
        latest = _coerce_to_date(latest_raw)
        if latest is None:
            stale_messages.append(f"{table} has no dated rows")
            continue
        age_days = (ref_date - latest).days
        logger.info("  %s: latest=%s (age=%d day(s), threshold=%d)", table, latest, age_days, max_age)
        if age_days > max_age:
            stale_messages.append(
                f"{table} is stale: latest date {latest.isoformat()} is {age_days} day(s) old "
                f"(max {max_age})"
            )

    if stale_messages:
        summary = "; ".join(stale_messages)
        if enforce:
            raise ValueError(f"Freshness check failed: {summary}")
        logger.warning(
            "Freshness warning (set STRICT_FRESHNESS=true to fail on stale data): %s",
            summary,
        )
    else:
        logger.info("Freshness check passed.")


def run_validate() -> None:
    """Execute all configured data quality checks."""
    logger.info("=== VALIDATE PHASE ===")
    engine = get_engine()
    with engine.connect() as conn:
        check_row_counts(conn)
        check_nulls(conn)
        check_valid_values(conn)
        check_expected_symbols(conn)
        check_row_consistency(conn)
        check_freshness(conn)
    logger.info("All configured validation checks passed.")


if __name__ == "__main__":
    setup_logging()
    try:
        run_validate()
    finally:
        dispose_engine()
