"""Extract phase: fetch VN stocks, crypto prices, and FX rates into raw schema."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date, datetime, timedelta
import logging
import os
from pathlib import Path
from time import sleep

import numpy as np
import pandas as pd
import requests
from sqlalchemy import text

from pipelines.config import (
    COINGECKO_BASE_URL,
    CRYPTO_ASSETS,
    DEFAULT_CRYPTO_DAYS,
    DEFAULT_STOCK_LOOKBACK_DAYS,
    EASYSTOCK_DATA_URL,
    EXCHANGERATE_BASE_URL,
    FX_BASE,
    FX_TARGETS,
    HTTP_MAX_ATTEMPTS,
    HTTP_TIMEOUT,
    RAW_TABLE_DATE_COLS,
    RETRYABLE_HTTP_STATUS,
    STOCK_SOURCE_KEYS,
    STOCK_SYMBOLS,
    VN_TIMEZONE,
    setup_logging,
    utc_now_naive,
)
from pipelines.db import dispose_engine, get_engine, upsert_dataframe

logger = logging.getLogger(__name__)

_MAX_BIGINT_FLOAT = float(2**63)
_STOCK_API_COLUMNS = ["time", "open", "high", "low", "close", "volume"]
_STOCK_OUTPUT_COLUMNS = ["symbol", "time", "open", "high", "low", "close", "volume", "ingested_at"]


def get_stock_source() -> str:
    """Validate and return the configured Vnstock Open API source name."""
    source = os.getenv("VNSTOCK_SOURCE", "").strip().lower()
    if source not in STOCK_SOURCE_KEYS:
        raise ValueError(
            "Set STOCK_CSV_DIR=data/stocks or STOCK_SOURCE=easystock in .env, "
            "or set VNSTOCK_SOURCE to ssi, dnse, fhsc or tcbs to use Open API."
        )
    missing = [name for name in STOCK_SOURCE_KEYS[source] if not os.getenv(name, "").strip()]
    if missing:
        raise ValueError(f"Missing credentials for {source}: set {', '.join(missing)} in .env.")
    return source


def upsert_to_raw(df: pd.DataFrame, table: str, conflict_cols: Sequence[str]) -> int:
    """Upsert extracted records into a table in the raw schema."""
    return upsert_dataframe(
        get_engine(),
        df,
        "raw",
        table,
        conflict_cols,
        preserve_cols=("id", "ingested_at"),
    )


def get_last_extracted_date(table: str, symbol: str, date_col: str):
    """Return the latest extracted date/timestamp for a symbol in a whitelisted raw table."""
    allowed_cols = RAW_TABLE_DATE_COLS.get(table)
    if allowed_cols is None or date_col not in allowed_cols:
        raise ValueError(f"Unsupported raw table/column pair: raw.{table}.{date_col}")

    engine = get_engine()
    query = text(f"SELECT MAX({date_col}) FROM raw.{table} WHERE symbol = :symbol")
    with engine.connect() as conn:
        return conn.execute(query, {"symbol": symbol}).scalar()


def _parse_iso_dates(series: pd.Series) -> pd.Series:
    """Parse YYYY-MM-DD strings or date objects strictly into datetime.date values."""
    if series.empty:
        return pd.Series(dtype="object")
    if series.map(lambda v: isinstance(v, date) and not isinstance(v, datetime)).all():
        return series
    return pd.to_datetime(series, format="%Y-%m-%d", errors="raise").dt.date


def _validate_stock_frame(rows: pd.DataFrame, symbol: str, source_label: str) -> pd.DataFrame:
    """Validate normalized OHLCV stock rows (including OHLC bounds) and enforce types."""
    validated = rows.copy()
    validated["symbol"] = validated["symbol"].astype("string").str.strip().str.upper()
    if validated.empty or validated["symbol"].isna().any() or (validated["symbol"] != symbol).any():
        raise ValueError(f"{source_label}: expected at least one row and only ticker {symbol}.")

    validated["time"] = _parse_iso_dates(validated["time"])
    if validated["time"].isna().any() or validated.duplicated(["symbol", "time"]).any():
        raise ValueError(f"{source_label}: found missing or duplicate trading dates.")

    price_cols = ["open", "high", "low", "close"]
    for column in [*price_cols, "volume"]:
        validated[column] = pd.to_numeric(validated[column], errors="raise")

    prices_arr = validated[price_cols].to_numpy(dtype="float64")
    if not (np.isfinite(prices_arr) & (prices_arr > 0)).all():
        raise ValueError(f"{source_label}: OHLC prices must be finite and greater than zero.")

    invalid_ohlc = (
        (validated["high"] < validated["low"])
        | (validated["high"] < validated["open"])
        | (validated["high"] < validated["close"])
        | (validated["low"] > validated["open"])
        | (validated["low"] > validated["close"])
    )
    if invalid_ohlc.any():
        bad_count = int(invalid_ohlc.sum())
        raise ValueError(
            f"{source_label}: {bad_count} row(s) violate OHLC bounds (low <= open/close <= high)."
        )

    volume = validated["volume"]
    volume_arr = volume.to_numpy(dtype="float64")
    if not (
        np.isfinite(volume_arr)
        & (volume_arr >= 0)
        & (volume_arr % 1 == 0)
        & (volume_arr < _MAX_BIGINT_FLOAT)
    ).all():
        raise ValueError(
            f"{source_label}: volume must be a non-negative integer within BIGINT range."
        )
    validated["volume"] = volume.astype("int64")
    return validated


def extract_stock(symbol: str, start: str, end: str) -> pd.DataFrame:
    """Extract daily OHLCV bars for a VN ticker via Vnstock 6 Open API."""
    source = get_stock_source()
    from vnstock import Market

    logger.info("Extracting stock %s from %s (%s to %s)...", symbol, source, start, end)
    bars = Market(source).equity(symbol).ohlcv(start=start, end=end, interval="1D")
    output_cols = [*_STOCK_API_COLUMNS, "symbol", "ingested_at"]
    if bars.empty:
        logger.info("No new rows returned for %s from %s.", symbol, source)
        return pd.DataFrame(columns=output_cols)

    missing = set(_STOCK_API_COLUMNS) - set(bars.columns)
    if missing:
        raise ValueError(
            f"vnstock:{source} ({symbol}): missing columns: {', '.join(sorted(missing))}"
        )

    df = bars.loc[:, _STOCK_API_COLUMNS].copy()
    trading_time = pd.to_datetime(df["time"])
    if trading_time.dt.tz is not None:
        trading_time = trading_time.dt.tz_convert(VN_TIMEZONE)
    df["time"] = trading_time.dt.date
    df = df.drop_duplicates(subset=["time"], keep="last")
    df["symbol"] = symbol
    df = _validate_stock_frame(df, symbol, f"vnstock:{source} ({symbol})")
    df["ingested_at"] = utc_now_naive()
    df = df.loc[:, output_cols]

    logger.info("Got %d rows for %s (%s to %s).", len(df), symbol, df["time"].min(), df["time"].max())
    return df


def extract_stock_csv(directory: Path, symbol: str) -> pd.DataFrame:
    """Read and validate a daily OHLCV CSV export (default prices in thousands of VND)."""
    path = directory / f"{symbol}.csv"
    if not path.is_file():
        raise FileNotFoundError(f"Stock CSV not found: {path}")
    columns = ["Ticker", "Date", "Open", "High", "Low", "Close", "Volume"]
    rows = pd.read_csv(path, encoding="utf-8-sig")
    missing = set(columns) - set(rows.columns)
    if missing:
        raise ValueError(f"{path}: missing columns: {', '.join(sorted(missing))}")
    rows = rows.loc[:, columns].copy()
    rows.columns = ["symbol", "time", "open", "high", "low", "close", "volume"]
    rows = _validate_stock_frame(rows, symbol, str(path))
    logger.info(
        "Read %d historical stock rows from %s (%s to %s).",
        len(rows),
        path.name,
        rows["time"].min(),
        rows["time"].max(),
    )
    return rows


def extract_stock_easystock(symbol: str, start_date: date) -> pd.DataFrame:
    """Fetch daily OHLCV JSON from EasyStock public data without an API key."""
    logger.info("Extracting stock %s from EasyStock JSON (>= %s)...", symbol, start_date.isoformat())
    payload = fetch_json(
        f"EasyStock ({symbol})",
        f"{EASYSTOCK_DATA_URL}/{symbol}.json",
        expected_type=list,
    )
    if not payload:
        raise RuntimeError(f"EasyStock ({symbol}): response has no price observations.")

    rows = pd.DataFrame(payload)
    required = {"time", "open", "high", "low", "close"}
    missing = required - set(rows.columns)
    if missing:
        raise ValueError(f"EasyStock ({symbol}): missing fields: {', '.join(sorted(missing))}")

    if "volume" not in rows.columns:
        rows["volume"] = 0
    rows["volume"] = rows["volume"].fillna(0)
    rows = rows.loc[:, ["time", "open", "high", "low", "close", "volume"]].copy()

    # Parse dates and filter to the requested window before strict price/OHLC validation
    # so unrelated legacy anomalies prior to start_date do not block incremental runs.
    rows["time"] = _parse_iso_dates(rows["time"])
    if rows["time"].isna().any():
        raise ValueError(f"EasyStock ({symbol}): found missing trading dates.")

    rows = rows[rows["time"] >= start_date].copy()
    if rows.empty:
        logger.info("No EasyStock rows >= %s for %s.", start_date.isoformat(), symbol)
        return pd.DataFrame(columns=_STOCK_OUTPUT_COLUMNS)

    rows["symbol"] = symbol
    rows = rows.loc[:, ["symbol", "time", "open", "high", "low", "close", "volume"]]
    rows = _validate_stock_frame(rows, symbol, f"EasyStock ({symbol})")
    rows["ingested_at"] = utc_now_naive()
    logger.info(
        "Got %d rows for %s (%s to %s).",
        len(rows),
        symbol,
        rows["time"].min(),
        rows["time"].max(),
    )
    return rows


def run_stock_extract() -> None:
    """Extract and upsert stock prices according to the configured source priority."""
    stock_source = os.getenv("STOCK_SOURCE", "").strip().lower()
    if stock_source:
        if stock_source != "easystock":
            raise ValueError(
                f"Unsupported STOCK_SOURCE '{stock_source}'. "
                "Set STOCK_SOURCE=easystock or leave it empty to use STOCK_CSV_DIR / VNSTOCK_SOURCE."
            )
        today = datetime.now(VN_TIMEZONE).date()
        for symbol in STOCK_SYMBOLS:
            last_date = get_last_extracted_date("stock_prices", symbol, "time")
            start = last_date or today - timedelta(days=DEFAULT_STOCK_LOOKBACK_DAYS)
            batch = extract_stock_easystock(symbol, start)
            upsert_to_raw(batch, "stock_prices", conflict_cols=["symbol", "time"])
        return

    directory = os.getenv("STOCK_CSV_DIR", "").strip()
    if directory:
        # Validate all requested files before writing any stock rows.
        batches = [extract_stock_csv(Path(directory), symbol) for symbol in STOCK_SYMBOLS]
        for batch in batches:
            upsert_to_raw(batch, "stock_prices", conflict_cols=["symbol", "time"])
        return

    get_stock_source()
    today = datetime.now(VN_TIMEZONE).date()
    for symbol in STOCK_SYMBOLS:
        last_date = get_last_extracted_date("stock_prices", symbol, "time")
        start = last_date or today - timedelta(days=DEFAULT_STOCK_LOOKBACK_DAYS)
        batch = extract_stock(symbol, start.isoformat(), today.isoformat())
        upsert_to_raw(batch, "stock_prices", conflict_cols=["symbol", "time"])


def fetch_json(
    source: str,
    url: str,
    *,
    params: dict | None = None,
    expected_type: type = dict,
):
    """Fetch JSON over HTTP with retry/backoff on transient timeouts and 5xx errors."""
    for attempt in range(1, HTTP_MAX_ATTEMPTS + 1):
        try:
            response = requests.get(url, params=params, timeout=HTTP_TIMEOUT)
            response.raise_for_status()
        except requests.HTTPError as exc:
            status = exc.response.status_code if exc.response is not None else None
            if status not in RETRYABLE_HTTP_STATUS or attempt == HTTP_MAX_ATTEMPTS:
                raise RuntimeError(f"{source}: HTTP {status} on attempt {attempt}.") from exc
            problem = f"HTTP {status}"
        except (requests.Timeout, requests.ConnectionError) as exc:
            if attempt == HTTP_MAX_ATTEMPTS:
                raise RuntimeError(
                    f"{source}: {type(exc).__name__} after {HTTP_MAX_ATTEMPTS} attempts."
                ) from exc
            problem = type(exc).__name__
        else:
            try:
                payload = response.json()
            except ValueError as exc:
                raise RuntimeError(f"{source}: invalid JSON response.") from exc
            if not isinstance(payload, expected_type):
                raise RuntimeError(f"{source}: expected a JSON {expected_type.__name__}.")
            return payload

        logger.warning(
            "%s: %s on attempt %d/%d. Retrying in %ds...",
            source,
            problem,
            attempt,
            HTTP_MAX_ATTEMPTS,
            attempt,
        )
        sleep(attempt)

    raise RuntimeError(f"{source}: exhausted retries unexpectedly.")


def extract_crypto(symbol: str, coin_id: str, days: int = DEFAULT_CRYPTO_DAYS) -> pd.DataFrame:
    """Extract rolling N-day USD price observations for a crypto asset from CoinGecko."""
    logger.info("Extracting crypto %s (%d days)...", symbol, days)

    data = fetch_json(
        f"CoinGecko ({symbol})",
        f"{COINGECKO_BASE_URL}/coins/{coin_id}/market_chart",
        params={"vs_currency": "usd", "days": str(days)},
    )
    prices = data.get("prices")
    if not isinstance(prices, list) or not prices:
        raise RuntimeError(f"CoinGecko ({symbol}): response has no price observations.")
    if any(not isinstance(item, (list, tuple)) or len(item) != 2 for item in prices):
        raise RuntimeError(f"CoinGecko ({symbol}): expected [timestamp_ms, price_usd] pairs.")

    df = pd.DataFrame(prices, columns=["timestamp_ms", "price_usd"])
    ts_numeric = pd.to_numeric(df["timestamp_ms"], errors="raise")
    ts_arr = ts_numeric.to_numpy(dtype="float64")
    if not (np.isfinite(ts_arr) & (ts_arr >= 0) & (ts_arr % 1 == 0) & (ts_arr < _MAX_BIGINT_FLOAT)).all():
        raise ValueError(f"CoinGecko ({symbol}): timestamp_ms must be a valid non-negative integer.")
    df["timestamp_ms"] = ts_numeric.astype("int64")

    price_numeric = pd.to_numeric(df["price_usd"], errors="raise")
    price_arr = price_numeric.to_numpy(dtype="float64")
    if not (np.isfinite(price_arr) & (price_arr > 0)).all():
        raise ValueError(f"CoinGecko ({symbol}): price_usd must be finite and greater than zero.")
    df["price_usd"] = price_numeric

    # Prevent PostgreSQL CardinalityViolation if API repeats a timestamp inside one batch.
    df = df.drop_duplicates(subset=["timestamp_ms"], keep="last").reset_index(drop=True)
    df["symbol"] = symbol
    df["ingested_at"] = utc_now_naive()

    logger.info("Got %d rows for %s.", len(df), symbol)
    return df


def extract_exchange_rates(
    base: str = FX_BASE,
    targets: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Extract latest FX rates from ExchangeRate-API for the requested target currencies."""
    target_list = list(FX_TARGETS) if targets is None else list(targets)
    if not target_list:
        raise ValueError("ExchangeRate-API: targets must contain at least one currency code.")

    logger.info("Extracting exchange rates: %s -> %s...", base, target_list)
    data = fetch_json("ExchangeRate-API", f"{EXCHANGERATE_BASE_URL}/{base}")
    rates = data.get("rates")
    rate_date_raw = data.get("date")
    if (
        not rate_date_raw
        or not isinstance(rates, dict)
        or any(rates.get(target) is None for target in target_list)
    ):
        raise RuntimeError(f"ExchangeRate-API: missing date or requested {base} rates.")

    rate_date = pd.to_datetime(rate_date_raw, format="%Y-%m-%d", errors="raise").date()
    ingested_at = utc_now_naive()
    rows = []
    for target in target_list:
        rate_val = float(pd.to_numeric(rates[target], errors="raise"))
        if not np.isfinite(rate_val) or rate_val <= 0:
            raise ValueError(f"ExchangeRate-API: invalid rate for {base}/{target}: {rates[target]}")
        rows.append(
            {
                "base": base.strip().upper(),
                "target": target.strip().upper(),
                "rate": rate_val,
                "date": rate_date,
                "ingested_at": ingested_at,
            }
        )

    df = pd.DataFrame(rows)
    logger.info("Got %d exchange rates for %s.", len(df), rate_date.isoformat())
    return df


def run_crypto_extract(days: int = DEFAULT_CRYPTO_DAYS) -> None:
    """Extract and upsert rolling crypto price series into raw.crypto_prices."""
    for symbol, coin_id in CRYPTO_ASSETS:
        df = extract_crypto(symbol, coin_id, days=days)
        upsert_to_raw(df, "crypto_prices", conflict_cols=["symbol", "timestamp_ms"])


def run_fx_extract() -> None:
    """Extract and upsert latest exchange rate snapshot into raw.exchange_rates."""
    df = extract_exchange_rates(FX_BASE, FX_TARGETS)
    upsert_to_raw(df, "exchange_rates", conflict_cols=["base", "target", "date"])


def run_extract() -> None:
    """Run all extract sources sequentially."""
    logger.info("=== EXTRACT PHASE ===")
    run_stock_extract()
    run_crypto_extract()
    run_fx_extract()
    logger.info("Extract phase complete.")


if __name__ == "__main__":
    setup_logging()
    try:
        run_extract()
    finally:
        dispose_engine()
