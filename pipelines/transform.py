"""Transform phase: normalize, deduplicate, and enrich raw data into staging schema."""

from __future__ import annotations

from collections.abc import Sequence
import logging

import numpy as np
import pandas as pd

from pipelines.config import setup_logging, utc_now_naive
from pipelines.db import dispose_engine, get_engine, upsert_dataframe

logger = logging.getLogger(__name__)

_STOCK_STAGING_COLS = ["symbol", "date", "open", "high", "low", "close", "volume", "processed_at"]
_CRYPTO_STAGING_COLS = ["symbol", "date", "hour", "price_usd", "price_vnd", "processed_at"]
_FX_STAGING_COLS = ["base", "target", "rate", "date", "processed_at"]


def _sort_for_latest_ingestion(df: pd.DataFrame) -> pd.DataFrame:
    """Sort deterministically so the latest ingested row comes last before deduplication."""
    sort_cols: list[str] = []
    if "ingested_at" in df.columns:
        df = df.copy()
        df["_ingested_sort"] = pd.to_datetime(df["ingested_at"], errors="coerce")
        sort_cols.append("_ingested_sort")
    if "id" in df.columns:
        sort_cols.append("id")
    if not sort_cols:
        return df
    sorted_df = df.sort_values(sort_cols, ascending=True, na_position="first", kind="mergesort")
    if "_ingested_sort" in sorted_df.columns:
        sorted_df = sorted_df.drop(columns=["_ingested_sort"])
    return sorted_df


def transform_stock() -> pd.DataFrame:
    """Normalize and deduplicate raw.stock_prices for staging.stock_prices."""
    logger.info("Transforming stock prices...")
    engine = get_engine()
    with engine.connect() as conn:
        df = pd.read_sql("SELECT * FROM raw.stock_prices", con=conn)

    if df.empty:
        logger.info("Stock: 0 rows in raw.stock_prices.")
        return pd.DataFrame(columns=_STOCK_STAGING_COLS)

    df = df.rename(columns={"time": "date"})
    df["date"] = pd.to_datetime(df["date"], errors="raise").dt.date
    df["symbol"] = df["symbol"].astype("string").str.strip().str.upper()

    df = _sort_for_latest_ingestion(df)
    df = df.drop_duplicates(subset=["symbol", "date"], keep="last")
    df = df.drop(columns=[c for c in ("id", "ingested_at") if c in df.columns])

    required_cols = ["symbol", "date", "open", "high", "low", "close", "volume"]
    null_count = int(df[required_cols].isna().sum().sum())
    if null_count != 0:
        raise ValueError(f"Stock has {null_count} NULL value(s) in required columns.")

    price_cols = ["open", "high", "low", "close"]
    for col in [*price_cols, "volume"]:
        df[col] = pd.to_numeric(df[col], errors="raise")

    prices_arr = df[price_cols].to_numpy(dtype="float64")
    if not (np.isfinite(prices_arr) & (prices_arr > 0)).all():
        raise ValueError("Stock contains non-finite or non-positive OHLC price values.")

    invalid_ohlc = (
        (df["high"] < df["low"])
        | (df["high"] < df["open"])
        | (df["high"] < df["close"])
        | (df["low"] > df["open"])
        | (df["low"] > df["close"])
    )
    if invalid_ohlc.any():
        raise ValueError(
            f"Stock has {int(invalid_ohlc.sum())} row(s) violating OHLC bounds (low <= open/close <= high)."
        )

    vol_arr = df["volume"].to_numpy(dtype="float64")
    if not (np.isfinite(vol_arr) & (vol_arr >= 0) & (vol_arr % 1 == 0)).all():
        raise ValueError("Stock volume must be a non-negative integer.")
    df["volume"] = df["volume"].astype("int64")

    df["processed_at"] = utc_now_naive()
    df = df.loc[:, _STOCK_STAGING_COLS].reset_index(drop=True)
    logger.info("Stock: %d rows after transform.", len(df))
    return df


def transform_crypto() -> pd.DataFrame:
    """Aggregate raw crypto ticks to latest UTC hourly sample and attach same-day USD/VND rate."""
    logger.info("Transforming crypto prices...")
    engine = get_engine()
    with engine.connect() as conn:
        df_crypto = pd.read_sql("SELECT * FROM raw.crypto_prices", con=conn)
        df_rates = pd.read_sql(
            """
            SELECT *
            FROM raw.exchange_rates
            WHERE UPPER(TRIM(base)) = 'USD' AND UPPER(TRIM(target)) = 'VND'
            """,
            con=conn,
        )

    if df_crypto.empty:
        logger.info("Crypto: 0 rows in raw.crypto_prices.")
        return pd.DataFrame(columns=_CRYPTO_STAGING_COLS)

    df_crypto["symbol"] = df_crypto["symbol"].astype("string").str.strip().str.upper()
    timestamps = pd.to_datetime(df_crypto["timestamp_ms"], unit="ms", utc=True)
    df_crypto["date"] = timestamps.dt.date
    df_crypto["hour"] = timestamps.dt.hour

    required = ["symbol", "date", "hour", "price_usd"]
    if df_crypto[required].isna().any().any():
        raise ValueError("Crypto has missing symbol, timestamp or USD price.")

    df_crypto["price_usd"] = pd.to_numeric(df_crypto["price_usd"], errors="raise")
    price_arr = df_crypto["price_usd"].to_numpy(dtype="float64")
    if not (np.isfinite(price_arr) & (price_arr > 0)).all():
        raise ValueError("Crypto contains non-finite or non-positive USD price values.")

    sort_cols = ["timestamp_ms"]
    if "ingested_at" in df_crypto.columns:
        df_crypto["_ingested_sort"] = pd.to_datetime(df_crypto["ingested_at"], errors="coerce")
        sort_cols.append("_ingested_sort")
    if "id" in df_crypto.columns:
        sort_cols.append("id")
    df_crypto = df_crypto.sort_values(sort_cols, ascending=True, na_position="first", kind="mergesort")
    if "_ingested_sort" in df_crypto.columns:
        df_crypto = df_crypto.drop(columns=["_ingested_sort"])
    df_crypto = df_crypto.drop_duplicates(subset=["symbol", "date", "hour"], keep="last")

    if df_rates.empty:
        df_rates_clean = pd.DataFrame(columns=["date", "rate"])
    else:
        df_rates = _sort_for_latest_ingestion(df_rates)
        df_rates["date"] = pd.to_datetime(df_rates["date"], errors="raise").dt.date
        df_rates_clean = (
            df_rates.dropna(subset=["date"])
            .drop_duplicates(subset=["date"], keep="last")
            .loc[:, ["date", "rate"]]
        )

    df_crypto = df_crypto.merge(df_rates_clean, on="date", how="left", validate="many_to_one")
    rate_numeric = pd.to_numeric(df_crypto["rate"], errors="raise")
    df_crypto["price_vnd"] = df_crypto["price_usd"] * rate_numeric

    missing_fx = int(rate_numeric.isna().sum())
    if missing_fx:
        logger.info("Crypto rows without a same-day USD/VND rate: %d", missing_fx)

    df_crypto["hour"] = df_crypto["hour"].astype("int64")
    df_crypto["processed_at"] = utc_now_naive()
    df_crypto = df_crypto.loc[:, _CRYPTO_STAGING_COLS].reset_index(drop=True)
    logger.info("Crypto: %d rows after transform.", len(df_crypto))
    return df_crypto


def transform_exchange_rates() -> pd.DataFrame:
    """Normalize and deduplicate raw.exchange_rates for staging.exchange_rates."""
    logger.info("Transforming exchange rates...")
    engine = get_engine()
    with engine.connect() as conn:
        df = pd.read_sql("SELECT * FROM raw.exchange_rates", con=conn)

    if df.empty:
        logger.info("Exchange rates: 0 rows in raw.exchange_rates.")
        return pd.DataFrame(columns=_FX_STAGING_COLS)

    df["date"] = pd.to_datetime(df["date"], errors="raise").dt.date
    df["base"] = df["base"].astype("string").str.strip().str.upper()
    df["target"] = df["target"].astype("string").str.strip().str.upper()

    df = _sort_for_latest_ingestion(df)
    df = df.drop_duplicates(subset=["base", "target", "date"], keep="last")
    df = df.drop(columns=[c for c in ("id", "ingested_at") if c in df.columns])

    required_cols = ["base", "target", "date", "rate"]
    null_count = int(df[required_cols].isna().sum().sum())
    if null_count != 0:
        raise ValueError(f"Exchange rates have {null_count} NULL value(s) in required columns.")

    df["rate"] = pd.to_numeric(df["rate"], errors="raise")
    rate_arr = df["rate"].to_numpy(dtype="float64")
    if not (np.isfinite(rate_arr) & (rate_arr > 0)).all():
        raise ValueError("Exchange rates contain non-finite or non-positive values.")

    df["processed_at"] = utc_now_naive()
    df = df.loc[:, _FX_STAGING_COLS].reset_index(drop=True)
    logger.info("Exchange rates: %d rows after transform.", len(df))
    return df


def upsert_to_staging(df: pd.DataFrame, table: str, conflict_cols: Sequence[str]) -> int:
    """Upsert transformed records into a table in the staging schema."""
    return upsert_dataframe(
        get_engine(),
        df,
        "staging",
        table,
        conflict_cols,
        preserve_cols=("id", "processed_at"),
    )


def run_transform() -> None:
    """Run all staging transformations and upserts."""
    logger.info("=== TRANSFORM PHASE ===")

    df_stock = transform_stock()
    upsert_to_staging(df_stock, "stock_prices", conflict_cols=["symbol", "date"])

    df_crypto = transform_crypto()
    upsert_to_staging(df_crypto, "crypto_prices", conflict_cols=["symbol", "date", "hour"])

    df_rates = transform_exchange_rates()
    upsert_to_staging(df_rates, "exchange_rates", conflict_cols=["base", "target", "date"])

    logger.info("Transform phase complete.")


if __name__ == "__main__":
    setup_logging()
    try:
        run_transform()
    finally:
        dispose_engine()
