"""Load phase: build and upsert analytics.daily_market_summary from staging schema."""

from __future__ import annotations

from collections.abc import Sequence
import logging

import pandas as pd

from pipelines.config import get_stock_price_multiplier, setup_logging, utc_now_naive
from pipelines.db import dispose_engine, get_engine, upsert_dataframe

logger = logging.getLogger(__name__)

_DEFAULT_CONFLICT_COLS: tuple[str, ...] = ("date", "asset_type", "symbol")
_SUMMARY_COLS = [
    "date",
    "symbol",
    "asset_type",
    "close_price",
    "close_price_vnd",
    "volume",
    "price_change_pct",
    "created_at",
]


def build_daily_summary() -> pd.DataFrame:
    """Build daily market summary combining stocks and latest-UTC-sample crypto prices."""
    logger.info("Building daily market summary...")
    engine = get_engine()
    stock_multiplier = get_stock_price_multiplier()

    with engine.connect() as conn:
        df_stock = pd.read_sql(
            """
            SELECT
                date,
                symbol,
                'stock'     AS asset_type,
                close       AS close_price,
                volume
            FROM staging.stock_prices
            """,
            con=conn,
        )

        # Pick the last collected hourly sample per UTC day.
        df_crypto = pd.read_sql(
            """
            WITH daily_samples AS (
                SELECT date, symbol, price_usd, price_vnd,
                       ROW_NUMBER() OVER (
                           PARTITION BY symbol, date ORDER BY hour DESC NULLS LAST
                       ) AS sample_rank
                FROM staging.crypto_prices
            )
            SELECT
                date,
                symbol,
                'crypto'        AS asset_type,
                price_usd       AS close_price,
                price_vnd       AS close_price_vnd,
                NULL            AS volume
            FROM daily_samples
            WHERE sample_rank = 1
            """,
            con=conn,
        )

    frames: list[pd.DataFrame] = []
    if not df_stock.empty:
        df_stock["close_price"] = pd.to_numeric(df_stock["close_price"], errors="raise")
        if stock_multiplier == 1000.0 and (df_stock["close_price"] >= 1000).any():
            max_price = float(df_stock["close_price"].max())
            logger.warning(
                "Detected stock close_price >= 1000 (max=%.2f) while STOCK_PRICE_UNIT=thousand_vnd. "
                "If your stock source already reports raw VND, set STOCK_PRICE_UNIT=vnd.",
                max_price,
            )
        df_stock["close_price_vnd"] = df_stock["close_price"] * stock_multiplier
        df_stock["date"] = pd.to_datetime(df_stock["date"])
        frames.append(df_stock[["date", "symbol", "asset_type", "close_price", "close_price_vnd", "volume"]])

    if not df_crypto.empty:
        df_crypto["close_price"] = pd.to_numeric(df_crypto["close_price"], errors="raise")
        df_crypto["close_price_vnd"] = pd.to_numeric(df_crypto["close_price_vnd"], errors="raise")
        df_crypto["date"] = pd.to_datetime(df_crypto["date"])
        frames.append(df_crypto[["date", "symbol", "asset_type", "close_price", "close_price_vnd", "volume"]])

    if not frames:
        logger.info("Daily summary: 0 rows.")
        return pd.DataFrame(columns=_SUMMARY_COLS)

    if len(frames) == 1:
        df = frames[0].copy()
    else:
        df = pd.concat(frames, ignore_index=True)

    df["close_price"] = pd.to_numeric(df["close_price"], errors="raise")
    df["close_price_vnd"] = pd.to_numeric(df["close_price_vnd"], errors="raise")
    df["volume"] = pd.to_numeric(df["volume"], errors="coerce").astype("Int64")
    df = df.sort_values(["asset_type", "symbol", "date"]).reset_index(drop=True)

    # Calculate daily % change per (asset_type, symbol) so stock/crypto tickers never mix.
    df["price_change_pct"] = (
        df.groupby(["asset_type", "symbol"])["close_price"]
        .pct_change(fill_method=None)
        * 100
    ).round(2)

    df["created_at"] = utc_now_naive()
    df = df.loc[:, _SUMMARY_COLS]
    logger.info("Daily summary: %d rows.", len(df))
    return df


def load_to_analytics(
    df: pd.DataFrame,
    conflict_cols: Sequence[str] | None = None,
) -> int:
    """Upsert daily summary rows into analytics.daily_market_summary."""
    cols = _DEFAULT_CONFLICT_COLS if conflict_cols is None else tuple(conflict_cols)
    return upsert_dataframe(
        get_engine(),
        df,
        "analytics",
        "daily_market_summary",
        cols,
        preserve_cols=("id", "created_at"),
    )


def run_load() -> None:
    """Build and load analytics.daily_market_summary."""
    logger.info("=== LOAD PHASE ===")
    df = build_daily_summary()
    load_to_analytics(df)
    logger.info("Load phase complete.")


if __name__ == "__main__":
    setup_logging()
    try:
        run_load()
    finally:
        dispose_engine()
