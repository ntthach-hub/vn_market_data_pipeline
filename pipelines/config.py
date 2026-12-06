"""Shared configuration, constants, and logging setup for the ETL pipeline."""

from __future__ import annotations

from datetime import datetime, timezone
import logging
import os
from zoneinfo import ZoneInfo

from dotenv import load_dotenv

load_dotenv()

VN_TIMEZONE = ZoneInfo("Asia/Ho_Chi_Minh")

STOCK_SYMBOLS: tuple[str, ...] = ("VNM", "VCB", "FPT")
CRYPTO_ASSETS: tuple[tuple[str, str], ...] = (
    ("BTC", "bitcoin"),
    ("ETH", "ethereum"),
)
CRYPTO_SYMBOLS: tuple[str, ...] = tuple(symbol for symbol, _ in CRYPTO_ASSETS)
FX_BASE = "USD"
FX_TARGETS: tuple[str, ...] = ("VND", "EUR", "JPY")

STOCK_SOURCE_KEYS: dict[str, tuple[str, ...]] = {
    "ssi": ("SSI_API_KEY", "SSI_API_SECRET"),
    "dnse": ("DNSE_API_KEY", "DNSE_API_SECRET"),
    "fhsc": ("FHSC_API_KEY",),
    "tcbs": ("TCBS_API_KEY",),
}

EASYSTOCK_DATA_URL = "https://easystock.vn/stock-data"
COINGECKO_BASE_URL = "https://api.coingecko.com/api/v3"
EXCHANGERATE_BASE_URL = "https://api.exchangerate-api.com/v4/latest"

RETRYABLE_HTTP_STATUS: frozenset[int] = frozenset({500, 502, 503, 504})
HTTP_TIMEOUT: tuple[int, int] = (5, 20)
HTTP_MAX_ATTEMPTS = 3

DEFAULT_CRYPTO_DAYS = 30
DEFAULT_STOCK_LOOKBACK_DAYS = 365
DEFAULT_UPSERT_BATCH_SIZE = 1000

DEFAULT_MAX_STOCK_AGE_DAYS = 7
DEFAULT_MAX_CRYPTO_AGE_DAYS = 2
DEFAULT_MAX_FX_AGE_DAYS = 3

REQUIRED_DB_ENV_VARS: tuple[str, ...] = (
    "DB_USER",
    "DB_PASSWORD",
    "DB_HOST",
    "DB_PORT",
    "DB_NAME",
)

RAW_TABLE_DATE_COLS: dict[str, frozenset[str]] = {
    "stock_prices": frozenset({"time"}),
    "crypto_prices": frozenset({"timestamp_ms"}),
    "exchange_rates": frozenset({"date"}),
}

STOCK_PRICE_UNITS: dict[str, float] = {
    "thousand_vnd": 1000.0,
    "vnd": 1.0,
}

LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s"
LOG_DATE_FORMAT = "%Y-%m-%d %H:%M:%S"


def utc_now_naive() -> datetime:
    """Return current UTC timestamp without tzinfo for PostgreSQL TIMESTAMP columns."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def get_stock_price_multiplier() -> float:
    """Return multiplier converting raw stock price to VND based on STOCK_PRICE_UNIT."""
    unit = os.getenv("STOCK_PRICE_UNIT", "thousand_vnd").strip().lower() or "thousand_vnd"
    if unit not in STOCK_PRICE_UNITS:
        allowed = ", ".join(sorted(STOCK_PRICE_UNITS))
        raise ValueError(f"Invalid STOCK_PRICE_UNIT '{unit}'. Expected one of: {allowed}.")
    return STOCK_PRICE_UNITS[unit]


def is_strict_freshness() -> bool:
    """Return True when stale-data freshness checks should fail validation."""
    return os.getenv("STRICT_FRESHNESS", "").strip().lower() in {"1", "true", "yes"}


def setup_logging(level: str | None = None) -> None:
    """Configure structured stdlib logging without adding duplicate root handlers."""
    level_name = (level or os.getenv("LOG_LEVEL", "INFO")).strip().upper()
    numeric_level = getattr(logging, level_name, None)
    if not isinstance(numeric_level, int):
        numeric_level = logging.INFO

    root = logging.getLogger()
    if not root.handlers:
        logging.basicConfig(
            level=numeric_level,
            format=LOG_FORMAT,
            datefmt=LOG_DATE_FORMAT,
        )
    else:
        logging.getLogger("pipelines").setLevel(numeric_level)
