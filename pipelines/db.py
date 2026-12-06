"""Database engine lifecycle management and batch PostgreSQL UPSERT helpers."""

from __future__ import annotations

from collections.abc import Sequence
import logging
import os
import threading
from typing import Any
from urllib.parse import quote_plus

import pandas as pd
from sqlalchemy import MetaData, Table, create_engine
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.engine import Engine

from pipelines.config import DEFAULT_UPSERT_BATCH_SIZE, REQUIRED_DB_ENV_VARS

logger = logging.getLogger(__name__)

_ENGINE_CACHE: dict[str, Engine] = {}
_ENGINE_LOCK = threading.Lock()


def build_database_url() -> str:
    """Build a PostgreSQL SQLAlchemy URL from environment variables with validation."""
    values = {name: os.getenv(name, "").strip() for name in REQUIRED_DB_ENV_VARS}
    missing = [name for name, value in values.items() if not value]
    if missing:
        raise ValueError(
            f"Missing required database environment variables: {', '.join(missing)}. "
            "Check your .env file or container environment."
        )

    raw_port = values["DB_PORT"]
    try:
        port = int(raw_port)
    except ValueError as exc:
        raise ValueError(f"DB_PORT must be an integer between 1 and 65535, got '{raw_port}'.") from exc
    if not (1 <= port <= 65535):
        raise ValueError(f"DB_PORT must be an integer between 1 and 65535, got {port}.")

    user = quote_plus(values["DB_USER"])
    password = quote_plus(values["DB_PASSWORD"])
    host = values["DB_HOST"]
    dbname = values["DB_NAME"]
    return f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{dbname}"


def get_engine() -> Engine:
    """Return a cached SQLAlchemy Engine for the configured database URL."""
    url = build_database_url()
    with _ENGINE_LOCK:
        engine = _ENGINE_CACHE.get(url)
        if engine is None:
            engine = create_engine(url, pool_pre_ping=True)
            _ENGINE_CACHE[url] = engine
        return engine


def dispose_engine() -> None:
    """Dispose and clear all cached SQLAlchemy engines to release pooled connections."""
    with _ENGINE_LOCK:
        engines = list(_ENGINE_CACHE.values())
        _ENGINE_CACHE.clear()
    for engine in engines:
        engine.dispose()


def _to_python_value(value: Any) -> Any:
    """Convert pandas/numpy scalar values to plain Python types suitable for psycopg2."""
    if value is None or bool(pd.isna(value)):
        return None
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    if hasattr(value, "item") and not isinstance(value, (bytes, str)):
        return value.item()
    return value


def normalize_records(df: pd.DataFrame) -> list[dict[str, Any]]:
    """Convert a DataFrame to DB-ready dicts without mutating the caller's DataFrame.

    - Converts pd.Timestamp values to stdlib datetime objects (avoiding pandas auto-coercion).
    - Converts numpy scalars to plain Python int/float/bool values.
    - Converts NaN, NaT, and pd.NA values to Python None (SQL NULL).
    """
    if df.empty:
        return []
    columns = list(df.columns)
    return [
        {col: _to_python_value(val) for col, val in zip(columns, row)}
        for row in df.itertuples(index=False, name=None)
    ]


def upsert_dataframe(
    engine: Engine,
    df: pd.DataFrame,
    schema: str,
    table: str,
    conflict_cols: Sequence[str],
    *,
    preserve_cols: Sequence[str] = (),
    batch_size: int = DEFAULT_UPSERT_BATCH_SIZE,
) -> int:
    """Batch-upsert rows into a PostgreSQL table using ON CONFLICT DO UPDATE."""
    if batch_size <= 0:
        raise ValueError(f"batch_size must be positive, got {batch_size}.")
    if df.empty:
        logger.info("No rows to upsert into %s.%s; skipping.", schema, table)
        return 0

    metadata = MetaData(schema=schema)
    tbl = Table(table, metadata, autoload_with=engine)
    table_cols = {c.name for c in tbl.columns}

    conflict_list = list(conflict_cols)
    missing_conflict = [col for col in conflict_list if col not in table_cols]
    if missing_conflict:
        raise ValueError(
            f"{schema}.{table}: unknown conflict column(s): {', '.join(missing_conflict)}."
        )

    input_cols = set(df.columns)
    unknown_cols = sorted(input_cols - table_cols)
    if unknown_cols:
        raise ValueError(
            f"{schema}.{table}: DataFrame has unexpected column(s): {', '.join(unknown_cols)}."
        )

    records = normalize_records(df)
    excluded_from_update = set(conflict_list) | set(preserve_cols)
    update_cols = [
        c.name
        for c in tbl.columns
        if c.name not in excluded_from_update and c.name in input_cols
    ]

    with engine.begin() as conn:
        for start in range(0, len(records), batch_size):
            chunk = records[start : start + batch_size]
            stmt = pg_insert(tbl).values(chunk)
            if update_cols:
                stmt = stmt.on_conflict_do_update(
                    index_elements=conflict_list,
                    set_={col: getattr(stmt.excluded, col) for col in update_cols},
                )
            else:
                stmt = stmt.on_conflict_do_nothing(index_elements=conflict_list)
            conn.execute(stmt)

    logger.info("Upserted %d rows into %s.%s.", len(records), schema, table)
    return len(records)
