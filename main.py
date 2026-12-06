"""Entrypoint for running the full VN Market Data batch ETL pipeline."""

from __future__ import annotations

import logging
import os
from time import perf_counter

from pipelines.config import setup_logging
from pipelines.db import dispose_engine
from pipelines.extract import run_extract
from pipelines.load import run_load
from pipelines.transform import run_transform
from pipelines.validate import run_validate

logger = logging.getLogger(__name__)


def run_pipeline() -> None:
    """Execute Extract -> Transform -> Load -> Validate and dispose DB pools cleanly."""
    setup_logging()
    started = perf_counter()
    logger.info("Starting VN Market Data Pipeline...")
    logger.info("Target database: %s", os.getenv("DB_NAME", "(not configured)"))

    phases = (
        ("extract", run_extract),
        ("transform", run_transform),
        ("load", run_load),
        ("validate", run_validate),
    )

    try:
        for name, fn in phases:
            phase_start = perf_counter()
            fn()
            logger.info("Phase '%s' finished in %.2fs.", name, perf_counter() - phase_start)
    finally:
        dispose_engine()

    logger.info("Pipeline complete in %.2fs.", perf_counter() - started)


if __name__ == "__main__":
    run_pipeline()
