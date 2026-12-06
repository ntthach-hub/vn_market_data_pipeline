"""Manual smoke test for the three data sources without writing to PostgreSQL.

Run from the repository root:
    python scripts/smoke_test_apis.py
"""

from datetime import datetime, timedelta
import os
from pathlib import Path
import sys

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipelines.config import VN_TIMEZONE, setup_logging
from pipelines.extract import (
    extract_crypto,
    extract_exchange_rates,
    extract_stock,
    extract_stock_csv,
    extract_stock_easystock,
)


def _preview_stock(symbol: str, start_date, end_date):
    stock_source = os.getenv("STOCK_SOURCE", "").strip().lower()
    if stock_source == "easystock":
        return extract_stock_easystock(symbol, start_date)
    csv_dir = os.getenv("STOCK_CSV_DIR", "").strip()
    if csv_dir:
        return extract_stock_csv(Path(csv_dir), symbol)
    return extract_stock(symbol, start_date.isoformat(), end_date.isoformat())


def main() -> None:
    setup_logging()
    today = datetime.now(VN_TIMEZONE).date()
    start = today - timedelta(days=7)
    print(_preview_stock("VNM", start, today).head(3))
    print(extract_crypto("BTC", "bitcoin", days=7).head(3))
    print(extract_exchange_rates().head(3))


if __name__ == "__main__":
    main()
