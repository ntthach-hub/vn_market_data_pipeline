import os
import requests
import pandas as pd
from datetime import datetime, timedelta
from pathlib import Path
from time import sleep
from dotenv import load_dotenv
from sqlalchemy import create_engine, text, Table, MetaData
from sqlalchemy.dialects.postgresql import insert as pg_insert
from urllib.parse import quote_plus
from zoneinfo import ZoneInfo

load_dotenv()

STOCK_SOURCE_KEYS = {
    "ssi": ("SSI_API_KEY", "SSI_API_SECRET"),
    "dnse": ("DNSE_API_KEY", "DNSE_API_SECRET"),
    "fhsc": ("FHSC_API_KEY",),
    "tcbs": ("TCBS_API_KEY",),
}
STOCK_SYMBOLS = ("VNM", "VCB", "FPT")
RETRYABLE_HTTP_STATUS = {500, 502, 503, 504}


EASYSTOCK_DATA_URL = "https://easystock.vn/stock-data"


def get_stock_source() -> str:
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

# KẾT NỐI DATABASE
def get_engine():
    user = os.getenv('DB_USER')
    password = quote_plus(os.getenv('DB_PASSWORD'))
    host = os.getenv('DB_HOST')
    port = os.getenv('DB_PORT')
    dbname = os.getenv('DB_NAME')
    url = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{dbname}"
    return create_engine(url)

# UPSERT VÀO RAW LAYER
def upsert_to_raw(df: pd.DataFrame, table: str, conflict_cols: list):
    if df.empty:
        print(f"  Không có dòng mới cho raw.{table}, bỏ qua.")
        return

    # Chuyển đổi cột datetime thành string để SQLAlchemy xử lý đúng
    for col in df.select_dtypes(include=['datetime64']).columns:
        df[col] = df[col].astype(str)

    engine = get_engine()
    metadata = MetaData(schema="raw")
    tbl = Table(table, metadata, autoload_with=engine)

    records = df.to_dict(orient="records")

    update_cols = {
        c.name: c
        for c in tbl.columns
        if c.name not in conflict_cols and c.name not in ("id", "ingested_at")
    }

    stmt = pg_insert(tbl).values(records)
    stmt = stmt.on_conflict_do_update(
        index_elements=conflict_cols,
        set_={col: getattr(stmt.excluded, col) for col in update_cols},
    )

    with engine.begin() as conn:
        conn.execute(stmt)

    print(f"  Upserted {len(records)} rows vào raw.{table}")

# Lấy ngày cuối cùng đã extract (QUAN TRỌNG - PHẢI CÓ)
def get_last_extracted_date(table: str, symbol: str, date_col: str):
    engine = get_engine()
    query = text(f"SELECT MAX({date_col}) FROM raw.{table} WHERE symbol = :symbol")
    with engine.connect() as conn:
        result = conn.execute(query, {"symbol": symbol}).scalar()
    return result
# EXTRACT 1: VNSTOCK - Giá cổ phiếu
def extract_stock(symbol: str, start: str, end: str) -> pd.DataFrame:
    source = get_stock_source()
    from vnstock import Market

    print(f"  Extracting stock: {symbol} from {source} ({start} to {end})...")
    bars = Market(source).equity(symbol).ohlcv(start=start, end=end, interval="1D")
    columns = ["time", "open", "high", "low", "close", "volume"]
    if bars.empty:
        return pd.DataFrame(columns=[*columns, "symbol", "ingested_at"])
    df = bars.loc[:, columns].copy()
    trading_time = pd.to_datetime(df["time"])
    if trading_time.dt.tz is not None:
        trading_time = trading_time.dt.tz_convert("Asia/Ho_Chi_Minh")
    df["time"] = trading_time.dt.date
    df = df.drop_duplicates(subset=["time"], keep="last")
    df["symbol"] = symbol
    df["ingested_at"] = datetime.now()

    print(f"  Got {len(df)} rows for {symbol}")
    return df


def _validate_stock_frame(rows: pd.DataFrame, symbol: str, source_label: str) -> pd.DataFrame:
    """Validate normalized OHLCV stock rows and enforce database types."""
    rows["symbol"] = rows["symbol"].astype("string").str.strip().str.upper()
    if rows.empty or rows["symbol"].isna().any() or (rows["symbol"] != symbol).any():
        raise ValueError(f"{source_label}: expected at least one row and only ticker {symbol}.")
    rows["time"] = pd.to_datetime(rows["time"], format="%Y-%m-%d", errors="raise").dt.date
    if rows["time"].isna().any() or rows.duplicated(["symbol", "time"]).any():
        raise ValueError(f"{source_label}: found missing or duplicate trading dates.")
    prices = ["open", "high", "low", "close"]
    for column in [*prices, "volume"]:
        rows[column] = pd.to_numeric(rows[column], errors="raise")
    if not ((rows[prices] > 0) & (rows[prices] < float("inf"))).all().all():
        raise ValueError(f"{source_label}: OHLC prices must be finite and greater than zero.")
    volume = rows["volume"]
    if not ((volume >= 0) & (volume % 1 == 0) & (volume < 2**63)).all():
        raise ValueError(f"{source_label}: volume must be a non-negative integer within BIGINT range.")
    rows["volume"] = volume.astype("int64")
    return rows


def extract_stock_csv(directory: Path, symbol: str) -> pd.DataFrame:
    """Read a daily OHLCV export with prices in thousands of VND."""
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
    print(f"  Read {len(rows)} historical stock rows from {path.name} ({rows['time'].min()} to {rows['time'].max()}).")
    return rows


def extract_stock_easystock(symbol: str, start_date) -> pd.DataFrame:
    """Fetch daily OHLCV JSON from EasyStock public data without an API key."""
    print(f"  Extracting stock: {symbol} from EasyStock JSON (>= {start_date.isoformat()})...")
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
    rows["symbol"] = symbol
    rows = rows.loc[:, ["symbol", "time", "open", "high", "low", "close", "volume"]]
    rows = _validate_stock_frame(rows, symbol, f"EasyStock ({symbol})")
    rows = rows[rows["time"] >= start_date].copy()
    if rows.empty:
        return rows
    rows["ingested_at"] = datetime.now()
    print(f"  Got {len(rows)} rows for {symbol} ({rows['time'].min()} to {rows['time'].max()})")
    return rows


def run_stock_extract():
    stock_source = os.getenv("STOCK_SOURCE", "").strip().lower()
    if stock_source == "easystock":
        today = datetime.now(ZoneInfo("Asia/Ho_Chi_Minh")).date()
        for symbol in STOCK_SYMBOLS:
            last_date = get_last_extracted_date("stock_prices", symbol, "time")
            start = last_date or today - timedelta(days=365)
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
    today = datetime.now(ZoneInfo("Asia/Ho_Chi_Minh")).date()
    for symbol in STOCK_SYMBOLS:
        last_date = get_last_extracted_date("stock_prices", symbol, "time")
        start = last_date or today - timedelta(days=365)
        batch = extract_stock(symbol, start.isoformat(), today.isoformat())
        upsert_to_raw(batch, "stock_prices", conflict_cols=["symbol", "time"])


def fetch_json(
    source: str, url: str, *, params: dict | None = None, expected_type: type = dict
):
    for attempt in range(1, 4):
        try:
            response = requests.get(url, params=params, timeout=(5, 20))
            response.raise_for_status()
        except requests.HTTPError as exc:
            status = exc.response.status_code
            if status not in RETRYABLE_HTTP_STATUS or attempt == 3:
                raise RuntimeError(f"{source}: HTTP {status} on attempt {attempt}.") from exc
            problem = f"HTTP {status}"
        except (requests.Timeout, requests.ConnectionError) as exc:
            if attempt == 3:
                raise RuntimeError(f"{source}: {type(exc).__name__} after 3 attempts.") from exc
            problem = type(exc).__name__
        else:
            try:
                payload = response.json()
            except ValueError as exc:
                raise RuntimeError(f"{source}: invalid JSON response.") from exc
            if not isinstance(payload, expected_type):
                raise RuntimeError(f"{source}: expected a JSON {expected_type.__name__}.")
            return payload

        print(f"  {source}: {problem} on attempt {attempt}/3. Retrying...")
        sleep(attempt)


# EXTRACT 2: COINGECKO - Giá crypto
def extract_crypto(symbol: str, coin_id: str, days: int = 30) -> pd.DataFrame:
    print(f"  Extracting crypto: {symbol} ({days} days)...")

    data = fetch_json(
        f"CoinGecko ({symbol})",
        f"https://api.coingecko.com/api/v3/coins/{coin_id}/market_chart",
        params={"vs_currency": "usd", "days": str(days)}
    )
    prices = data.get("prices")
    if not isinstance(prices, list) or not prices:
        raise RuntimeError(f"CoinGecko ({symbol}): response has no price observations.")
    df = pd.DataFrame(prices, columns=["timestamp_ms", "price_usd"])
    df["symbol"] = symbol
    df["ingested_at"] = datetime.now()

    print(f"   Got {len(df)} rows for {symbol}")
    return df

# EXTRACT 3: EXCHANGE RATE - Tỉ giá
def extract_exchange_rates(base: str = "USD", targets: list = ["VND", "EUR"]) -> pd.DataFrame:
    print(f"  Extracting exchange rates: {base} -> {targets}...")

    data = fetch_json("ExchangeRate-API", f"https://api.exchangerate-api.com/v4/latest/{base}")
    rates = data.get("rates")
    if not data.get("date") or not isinstance(rates, dict) or any(
        rates.get(target) is None for target in targets
    ):
        raise RuntimeError(f"ExchangeRate-API: missing date or requested {base} rates.")

    rows = []
    for target in targets:
        rows.append({
            "base": base,
            "target": target,
            "rate": rates[target],
            "date": data["date"],
            "ingested_at": datetime.now()
        })

    df = pd.DataFrame(rows)
    print(f"   Got {len(df)} exchange rates")
    return df

# HÀM CHÍNH
def run_extract():
    print("=" * 50)
    print("EXTRACT PHASE")
    print("=" * 50)


    run_stock_extract()
 
    # Crypto: CoinGecko luôn trả nguyên cửa sổ N ngày gần nhất,
    # upsert xử lý phần trùng lặp giúp mình.
    df = extract_crypto("BTC", "bitcoin", days=30)
    upsert_to_raw(df, "crypto_prices", conflict_cols=["symbol", "timestamp_ms"])
 
    df = extract_crypto("ETH", "ethereum", days=30)
    upsert_to_raw(df, "crypto_prices", conflict_cols=["symbol", "timestamp_ms"])
 
    # Exchange rate: API luôn trả tỉ giá tại thời điểm gọi.
    df = extract_exchange_rates("USD", ["VND", "EUR", "JPY"])
    upsert_to_raw(df, "exchange_rates", conflict_cols=["base", "target", "date"])
 
    print("\n Extract phase complete!")
if __name__ == "__main__":
    run_extract()
