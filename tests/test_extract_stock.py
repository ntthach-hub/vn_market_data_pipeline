from datetime import date
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pandas as pd
import pytest

from pipelines.extract import (
    extract_crypto,
    extract_exchange_rates,
    extract_stock,
    extract_stock_csv,
    extract_stock_easystock,
    get_last_extracted_date,
    run_extract,
    run_stock_extract,
)


def test_stock_extraction_keeps_vietnam_trading_date_and_sql_columns(monkeypatch):
    monkeypatch.setenv("VNSTOCK_SOURCE", "fhsc")
    monkeypatch.setenv("FHSC_API_KEY", "test-key")
    market = Mock()
    monkeypatch.setitem(sys.modules, "vnstock", SimpleNamespace(Market=market))
    ohlcv = market.return_value.equity.return_value.ohlcv
    ohlcv.return_value = pd.DataFrame({
        "time": pd.to_datetime(["2026-11-19 18:00:00Z"]),
        "open": [95.0], "high": [97.0], "low": [94.0], "close": [96.0],
        "volume": [100], "extra_column": ["ignored"],
    })

    result = extract_stock("FPT", "2026-11-19", "2026-11-20")

    market.assert_called_once_with("fhsc")
    market.return_value.equity.assert_called_once_with("FPT")
    ohlcv.assert_called_once_with(start="2026-11-19", end="2026-11-20", interval="1D")
    assert list(result.columns) == [
        "time", "open", "high", "low", "close", "volume", "symbol", "ingested_at"
    ]
    assert result.loc[0, "time"] == date(2026, 11, 20)
    assert result.loc[0, "close"] == 96.0


def test_pipeline_reports_missing_stock_key_before_opening_database(monkeypatch):
    monkeypatch.delenv("STOCK_SOURCE", raising=False)
    monkeypatch.delenv("STOCK_CSV_DIR", raising=False)
    monkeypatch.setenv("VNSTOCK_SOURCE", "ssi")
    monkeypatch.setenv("SSI_API_KEY", "test-key")
    monkeypatch.delenv("SSI_API_SECRET", raising=False)
    database = Mock()
    monkeypatch.setattr("pipelines.extract.get_engine", database)

    with pytest.raises(ValueError, match="SSI_API_SECRET"):
        run_extract()

    database.assert_not_called()


def test_run_stock_extract_rejects_unknown_stock_source(monkeypatch):
    monkeypatch.setenv("STOCK_SOURCE", "invalid_provider")
    with pytest.raises(ValueError, match="Unsupported STOCK_SOURCE"):
        run_stock_extract()


def test_csv_stock_source_upserts_all_tickers_without_api_key(tmp_path, monkeypatch):
    monkeypatch.delenv("STOCK_SOURCE", raising=False)
    monkeypatch.setenv("STOCK_CSV_DIR", str(tmp_path))
    monkeypatch.delenv("VNSTOCK_SOURCE", raising=False)
    api = Mock()
    upsert = Mock()
    monkeypatch.setattr("pipelines.extract.extract_stock", api)
    monkeypatch.setattr("pipelines.extract.upsert_to_raw", upsert)

    for symbol in ("VNM", "VCB", "FPT"):
        (tmp_path / f"{symbol}.csv").write_text(
            "Ticker,Date,Open,High,Low,Close,Volume\n"
            f"{symbol},2026-11-19,95,97,94,96,100\n",
            encoding="utf-8-sig",
        )

    run_stock_extract()

    api.assert_not_called()
    assert [call.args[0].iloc[0]["symbol"] for call in upsert.call_args_list] == ["VNM", "VCB", "FPT"]
    for call in upsert.call_args_list:
        rows, table = call.args
        assert table == "stock_prices"
        assert call.kwargs["conflict_cols"] == ["symbol", "time"]
        assert rows.iloc[0]["time"] == date(2026, 11, 19)
        assert rows.iloc[0]["close"] == 96

    upsert.reset_mock()
    (tmp_path / "FPT.csv").unlink()
    with pytest.raises(FileNotFoundError, match="FPT.csv"):
        run_stock_extract()
    upsert.assert_not_called()


@pytest.mark.parametrize(
    "csv_body,error_pattern",
    [
        ("Ticker,Date,Open,High,Low,Close\nFPT,2026-11-19,95,97,94,96\n", "missing columns"),
        ("Ticker,Date,Open,High,Low,Close,Volume\nVCB,2026-11-19,95,97,94,96,100\n", "only ticker FPT"),
        (
            "Ticker,Date,Open,High,Low,Close,Volume\n"
            "FPT,2026-11-19,95,97,94,96,100\n"
            "FPT,2026-11-19,95,97,94,97,200\n",
            "duplicate trading dates",
        ),
        ("Ticker,Date,Open,High,Low,Close,Volume\nFPT,2026-11-19,95,97,94,0,100\n", "greater than zero"),
        ("Ticker,Date,Open,High,Low,Close,Volume\nFPT,2026-11-19,95,93,94,96,100\n", "OHLC bounds"),
        ("Ticker,Date,Open,High,Low,Close,Volume\nFPT,2026-11-19,95,97,96,96,100\n", "OHLC bounds"),
        ("Ticker,Date,Open,High,Low,Close,Volume\nFPT,2026-11-19,95,97,94,96,-5\n", "non-negative integer"),
        ("Ticker,Date,Open,High,Low,Close,Volume\nFPT,2026-11-19,95,97,94,96,12.5\n", "non-negative integer"),
    ],
)
def test_extract_stock_csv_rejects_invalid_data(tmp_path, csv_body, error_pattern):
    (tmp_path / "FPT.csv").write_text(csv_body, encoding="utf-8-sig")
    with pytest.raises(ValueError, match=error_pattern):
        extract_stock_csv(tmp_path, "FPT")


def test_easystock_json_source_upserts_incrementally_without_api_key(monkeypatch):
    monkeypatch.setenv("STOCK_SOURCE", "easystock")
    monkeypatch.delenv("VNSTOCK_SOURCE", raising=False)
    monkeypatch.setattr(
        "pipelines.extract.get_last_extracted_date",
        lambda table, symbol, col: date(2026, 11, 20),
    )
    monkeypatch.setattr(
        "pipelines.extract.fetch_json",
        lambda source, url, **kwargs: [
            # Legacy pre-window anomaly should be ignored because time < start_date.
            {"time": "2010-01-04", "open": 0, "high": 0, "low": 0, "close": 0, "volume": 0},
            {"time": "2026-11-19", "open": 90, "high": 92, "low": 89, "close": 91, "volume": 100},
            {"time": "2026-11-20", "open": 91, "high": 94, "low": 90, "close": 93, "volume": 200},
            {"time": "2026-12-01", "open": 95, "high": 97, "low": 94, "close": 96, "volume": None},
        ],
    )
    upsert = Mock()
    monkeypatch.setattr("pipelines.extract.upsert_to_raw", upsert)

    run_stock_extract()

    assert [call.args[0]["symbol"].iloc[0] for call in upsert.call_args_list] == ["VNM", "VCB", "FPT"]
    first_batch = upsert.call_args_list[0].args[0]
    assert list(first_batch["time"]) == [date(2026, 11, 20), date(2026, 12, 1)]
    assert list(first_batch["volume"]) == [200, 0]
    assert upsert.call_args_list[0].kwargs["conflict_cols"] == ["symbol", "time"]


def test_extract_stock_easystock_returns_empty_when_no_rows_in_window(monkeypatch):
    monkeypatch.setattr(
        "pipelines.extract.fetch_json",
        lambda *args, **kwargs: [
            {"time": "2026-11-19", "open": 90, "high": 92, "low": 89, "close": 91, "volume": 100},
        ],
    )
    result = extract_stock_easystock("FPT", date(2026, 12, 1))
    assert result.empty


def test_extract_stock_easystock_rejects_empty_payload(monkeypatch):
    monkeypatch.setattr("pipelines.extract.fetch_json", lambda *args, **kwargs: [])
    with pytest.raises(RuntimeError, match="no price observations"):
        extract_stock_easystock("FPT", date(2026, 11, 20))


def test_extract_stock_easystock_rejects_invalid_ohlc_inside_window(monkeypatch):
    monkeypatch.setattr(
        "pipelines.extract.fetch_json",
        lambda *args, **kwargs: [
            {"time": "2026-12-01", "open": 95, "high": 92, "low": 94, "close": 96, "volume": 100},
        ],
    )
    with pytest.raises(ValueError, match="OHLC bounds"):
        extract_stock_easystock("FPT", date(2026, 11, 20))


def test_extract_crypto_deduplicates_timestamps_and_validates_prices(monkeypatch):
    monkeypatch.setattr(
        "pipelines.extract.fetch_json",
        lambda *args, **kwargs: {
            "prices": [
                [1720000000000, 3000.0],
                [1720000000000, 3010.5],
                [1720003600000, 3020.0],
            ]
        },
    )
    df = extract_crypto("ETH", "ethereum", days=1)
    assert len(df) == 2
    assert df.loc[df["timestamp_ms"] == 1720000000000, "price_usd"].item() == 3010.5

    monkeypatch.setattr(
        "pipelines.extract.fetch_json",
        lambda *args, **kwargs: {"prices": [[1720000000000, -5]]},
    )
    with pytest.raises(ValueError, match="greater than zero"):
        extract_crypto("ETH", "ethereum", days=1)


def test_extract_exchange_rates_validates_inputs_and_values(monkeypatch):
    with pytest.raises(ValueError, match="at least one currency"):
        extract_exchange_rates("USD", [])

    monkeypatch.setattr(
        "pipelines.extract.fetch_json",
        lambda *args, **kwargs: {"date": "2026-12-01", "rates": {"VND": 0}},
    )
    with pytest.raises(ValueError, match="invalid rate"):
        extract_exchange_rates("USD", ["VND"])


def test_get_last_extracted_date_rejects_unwhitelisted_identifiers():
    with pytest.raises(ValueError, match="Unsupported raw table/column"):
        get_last_extracted_date("stock_prices; DROP TABLE raw.stock_prices", "FPT", "time")
    with pytest.raises(ValueError, match="Unsupported raw table/column"):
        get_last_extracted_date("stock_prices", "FPT", "close")
