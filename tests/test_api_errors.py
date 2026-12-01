from unittest.mock import Mock

import pytest
import requests

from pipelines import extract


def reply(status, payload=None):
    response = Mock(status_code=status)
    if status >= 400:
        response.raise_for_status.side_effect = requests.HTTPError(response=response)
    else:
        response.json.return_value = payload
    return response


def test_http_retries_with_timeout_and_can_recover(monkeypatch):
    get = Mock(side_effect=[requests.Timeout(), reply(503), reply(200, {"prices": [[1, 2]]})])
    sleep = Mock()
    monkeypatch.setattr(extract.requests, "get", get)
    monkeypatch.setattr(extract, "sleep", sleep)
    assert extract.fetch_json("CoinGecko", "https://example.invalid") == {"prices": [[1, 2]]}
    assert get.call_count == 3
    assert all(call.kwargs["timeout"] == (5, 20) for call in get.call_args_list)
    assert [call.args[0] for call in sleep.call_args_list] == [1, 2]


def test_http_4xx_stops_immediately(monkeypatch):
    get = Mock(return_value=reply(401))
    monkeypatch.setattr(extract.requests, "get", get)
    with pytest.raises(RuntimeError, match=r"CoinGecko \(BTC\): HTTP 401"):
        extract.extract_crypto("BTC", "bitcoin")
    get.assert_called_once()


def test_extract_stops_at_failed_source_and_can_run_again(monkeypatch):
    ok = reply(200, {"prices": [[1720000000000, 3000]]})
    get = Mock(side_effect=[ok, reply(503), reply(503), reply(503)])
    upsert = Mock()
    monkeypatch.setattr(extract.requests, "get", get)
    monkeypatch.setattr(extract, "sleep", Mock())
    monkeypatch.setattr(extract, "run_stock_extract", Mock())
    monkeypatch.setattr(extract, "upsert_to_raw", upsert)

    with pytest.raises(RuntimeError, match=r"CoinGecko \(ETH\): HTTP 503 on attempt 3"):
        extract.run_extract()
    assert upsert.call_count == 1
    assert upsert.call_args.args[0]["symbol"].item() == "BTC"

    rates = reply(200, {"date": "2026-01-01", "rates": {"VND": 25000, "EUR": 0.9, "JPY": 150}})
    get.side_effect = [ok, ok, rates]
    upsert.reset_mock()
    extract.run_extract()
    assert [call.args[1] for call in upsert.call_args_list] == [
        "crypto_prices", "crypto_prices", "exchange_rates"
    ]
    assert upsert.call_args_list[0].kwargs["conflict_cols"] == ["symbol", "timestamp_ms"]
