from datetime import date
from decimal import Decimal

from futures.finam_adapter import parse_finam_futures_contract


def valid_asset(**overrides):
    asset = {
        "type": "FUTURE",
        "ticker": "Si-3.27",
        "mic": "RTSX",
        "symbol": "Si-3.27@RTSX",
        "decimals": 0,
        "min_step": "1",
        "quote_currency": "RUB",
        "price_cost": 1,
        "lot_size": {"value": "10"},
        "future_details": {
            "expiration_date": "2027-03-18T00:00:00Z",
            "contract_size": {"value": "1000"},
        },
    }
    asset.update(overrides)
    return asset


def valid_params(**overrides):
    params = {
        "is_tradable": True,
        "trade_lot_size": "1",
        "long_initial_margin": {
            "currency_code": "RUB", "units": "12000", "nanos": 0
        },
        "short_initial_margin": {
            "currency_code": "RUB", "units": "12500", "nanos": 0
        },
    }
    params.update(overrides)
    return params


def test_parse_finam_future_metadata_without_inventing_tick_value():
    spec = parse_finam_futures_contract(valid_asset(), valid_params())
    assert spec is not None
    assert spec.symbol == "SI-3.27@RTSX"
    assert spec.price_tick == Decimal("1")
    assert spec.contract_size == Decimal("1000")
    assert spec.contract_size_source == "FINAM_GET_ASSET_FUTURE_DETAILS_CONTRACT_SIZE"
    assert spec.exchange_lot_size == Decimal("10")
    assert spec.exchange_lot_size_source == "FINAM_GET_ASSET_LOT_SIZE"
    assert spec.quantity_step == 1
    assert spec.quantity_step_source == "FINAM_GET_ASSET_PARAMS_TRADE_LOT_SIZE"
    assert spec.has_verified_contract_size
    assert spec.initial_margin_long == Decimal("12000")
    assert spec.initial_margin_short == Decimal("12500")
    assert spec.expiration_date == date(2027, 3, 18)
    assert spec.last_trade_date is None
    assert spec.tick_value == Decimal("1")
    assert spec.price_cost == Decimal("1")
    assert spec.tick_value_source == "FINAM_GET_ASSET_PRICE_COST"
    assert spec.price_cost_source == "FINAM_GET_ASSET_PRICE_COST"
    assert spec.has_verified_price_cost
    assert spec.has_complete_pnl_spec


def test_missing_exchange_lot_size_is_not_inferred_from_contract_size_or_trade_lot_size():
    spec = parse_finam_futures_contract(
        valid_asset(lot_size=None), valid_params(trade_lot_size="1")
    )
    assert spec is not None
    assert spec.exchange_lot_size is None
    assert spec.exchange_lot_size_source == "unknown"
    assert spec.quantity_step == 1
    assert spec.contract_size == Decimal("1000")


def test_missing_contract_size_is_retained_as_unverified_not_invented():
    asset = valid_asset(future_details={"expiration_date": "2027-03-18T00:00:00Z"})
    spec = parse_finam_futures_contract(asset, valid_params())
    assert spec is not None
    assert spec.contract_size is None
    assert spec.contract_size_source == "unknown"
    assert not spec.has_verified_contract_size


def test_parse_non_future_returns_none():
    assert parse_finam_futures_contract(
        valid_asset(type="STOCK"), valid_params()
    ) is None


def test_parser_rejects_contract_without_fixed_price_tick():
    assert parse_finam_futures_contract(
        valid_asset(min_step="0"), valid_params()
    ) is None


def test_parser_rejects_missing_or_invalid_contract_quantity_step():
    assert parse_finam_futures_contract(
        valid_asset(), {key: value for key, value in valid_params().items() if key != "trade_lot_size"}
    ) is None
    assert parse_finam_futures_contract(
        valid_asset(), valid_params(trade_lot_size="1.5")
    ) is None


def test_parser_does_not_treat_string_false_as_tradable():
    spec = parse_finam_futures_contract(
        valid_asset(), valid_params(is_tradable="false")
    )
    assert spec is not None
    assert spec.is_tradable is False


def test_parser_keeps_unknown_margin_and_tradeability_unconfirmed():
    spec = parse_finam_futures_contract(
        valid_asset(), {"is_tradable": False, "trade_lot_size": "1"}
    )
    assert spec is not None
    assert spec.initial_margin_long is None
    assert spec.initial_margin_short is None
    assert spec.is_tradable is False


def test_finam_client_discovers_futures_using_exact_mic_and_readonly_account():
    import asyncio
    from finam_client import FinamBrokerClient

    client = FinamBrokerClient(token="unit-test-token")
    client.jwt_token = "unit-test-jwt"
    client.metadata_account_id = "READONLY-ACCOUNT"

    async def get_assets():
        return [
            {"type": "FUTURE", "ticker": "SIH7", "name": "Si-3.27", "mic": "RTSX", "symbol": "SIH7@RTSX"},
            {"type": "STOCK", "ticker": "SBER", "mic": "MISX", "symbol": "SBER@MISX"},
        ]

    async def get_asset(symbol, account_id=None):
        assert symbol == "SIH7@RTSX" and account_id == "READONLY-ACCOUNT"
        return valid_asset()

    async def get_asset_params(symbol, account_id=None):
        assert symbol == "SIH7@RTSX" and account_id == "READONLY-ACCOUNT"
        return valid_params()

    client.get_assets = get_assets
    client.get_asset = get_asset
    client.get_asset_params = get_asset_params
    specs = asyncio.run(client.get_futures_contract_specs())

    assert len(specs) == 1
    spec = specs[0]
    assert spec.symbol == "SI-3.27@RTSX"
    assert spec.last_trade_date is None
    assert spec.expiration_date == date(2027, 3, 18)
    assert spec.is_tradable is True
    assert spec.tick_value == Decimal("1")
    assert spec.tick_value_source == "FINAM_GET_ASSET_PRICE_COST"
    counts = client._futures_contract_discovery_diagnostics["verified_spec_counts"]
    assert counts["price_tick"] == 1
    assert counts["complete_pnl_spec"] == 1
    assert counts["complete_margin"] == 1


def test_get_all_assets_reads_active_paginated_catalog(monkeypatch):
    import asyncio
    from finam_client import FinamBrokerClient

    responses = [
        {
            "assets": [{
                "symbol": "SI-3.27@RTSX", "ticker": "SI-3.27",
                "mic": "RTSX", "type": "FUTURE",
            }],
            "next_cursor": "next-page",
        },
        {
            "assets": [{
                "symbol": "CNY-3.27@RTSX", "ticker": "CNY-3.27",
                "mic": "RTSX", "type": "FUTURE",
            }],
            "next_cursor": "",
        },
    ]
    requests = []

    class Response:
        def __init__(self, payload):
            self.payload = payload

        def raise_for_status(self):
            return None

        def json(self):
            return self.payload

    class AsyncClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def get(self, url, *, headers, params=None):
            requests.append((url, dict(params or {})))
            return Response(responses[len(requests) - 1])

    client = FinamBrokerClient(token="test-token")
    client.jwt_token = "test-jwt"
    monkeypatch.setattr("exchange.finam_asset_metadata.httpx.AsyncClient", AsyncClient)

    assets = asyncio.run(client.get_all_assets(only_active=True))
    assert [item["ticker"] for item in assets] == ["SI-3.27", "CNY-3.27"]
    assert requests[0][1] == {"only_active": "true"}
    assert requests[1][1] == {"only_active": "true", "cursor": "next-page"}


def test_futures_discovery_excludes_non_rtsx_mics_before_metadata_calls(monkeypatch):
    import asyncio
    from finam_client import FinamBrokerClient

    client = FinamBrokerClient(token="test-token")
    client.jwt_token = "test-jwt"
    client.metadata_account_id = "READONLY-ACCOUNT"
    requested = []

    async def get_assets():
        return []

    async def get_all_assets(*, only_active=True, max_pages=40):
        return [
            {"symbol": "SI-3.27@RTSX", "ticker": "SI-3.27", "mic": "RTSX", "type": "FUTURE"},
            {"symbol": "NGF27@XNYM", "ticker": "NGF27", "mic": "XNYM", "type": "FUTURE"},
            {"symbol": "CLF27@XNYM", "ticker": "CLF27", "mic": "XNYM", "type": "FUTURE"},
            {"symbol": "SBER@MISX", "ticker": "SBER", "mic": "MISX", "type": "STOCK"},
        ]

    async def get_asset(symbol, account_id=None):
        requested.append(("asset", symbol))
        return valid_asset()

    async def get_asset_params(symbol, account_id=None):
        requested.append(("params", symbol))
        return valid_params()

    client.get_assets = get_assets
    client.get_all_assets = get_all_assets
    client.get_asset = get_asset
    client.get_asset_params = get_asset_params

    specs = asyncio.run(client.get_futures_contract_specs())
    assert len(specs) == 1
    assert specs[0].symbol == "SI-3.27@RTSX"
    assert requested == [("asset", "SI-3.27@RTSX"), ("params", "SI-3.27@RTSX")]
    diagnostics = client._futures_contract_discovery_diagnostics
    assert diagnostics["target_mics"] == ["RTSX"]
    assert diagnostics["future_catalog_count"] == 3
    assert diagnostics["future_candidate_count"] == 1
    assert diagnostics["excluded_future_count"] == 2
    assert diagnostics["excluded_future_mics"] == {"XNYM": 2}


def test_futures_discovery_calls_priority_callback_before_remaining_metadata(monkeypatch):
    import asyncio
    from finam_client import FinamBrokerClient

    client = FinamBrokerClient(token="test-token")
    client.jwt_token = "test-jwt"
    client.metadata_account_id = "READONLY-ACCOUNT"
    client._futures_priority_symbols = ("PRIORITY@RTSX",)
    events = []

    async def get_assets():
        return [
            {
                "type": "FUTURE", "ticker": "OTHER", "mic": "RTSX",
                "symbol": "OTHER@RTSX",
            },
            {
                "type": "FUTURE", "ticker": "PRIORITY", "mic": "RTSX",
                "symbol": "PRIORITY@RTSX",
            },
        ]

    async def get_asset(symbol, account_id=None):
        events.append(f"asset:{symbol}")
        return valid_asset(
            ticker=symbol.split("@", 1)[0],
            symbol=symbol,
        )

    async def get_asset_params(symbol, account_id=None):
        events.append(f"params:{symbol}")
        return valid_params()

    async def priority_callback(specs, diagnostics):
        events.append("priority_callback")
        assert [spec.symbol for spec in specs] == ["PRIORITY@RTSX"]
        assert diagnostics["priority_metadata"]["completed_symbols"] == [
            "PRIORITY@RTSX"
        ]
        assert diagnostics["metadata_enrichment"]["processed_candidates"] == 1
        assert diagnostics["metadata_enrichment"]["remaining_candidates"] == 1

    client.get_assets = get_assets
    client.get_asset = get_asset
    client.get_asset_params = get_asset_params
    client._futures_priority_specs_callback = priority_callback

    specs = asyncio.run(client.get_futures_contract_specs())

    callback_index = events.index("priority_callback")
    other_request_indices = [
        index for index, event in enumerate(events)
        if event.endswith(":OTHER@RTSX")
    ]
    assert other_request_indices
    assert callback_index < min(other_request_indices)
    assert [spec.symbol for spec in specs] == [
        "PRIORITY@RTSX", "OTHER@RTSX"
    ]
    diagnostics = client._futures_contract_discovery_diagnostics
    assert diagnostics["metadata_enrichment"]["processed_candidates"] == 2
    assert diagnostics["metadata_enrichment"]["remaining_candidates"] == 0
    assert diagnostics["priority_metadata"]["status"] == "COMPLETE"
    assert diagnostics["full_catalog_enrichment_pending"] is False
    assert diagnostics["priority_market_data"]["catalog_enrichment_pending"] is False



def test_futures_discovery_falls_back_to_full_active_catalog(monkeypatch):
    import asyncio
    from datetime import date
    from decimal import Decimal
    from finam_client import FinamBrokerClient

    client = FinamBrokerClient(token="test-token")
    client.jwt_token = "test-jwt"
    client.metadata_account_id = "READONLY-ACCOUNT"

    async def get_assets():
        return [{"symbol": "SBER@MISX", "ticker": "SBER", "mic": "MISX", "type": "STOCK"}]

    async def get_all_assets(*, only_active=True, max_pages=50):
        assert only_active is True
        assert max_pages == 50
        client._finam_all_assets_diagnostics = {
            "pages_scanned": 50,
            "page_limit": 50,
            "asset_count": 150000,
            "pagination_truncated": True,
        }
        return [{
            "symbol": "Si-3.27@RTSX", "ticker": "Si-3.27",
            "mic": "RTSX", "type": "FUTURE",
        }]

    async def get_asset(symbol, account_id=None):
        return valid_asset()

    async def get_asset_params(symbol, account_id=None):
        return valid_params()

    client.get_assets = get_assets
    client.get_all_assets = get_all_assets
    client.get_asset = get_asset
    client.get_asset_params = get_asset_params

    specs = asyncio.run(client.get_futures_contract_specs())
    assert len(specs) == 1
    assert specs[0].symbol == "SI-3.27@RTSX"
    assert client._futures_contract_discovery_diagnostics["catalog_source"] == "ASSETS_ALL_ACTIVE_FALLBACK"
    diagnostics = client._futures_contract_discovery_diagnostics
    assert diagnostics["future_candidate_count"] == 1
    assert diagnostics["status"] == "PARTIAL_CATALOG"
    assert "FINAM_ASSET_CATALOG_PAGINATION_TRUNCATED" in diagnostics["reasons"]

def test_finam_adapter_parses_fixed_price_tick_without_bands():
    from futures.finam_adapter import parse_finam_futures_contract

    asset = {
        "type": "FUTURE", "ticker": "SIH7", "mic": "RTSX",
        "min_step": "1", "decimals": 0, "quote_currency": "RUB",
        "future_details": {"contract_size": {"value": "1000"}},
    }
    spec = parse_finam_futures_contract(asset, {
        "trade_lot_size": "1", "is_tradable": True,
    })
    assert spec is not None
    assert spec.price_tick == Decimal("1")
    assert spec.price_tick_bands == ()


def test_finam_adapter_parses_official_two_tier_price_step_threshold():
    from futures.finam_adapter import parse_finam_futures_contract

    asset = {
        "type": "FUTURE", "ticker": "TEST", "mic": "RTSX",
        "min_step": 0, "decimals": 2, "quote_currency": "RUB",
        "price_step": {
            "step": {"value": "0.01"},
            "threshold_price": {"value": "100"},
            "step_from_threshold": {"value": "0.05"},
        },
    }
    spec = parse_finam_futures_contract(asset, {
        "trade_lot_size": "1", "is_tradable": True,
    })
    assert spec is not None
    assert spec.price_tick == Decimal("0.01")
    assert spec.price_tick_for("99.99") == Decimal("0.01")
    assert spec.price_tick_for("100") == Decimal("0.05")
    assert spec.price_tick_for("100.01") == Decimal("0.05")


def test_finam_adapter_blocks_zero_min_step_without_valid_price_step():
    from futures.finam_adapter import parse_finam_futures_contract

    base = {
        "type": "FUTURE", "ticker": "TEST", "mic": "RTSX",
        "min_step": 0, "decimals": 2, "quote_currency": "RUB",
    }
    params = {"trade_lot_size": "1", "is_tradable": True}
    assert parse_finam_futures_contract(base, params) is None
    malformed = {**base, "price_step": {
        "step": "0.01", "threshold_price": "bad",
        "step_from_threshold": "0.05",
    }}
    assert parse_finam_futures_contract(malformed, params) is None


def test_finam_adapter_preserves_fractional_nanos_in_price_step_threshold():
    asset = {
        "type": "FUTURE", "ticker": "TEST", "mic": "RTSX",
        "min_step": 0, "decimals": 2, "quote_currency": "RUB",
        "price_step": {
            "step": {"value": "0.01"},
            "threshold_price": {"units": "100", "nanos": 500000000},
            "step_from_threshold": {"value": "0.05"},
        },
    }
    spec = parse_finam_futures_contract(asset, {
        "trade_lot_size": "1", "is_tradable": True,
    })
    assert spec is not None
    assert spec.price_tick_for("100.49") == Decimal("0.01")
    assert spec.price_tick_for("100.5") == Decimal("0.05")


def test_finam_adapter_rejects_non_finite_price_step_threshold():
    asset = {
        "type": "FUTURE", "ticker": "TEST", "mic": "RTSX",
        "min_step": 0, "decimals": 2, "quote_currency": "RUB",
        "price_step": {
            "step": "0.01", "threshold_price": {"units": "NaN", "nanos": 0},
            "step_from_threshold": "0.05",
        },
    }
    assert parse_finam_futures_contract(asset, {
        "trade_lot_size": "1", "is_tradable": True,
    }) is None



def test_parser_rejects_margin_currency_mismatch():
    params = valid_params(
        short_initial_margin={
            "currency_code": "USD", "units": "12500", "nanos": 0
        }
    )
    assert parse_finam_futures_contract(valid_asset(), params) is None


def test_parser_keeps_pnl_unconfirmed_when_price_cost_is_missing():
    spec = parse_finam_futures_contract(
        valid_asset(price_cost=None), valid_params()
    )
    assert spec is not None
    assert spec.price_cost is None
    assert spec.tick_value is None
    assert not spec.has_complete_pnl_spec



def test_parser_rejects_margin_without_explicit_currency():
    params = valid_params(
        long_initial_margin={"units": "12000", "nanos": 0}
    )
    assert parse_finam_futures_contract(valid_asset(), params) is None



def test_get_all_assets_marks_repeated_cursor_as_incomplete(monkeypatch):
    import asyncio
    from finam_client import FinamBrokerClient

    class Response:
        def __init__(self, payload):
            self.payload = payload

        def raise_for_status(self):
            return None

        def json(self):
            return self.payload

    calls = {"count": 0}

    class AsyncClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def get(self, url, *, headers, params=None):
            calls["count"] += 1
            if calls["count"] == 1:
                return Response({"assets": [{"ticker": "SIH7", "mic": "RTSX"}], "next_cursor": "loop"})
            return Response({"assets": [{"ticker": "EUZ7", "mic": "RTSX"}], "next_cursor": "loop"})

    client = FinamBrokerClient(token="test-token")
    client.jwt_token = "test-jwt"
    monkeypatch.setattr("exchange.finam_asset_metadata.httpx.AsyncClient", AsyncClient)

    assets = asyncio.run(client.get_all_assets(max_pages=10))
    assert len(assets) == 2
    diagnostics = client._finam_all_assets_diagnostics
    assert diagnostics["complete"] is False
    assert diagnostics["pagination_truncated"] is True
    assert diagnostics["stop_reason"] == "REPEATED_CURSOR"
    assert diagnostics["error_kind"] == "PAGINATION_CURSOR_LOOP"


def test_get_all_assets_stops_between_pages_when_jwt_rotates(monkeypatch):
    import asyncio
    from finam_client import FinamBrokerClient

    client = FinamBrokerClient(token="test-token")
    client.jwt_token = "jwt-before"
    calls = []

    class Payload(dict):
        def get(self, key, default=None):
            value = super().get(key, default)
            if key == "next_cursor":
                client.jwt_token = "jwt-after"
            return value

    class Response:
        def raise_for_status(self):
            return None

        def json(self):
            return Payload({
                "assets": [{"ticker": "SIH7", "mic": "RTSX"}],
                "next_cursor": "page-2",
            })

    class AsyncClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def get(self, url, *, headers, params=None):
            calls.append((dict(params or {}), headers["Authorization"]))
            return Response()

    monkeypatch.setattr("exchange.finam_asset_metadata.httpx.AsyncClient", AsyncClient)
    assets = asyncio.run(client.get_all_assets(max_pages=10))

    assert [item["ticker"] for item in assets] == ["SIH7"]
    assert len(calls) == 1
    assert calls[0][1] == "Bearer jwt-before"
    diagnostics = client._finam_all_assets_diagnostics
    assert diagnostics["complete"] is False
    assert diagnostics["pagination_truncated"] is True
    assert diagnostics["stop_reason"] == "SESSION_CHANGED"
    assert diagnostics["error_kind"] == "JWT_ROTATED_DURING_PAGINATION"
    assert diagnostics["next_cursor_pending"] is True


def test_get_all_assets_discards_page_returned_after_jwt_rotation(monkeypatch):
    import asyncio
    from finam_client import FinamBrokerClient

    client = FinamBrokerClient(token="test-token")
    client.jwt_token = "jwt-before"
    calls = []

    class Response:
        def __init__(self, payload):
            self.payload = payload

        def raise_for_status(self):
            return None

        def json(self):
            return self.payload

    class AsyncClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def get(self, url, *, headers, params=None):
            calls.append((dict(params or {}), headers["Authorization"]))
            if len(calls) == 1:
                return Response({
                    "assets": [{"ticker": "SIH7", "mic": "RTSX"}],
                    "next_cursor": "page-2",
                })
            client.jwt_token = "jwt-after"
            return Response({
                "assets": [{"ticker": "EUZ7", "mic": "RTSX"}],
                "next_cursor": "",
            })

    monkeypatch.setattr("exchange.finam_asset_metadata.httpx.AsyncClient", AsyncClient)
    assets = asyncio.run(client.get_all_assets(max_pages=10))

    assert [item["ticker"] for item in assets] == ["SIH7"]
    assert len(calls) == 2
    assert all(header == "Bearer jwt-before" for _, header in calls)
    diagnostics = client._finam_all_assets_diagnostics
    assert diagnostics["pages_scanned"] == 1
    assert diagnostics["complete"] is False
    assert diagnostics["pagination_truncated"] is True
    assert diagnostics["stop_reason"] == "SESSION_CHANGED"
    assert diagnostics["error_kind"] == "JWT_ROTATED_DURING_PAGINATION"
    assert diagnostics["next_cursor_pending"] is True


def test_get_all_assets_marks_http_failure_after_partial_page_as_incomplete(monkeypatch):
    import asyncio
    import httpx
    from finam_client import FinamBrokerClient

    class Response:
        def __init__(self, payload):
            self.payload = payload

        def raise_for_status(self):
            return None

        def json(self):
            return self.payload

    calls = {"count": 0}

    class AsyncClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def get(self, url, *, headers, params=None):
            calls["count"] += 1
            if calls["count"] == 1:
                return Response({"assets": [{"ticker": "SIH7", "mic": "RTSX"}], "next_cursor": "page-2"})
            request = httpx.Request("GET", url)
            response = httpx.Response(503, request=request)
            raise httpx.HTTPStatusError("unavailable", request=request, response=response)

    client = FinamBrokerClient(token="test-token")
    client.jwt_token = "test-jwt"
    monkeypatch.setattr("exchange.finam_asset_metadata.httpx.AsyncClient", AsyncClient)

    assets = asyncio.run(client.get_all_assets(max_pages=10))
    assert len(assets) == 1
    diagnostics = client._finam_all_assets_diagnostics
    assert diagnostics["complete"] is False
    assert diagnostics["pagination_truncated"] is True
    assert diagnostics["stop_reason"] == "HTTP_ERROR"
    assert diagnostics["error_kind"] == "HTTP_503"


def test_get_all_assets_marks_successful_terminal_page_complete(monkeypatch):
    import asyncio
    from finam_client import FinamBrokerClient

    class Response:
        def raise_for_status(self):
            return None

        def json(self):
            return {"assets": [{"ticker": "SIH7", "mic": "RTSX"}], "next_cursor": ""}

    class AsyncClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, exc_type, exc, tb):
            return False

        async def get(self, url, *, headers, params=None):
            return Response()

    client = FinamBrokerClient(token="test-token")
    client.jwt_token = "test-jwt"
    monkeypatch.setattr("exchange.finam_asset_metadata.httpx.AsyncClient", AsyncClient)

    assets = asyncio.run(client.get_all_assets(max_pages=10))
    assert len(assets) == 1
    diagnostics = client._finam_all_assets_diagnostics
    assert diagnostics["complete"] is True
    assert diagnostics["pagination_truncated"] is False
    assert diagnostics["stop_reason"] == "END_OF_CATALOG"



def test_finam_adapter_rejects_symbol_mic_mismatch():
    assert parse_finam_futures_contract(
        valid_asset(symbol="SI-3.27@XNYM"), valid_params()
    ) is None


def test_finam_adapter_rejects_symbol_ticker_mismatch():
    assert parse_finam_futures_contract(
        valid_asset(ticker="NG-3.27"), valid_params()
    ) is None


def test_finam_adapter_rejects_ambiguous_symbol_and_missing_mic():
    assert parse_finam_futures_contract(
        valid_asset(symbol="SI-3.27@RTSX@XNYM"), valid_params()
    ) is None
    assert parse_finam_futures_contract(
        valid_asset(mic=""), valid_params()
    ) is None


def test_finam_adapter_builds_symbol_only_from_explicit_ticker_and_mic():
    asset = valid_asset()
    asset.pop("symbol")
    spec = parse_finam_futures_contract(asset, valid_params())
    assert spec is not None
    assert spec.symbol == "SI-3.27@RTSX"
    assert spec.exchange == "RTSX"



def test_tick_value_conflict_is_a_readiness_blocker_even_without_reviewed_reference():
    from futures.contracts import FuturesContractSpec
    from futures.contract_registry import FuturesContractRegistry

    spec = FuturesContractSpec(
        symbol="TEST@RTSX",
        exchange="RTSX",
        currency="RUB",
        price_tick=Decimal("1"),
        tick_value=Decimal("1"),
        tick_value_source="FINAM_GET_ASSET_PRICE_COST",
        initial_margin_long=Decimal("100"),
        initial_margin_short=Decimal("100"),
        expiration_date=date(2027, 3, 18),
        last_trade_date=date(2027, 3, 18),
        is_tradable=False,
        metadata_source="FINAM_GET_ASSET+FINAM_GET_ASSET_PARAMS",
        metadata_conflicts=("TICK_VALUE_SOURCE_CONFLICT",),
    )
    registry = FuturesContractRegistry()
    registry.replace([spec])
    readiness = registry.readiness(spec.symbol)
    assert not readiness.ready
    assert "TICK_VALUE_SOURCE_CONFLICT" in readiness.reasons



def test_futures_discovery_diagnostics_report_partial_enrichment_without_external_metadata(monkeypatch):
    import asyncio
    from finam_client import FinamBrokerClient

    client = FinamBrokerClient(token="test-token")
    client.jwt_token = "test-jwt"
    client.metadata_account_id = "READONLY-ACCOUNT"

    async def get_assets():
        return [
            {"type": "FUTURE", "ticker": "TEST", "mic": "RTSX", "symbol": "TEST@RTSX"},
            {"type": "FUTURE", "ticker": "FAIL", "mic": "RTSX", "symbol": "FAIL@RTSX"},
        ]

    async def get_asset(symbol, account_id=None):
        if symbol == "FAIL@RTSX":
            raise RuntimeError("provider unavailable")
        return valid_asset(ticker="TEST", symbol="TEST@RTSX")

    async def get_asset_params(symbol, account_id=None):
        return valid_params()

    client.get_assets = get_assets
    client.get_asset = get_asset
    client.get_asset_params = get_asset_params
    specs = asyncio.run(client.get_futures_contract_specs())
    diagnostics = client._futures_contract_discovery_diagnostics

    assert len(specs) == 1
    assert specs[0].symbol == "TEST@RTSX"
    assert diagnostics["status"] == "PARTIAL_METADATA"
    assert diagnostics["skipped_counts"] == {"ENRICHMENT_EXCEPTION:RuntimeError": 1}
    assert {"symbol": "FAIL@RTSX", "reason": "ENRICHMENT_EXCEPTION:RuntimeError"} in diagnostics["skipped"]
    assert diagnostics["metadata_conflict_counts"] == {}
    assert diagnostics["metadata_conflicted_count"] == 0
    assert diagnostics["metadata_conflicts"] == []
    assert diagnostics["metadata_source_counts"]


def test_futures_finam_client_does_not_inherit_legacy_equity_stream_mixin():
    from exchange.finam_client import FinamBrokerClient
    from exchange.finam_market_stream import FinamMarketStreamMixin

    assert not issubclass(FinamBrokerClient, FinamMarketStreamMixin)
    assert not hasattr(FinamBrokerClient, "start_market_data_stream")
    assert hasattr(FinamBrokerClient, "_extract_order_book_updates")
    assert hasattr(FinamBrokerClient, "_extract_instrument_trades")




def test_futures_discovery_uses_full_active_catalog_when_primary_assets_unavailable():
    import asyncio
    import httpx
    from finam_client import FinamBrokerClient

    client = FinamBrokerClient(token="test-token")
    client.jwt_token = "test-jwt"
    client.metadata_account_id = "READONLY-ACCOUNT"
    primary_requests = []

    async def get_assets():
        # The account-available directory is unavailable; discovery must fall
        # back to Finam's paginated active catalog without using another source.
        primary_requests.append("ASSETS_UNAVAILABLE")
        return []

    async def get_all_assets(*, only_active=True, max_pages=50):
        assert only_active is True
        assert max_pages == 50
        client._finam_all_assets_diagnostics = {
            "pages_scanned": 1,
            "asset_count": 1,
            "page_limit": 50,
            "pagination_truncated": False,
            "complete": True,
            "stop_reason": "END_OF_CATALOG",
        }
        return [{
            "symbol": "Si-3.27@RTSX",
            "ticker": "Si-3.27",
            "mic": "RTSX",
            "type": "FUTURE",
        }]

    async def get_asset(symbol, account_id=None):
        assert symbol == "SI-3.27@RTSX"
        assert account_id == "READONLY-ACCOUNT"
        return valid_asset()

    async def get_asset_params(symbol, account_id=None):
        assert symbol == "SI-3.27@RTSX"
        assert account_id == "READONLY-ACCOUNT"
        return valid_params()

    client.get_assets = get_assets
    client.get_all_assets = get_all_assets
    client.get_asset = get_asset
    client.get_asset_params = get_asset_params

    specs = asyncio.run(client.get_futures_contract_specs())

    assert primary_requests == ["ASSETS_UNAVAILABLE"]
    assert len(specs) == 1
    assert specs[0].symbol == "SI-3.27@RTSX"
    diagnostics = client._futures_contract_discovery_diagnostics
    assert diagnostics["catalog_source"] == "ASSETS_ALL_ACTIVE_FALLBACK"
    assert diagnostics["catalog_complete"] is True
    assert diagnostics["catalog_pagination"]["complete"] is True
    assert diagnostics["status"] == "COMPLETE"


def test_money_value_of_minimum_tick_is_price_cost_times_active_minimum_step():
    spec = parse_finam_futures_contract(
        valid_asset(min_step="25", decimals=2, price_cost="12"),
        valid_params(),
    )
    assert spec is not None
    assert spec.price_tick == Decimal("0.25")
    assert spec.price_cost == Decimal("12")
    assert spec.tick_value_for("92000") == Decimal("3.00")

