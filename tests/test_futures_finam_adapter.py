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
    assert spec.initial_margin_long == Decimal("12000")
    assert spec.initial_margin_short == Decimal("12500")
    assert spec.expiration_date == date(2027, 3, 18)
    assert spec.last_trade_date is None
    assert spec.tick_value is None
    assert not spec.has_complete_pnl_spec


def test_parse_non_future_returns_none():
    assert parse_finam_futures_contract(
        valid_asset(type="STOCK"), valid_params()
    ) is None


def test_parser_rejects_contract_without_fixed_price_tick():
    assert parse_finam_futures_contract(
        valid_asset(min_step="0"), valid_params()
    ) is None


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
            {
                "type": "FUTURE",
                "ticker": "Si-3.27",
                "mic": "RTSX",
                "symbol": "Si-3.27@RTSX",
            },
            {
                "type": "STOCK",
                "ticker": "SBER",
                "mic": "MISX",
                "symbol": "SBER@MISX",
            },
        ]

    async def get_asset(symbol, account_id=None):
        assert symbol == "SI-3.27@RTSX"
        assert account_id == "READONLY-ACCOUNT"
        return valid_asset()

    async def get_asset_params(symbol, account_id=None):
        assert symbol == "SI-3.27@RTSX"
        assert account_id == "READONLY-ACCOUNT"
        return valid_params()

    client.get_assets = get_assets
    client.get_asset = get_asset
    client.get_asset_params = get_asset_params

    specs = asyncio.run(client.get_futures_contract_specs())
    assert len(specs) == 1
    assert specs[0].symbol == "SI-3.27@RTSX"
