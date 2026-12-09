from __future__ import annotations

import asyncio
from decimal import Decimal

from app.factory import create_app
from app.market_data import validate_finam_symbols
from app.runtime import FuturesRuntime, load_order_flow_units
from futures.contracts import FuturesContractSpec


class FakeBroker:
    def __init__(self, *, token: str, is_demo: bool) -> None:
        self.token = token
        self.is_demo = is_demo
        self.jwt_token = ""

    async def connect(self) -> None:
        self.jwt_token = "fake-jwt"

    async def get_futures_contract_specs(self):
        return [
            FuturesContractSpec(symbol="RIH7@RTSX", exchange="RTSX", currency="RUB",
                                price_tick=Decimal("10"), tick_value=None),
            FuturesContractSpec(symbol="SBER@MISX", exchange="MISX", currency="RUB",
                                price_tick=Decimal("0.01"), tick_value=None),
        ]


def test_units_require_explicit_mapping() -> None:
    assert load_order_flow_units("") == {}
    assert load_order_flow_units("not-json") == {}
    assert load_order_flow_units('{"SI-3.27":{"quantity_unit":"CONTRACTS","book_lot_size":1}}') == {
        "SI-3.27": {"quantity_unit": "CONTRACTS", "book_lot_size": 1}
    }


def test_symbols_require_exact_mic_and_are_deduplicated() -> None:
    assert validate_finam_symbols(["RIH7@RTSX", "RIH7@RTSX"]) == ("RIH7@RTSX",)
    for invalid in (["RIH7"], ["@RTSX"], ["RIH7@"]):
        try:
            validate_finam_symbols(invalid)
        except ValueError:
            pass
        else:
            raise AssertionError(f"Expected invalid symbol rejection: {invalid}")


def test_runtime_starts_disarmed_without_network_or_worker() -> None:
    runtime = FuturesRuntime(finam_token="", order_flow_units="")
    status = runtime.status()
    assert status["application"] == "FUTURES_ONLY"
    assert status["finam"]["status"] == "NOT_CONNECTED"
    assert status["research"]["enabled"] is False
    assert status["paper"]["status"] == "DISARMED"
    assert status["paper"]["order_submission_enabled"] is False
    assert status["market_data"]["status"] == "NOT_STARTED"
    assert asyncio.run(runtime.connect_finam())["finam"]["status"] == "NOT_CONFIGURED"


def test_finam_auth_is_explicit_and_does_not_enable_paper() -> None:
    runtime = FuturesRuntime(finam_token="test-token", broker_factory=FakeBroker)
    status = asyncio.run(runtime.connect_finam())
    assert status["finam"]["status"] == "CONNECTED"
    assert status["finam"]["jwt_available"] is True
    assert status["paper"]["status"] == "DISARMED"


def test_contract_refresh_filters_mic_and_requires_exact_unit_binding() -> None:
    units = {
        "RIH7": {
            "finam_symbol": "RIH7@RTSX", "quantity_unit": "CONTRACTS",
            "book_lot_size": 1, "trade_size_multiplier": 1, "price_tick": "10",
        }
    }
    broker = FakeBroker(token="test-token", is_demo=True)
    runtime = FuturesRuntime(
        finam_token="test-token", order_flow_units=units,
        broker_factory=lambda **_: broker,
    )

    async def run():
        await runtime.connect_finam()
        result = await runtime.refresh_contracts()
        assert result["registered"] == 1
        assert runtime.subscription_symbols() == ("RIH7@RTSX",)

    asyncio.run(run())


def test_registry_symbol_without_exact_unit_evidence_is_not_subscribed() -> None:
    runtime = FuturesRuntime(order_flow_units={
        "RIH7": {"quantity_unit": "CONTRACTS", "book_lot_size": 1}
    })
    runtime.registry.replace([
        FuturesContractSpec(symbol="RIH7@RTSX", exchange="RTSX", currency="RUB",
                            price_tick=Decimal("10"), tick_value=None),
    ])
    assert runtime.subscription_symbols() == ()


def test_factory_does_not_construct_runtime_until_lifespan() -> None:
    created = []

    def factory():
        runtime = FuturesRuntime()
        created.append(runtime)
        return runtime

    app = create_app(runtime_factory=factory)
    assert created == []
    assert app.title == "PILUITUS Futures"


def test_paper_readiness_is_exposed_and_fails_closed_without_book_and_verified_profiles() -> None:
    runtime = FuturesRuntime(
        paper_config={
            "enabled": False, "fees": {}, "execution_profiles": {}, "exit_profiles": {},
        },
        session_calendars={},
    )
    runtime.registry.replace([
        FuturesContractSpec(
            symbol="RIH7@RTSX", exchange="RTSX", currency="RUB",
            price_tick=Decimal("10"), tick_value=None,
        ),
    ])
    readiness = runtime.status()["paper"]["readiness"]
    assert readiness["status"] == "DISABLED"
    assert readiness["ready_contract_count"] == 0
    assert readiness["execution_started"] is False
    assert readiness["execution_routed"] is False
    reasons = readiness["contracts"][0]["reasons"]
    assert "FRESH_BOOK_NOT_AVAILABLE" in reasons
    assert "PAPER_POLICY_DISABLED" in reasons
    assert runtime.status()["paper"]["status"] == "DISARMED"


def test_paper_readiness_reports_missing_contract_metadata_before_start() -> None:
    runtime = FuturesRuntime(paper_config={"enabled": False})
    readiness = runtime.status()["paper"]["readiness"]
    assert readiness["status"] == "DISABLED"
    assert "CONTRACT_METADATA_NOT_REFRESHED" in readiness["reasons"]
