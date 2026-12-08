from __future__ import annotations

import asyncio

from app.factory import create_app
from app.runtime import FuturesRuntime, load_order_flow_units


class FakeBroker:
    def __init__(self, *, token: str, is_demo: bool) -> None:
        self.token = token
        self.is_demo = is_demo
        self.jwt_token = ""

    async def connect(self) -> None:
        self.jwt_token = "fake-jwt"



def test_units_require_explicit_mapping() -> None:
    assert load_order_flow_units("") == {}
    assert load_order_flow_units("not-json") == {}
    assert load_order_flow_units('{"SI-3.27":{"trade_size_unit":"lots"}}') == {
        "SI-3.27": {"trade_size_unit": "lots"}
    }


def test_runtime_starts_disarmed_without_network_or_worker() -> None:
    runtime = FuturesRuntime(finam_token="", order_flow_units="")
    status = runtime.status()
    assert status["application"] == "FUTURES_ONLY"
    assert status["finam"]["status"] == "NOT_CONNECTED"
    assert status["research"]["enabled"] is False
    assert status["paper"] == {
        "status": "DISARMED",
        "worker_started": False,
        "order_submission_enabled": False,
    }
    assert status["market_data"]["status"] == "NOT_STARTED"
    assert asyncio.run(runtime.connect_finam())["finam"]["status"] == "NOT_CONFIGURED"


def test_finam_auth_is_explicit_and_does_not_enable_paper() -> None:
    runtime = FuturesRuntime(
        finam_token="test-token", broker_factory=FakeBroker, order_flow_units=""
    )
    status = asyncio.run(runtime.connect_finam())
    assert status["finam"]["status"] == "CONNECTED"
    assert status["finam"]["jwt_available"] is True
    assert status["paper"]["status"] == "DISARMED"
    assert status["paper"]["order_submission_enabled"] is False


def test_factory_does_not_construct_runtime_until_lifespan() -> None:
    created = []

    def factory():
        runtime = FuturesRuntime()
        created.append(runtime)
        return runtime

    app = create_app(runtime_factory=factory)
    assert created == []
    assert app.title == "PILUITUS Futures"
