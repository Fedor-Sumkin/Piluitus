from __future__ import annotations

import asyncio
from datetime import date, timedelta
from decimal import Decimal

from app.runtime import FuturesRuntime
from futures.contracts import FuturesContractSpec


def _spec(symbol: str, expiry_days: int, *, tradable: bool = True, conflicts=()):
    expiry = date.today() + timedelta(days=expiry_days)
    return FuturesContractSpec(
        symbol=symbol, exchange="RTSX", currency="RUB",
        price_tick=Decimal("1"), tick_value=None,
        expiration_date=expiry, last_trade_date=expiry,
        is_tradable=tradable, metadata_source="TEST_FINAM",
        metadata_conflicts=tuple(conflicts),
    )


def test_diagnostic_universe_is_automatic_bounded_and_one_contract_per_root():
    runtime = FuturesRuntime(market_data_config={
        "auto_subscribe": True, "auto_subscribe_max_symbols": 2,
    })
    runtime.registry.replace([
        _spec("RIH7@RTSX", 90), _spec("RIM7@RTSX", 30),
        _spec("SIH7@RTSX", 60), _spec("BRH7@RTSX", 10, tradable=False),
        _spec("NGH7@RTSX", 5, conflicts=("CONTRACT_METADATA_CONFLICT",)),
    ])
    assert runtime.diagnostic_subscription_symbols() == ("RIM7@RTSX", "SIH7@RTSX")
    asyncio.run(runtime.close())


def test_explicit_diagnostic_symbols_override_automatic_universe():
    runtime = FuturesRuntime(market_data_config={
        "auto_subscribe": True, "diagnostic_symbols": ["RIH7@RTSX"],
    })
    runtime.registry.replace([_spec("RIH7@RTSX", 90), _spec("SIH7@RTSX", 60)])
    assert runtime.diagnostic_subscription_symbols() == ("RIH7@RTSX",)
    asyncio.run(runtime.close())


def test_startup_schedules_automatic_loop_but_never_starts_paper():
    runtime = FuturesRuntime(finam_token="", market_data_config={"automatic_start": True})

    async def scenario():
        started = await runtime.startup()
        task = runtime._automatic_data_task
        assert task is not None and not task.done()
        assert started["automation"]["enabled"] is True
        assert started["paper"]["worker_started"] is False
        assert started["paper"]["execution_routed"] is False
        await runtime.close()
        assert task.done()
        assert runtime._automatic_data_task is None

    asyncio.run(scenario())


def test_automatic_start_can_be_disabled_without_creating_background_task():
    runtime = FuturesRuntime(market_data_config={"automatic_start": False})

    async def scenario():
        status = await runtime.startup()
        assert status["automation"]["status"] == "DISABLED"
        assert runtime._automatic_data_task is None
        await runtime.close()

    asyncio.run(scenario())


def test_runtime_refreshes_exact_finam_futures_session_profiles():
    runtime = FuturesRuntime()
    payload = {
        "symbol": "RIH7@RTSX",
        "sessions": [{
            "type": "TRADE",
            "interval": {
                "start_time": "2026-12-15T10:00:00+03:00",
                "end_time": "2026-12-15T18:50:00+03:00",
            },
        }],
    }

    class FakeBroker:
        async def get_asset_schedule(self, symbol):
            assert symbol == "RIH7@RTSX"
            return payload

    async def scenario():
        runtime.broker = FakeBroker()
        runtime._connected = True
        result = await runtime._refresh_finam_session_calendars(("RIH7@RTSX",))
        assert result["loaded"] == 1
        status = runtime._session_calendar.profile_status("RIH7@RTSX")
        assert status["ready"] is True
        assert status["source"] == "FINAM_ASSET_SCHEDULE"
        await runtime.close()

    asyncio.run(scenario())



def test_runtime_blocks_a_finam_schedule_for_a_different_symbol():
    runtime = FuturesRuntime()

    class FakeBroker:
        async def get_asset_schedule(self, symbol):
            return {
                "symbol": "SIH7@RTSX",
                "sessions": [{
                    "type": "TRADE",
                    "interval": {
                        "start_time": "2026-12-15T10:00:00+03:00",
                        "end_time": "2026-12-15T18:50:00+03:00",
                    },
                }],
            }

    async def scenario():
        runtime.broker = FakeBroker()
        runtime._connected = True
        result = await runtime._refresh_finam_session_calendars(("RIH7@RTSX",))
        assert result["loaded"] == 0
        assert result["blocked"] == 1
        assert result["blocked_symbols"][0]["reason"] == "FINAM_SCHEDULE_SYMBOL_MISMATCH"
        assert runtime._session_calendar.profile_status("RIH7@RTSX")["ready"] is False
        await runtime.close()

    asyncio.run(scenario())
