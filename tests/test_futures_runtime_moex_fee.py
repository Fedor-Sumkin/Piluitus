from datetime import datetime, timezone, timedelta
from decimal import Decimal
from types import SimpleNamespace
import asyncio

from futures.paper_policy import FuturesPaperPolicyError, FuturesPaperRiskConfig
from app.runtime import FuturesRuntime


SYMBOL = "SIH7@RTSX"


def _valid_policy():
    return {
        "enabled": True,
        "starting_equity": "150000",
        "risk_per_trade_pct": "0.0025",
        "max_daily_loss_pct": "0.01",
        "max_margin_utilization_pct": "0.2",
        "max_consecutive_losses": 3,
        "max_open_positions": 1,
        "broker_commission": {
            "mode": "TURNOVER_RATE",
            "rate": "0.0001",
            "currency": "RUB",
            "source": "FINAM_TARIFF_STRATEG_USER_PROVIDED",
            "verified": True,
        },
        "fees": {},
        "execution_profiles": {SYMBOL: {"stop_distance_ticks": 12}},
        "exchange_fee_source": {
            "enabled": True,
            "security_id_aliases": {"SIH7": "SiH7"},
        },
    }


def _moex_fee_mapping(as_of):
    return {
        "currency": "RUB",
        "round_trip_per_contract": "7.86",
        "execution_per_contract": "3.93",
        "exit_per_contract": "3.93",
        "source": "MOEX_ISS_FORTS_SECURITIES",
        "source_url": "https://iss.moex.com/iss/engines/futures/markets/forts/securities.json",
        "fee_scope": "MOEX_EXCHANGE_PASSTHROUGH",
        "effective_from": as_of.date().isoformat(),
        "effective_until": as_of.date().isoformat(),
        "verified": True,
        "moex_security_id": "SiH7",
        "moex_scalper_fee": "1.96",
        "moex_negotiated_fee": "1.31",
        "moex_exercise_fee": "1.31",
        "moex_trade_session_date": as_of.date().isoformat(),
        "moex_im_time": as_of.isoformat(),
        "moex_dataversion_seqnum": 20261222173000,
        "moex_fetched_at": as_of.isoformat(),
        "fee_model": "BUYSELLFEE_STANDARD_TAKER; SCALPER_DISCOUNT_NOT_APPLIED",
    }


class _FakeFeeProvider:
    def __init__(self, *, available=True):
        self.available = available
        self.calls = []

    def refresh(self, symbols, *, now, max_age_sec, security_id_aliases):
        self.calls.append({
            "symbols": tuple(symbols),
            "security_id_aliases": dict(security_id_aliases),
            "max_age_sec": max_age_sec,
        })
        if not self.available:
            return {
                "status": "UNAVAILABLE",
                "source": "MOEX_ISS_FORTS_SECURITIES",
                "schedules": {},
                "missing_symbols": list(symbols),
                "errors": {symbol: "MOEX_ISS_HTTP_ERROR" for symbol in symbols},
                "fetched_at": now.isoformat(),
            }
        return {
            "status": "AVAILABLE",
            "source": "MOEX_ISS_FORTS_SECURITIES",
            "source_url": "https://iss.moex.com/iss/engines/futures/markets/forts/securities.json",
            "schedules": {
                SYMBOL: _moex_fee_mapping(now),
            },
            "missing_symbols": [],
            "errors": {},
            "fetched_at": now.isoformat(),
        }


def _runtime(provider):
    runtime = object.__new__(FuturesRuntime)
    runtime._paper_config = _valid_policy()
    runtime._configured_paper_fees = {}
    runtime._moex_fee_source_config = runtime._paper_config["exchange_fee_source"]
    runtime._moex_fee_refresh_interval_sec = 1800.0
    runtime._moex_fee_max_age_sec = 129600.0
    runtime._moex_fee_timeout_sec = 5.0
    runtime._moex_fee_provider = provider
    runtime._moex_fee_last_refresh_monotonic = None
    runtime._moex_dynamic_fee_schedules = {}
    runtime._moex_fee_status = {
        "status": "NOT_REFRESHED",
        "source": "MOEX_ISS_FORTS_SECURITIES",
        "source_url": "https://iss.moex.com/iss/engines/futures/markets/forts/securities.json",
    }
    runtime._allowed_mics = frozenset({"RTSX"})
    runtime.registry = SimpleNamespace(
        all_specs=lambda: [SimpleNamespace(symbol=SYMBOL, exchange="RTSX")]
    )
    runtime._paper_runtime = None
    runtime._paper_exit_manager = None
    return runtime


def test_runtime_refreshes_exact_moex_fee_and_keeps_finam_turnover_rate():
    provider = _FakeFeeProvider()
    runtime = _runtime(provider)

    status = asyncio.run(runtime._refresh_moex_fee_schedules(force=True))

    assert provider.calls
    assert provider.calls[0]["symbols"] == (SYMBOL,)
    assert provider.calls[0]["security_id_aliases"] == {"SIH7": "SiH7"}
    assert status["status"] == "AVAILABLE"
    assert status["fresh_symbols"] == [SYMBOL]
    policy = FuturesPaperRiskConfig.from_mapping(runtime._paper_config)
    active = policy.fee_for(SYMBOL, as_of_date=datetime.now(timezone.utc).date())
    assert active.fee_scope == "MOEX_EXCHANGE_PASSTHROUGH"
    assert active.execution_per_contract == Decimal("3.93")
    assert policy.broker_commission_rate == Decimal("0.0001")
    assert policy.broker_commission_verified is True


def test_runtime_does_not_invent_fee_when_moex_source_is_unavailable():
    runtime = _runtime(_FakeFeeProvider(available=False))

    status = asyncio.run(runtime._refresh_moex_fee_schedules(force=True))

    assert status["status"] == "UNAVAILABLE"
    assert runtime._paper_config["fees"] == {}
    policy = FuturesPaperRiskConfig.from_mapping(runtime._paper_config)
    try:
        policy.fee_for(SYMBOL, as_of_date=datetime.now(timezone.utc).date())
    except FuturesPaperPolicyError as exc:
        assert "VERIFIED_FEE_SCHEDULE_MISSING" in str(exc)
    else:
        raise AssertionError("Missing MOEX schedule must remain a PAPER blocker")


def test_runtime_refresh_keeps_a_previous_session_schedule_but_does_not_extend_its_date():
    provider = _FakeFeeProvider()
    runtime = _runtime(provider)
    first = asyncio.run(runtime._refresh_moex_fee_schedules(force=True))
    assert first["status"] == "AVAILABLE"

    provider.available = False
    second = asyncio.run(runtime._refresh_moex_fee_schedules(force=True))

    assert second["status"] == "CACHED"
    policy = FuturesPaperRiskConfig.from_mapping(runtime._paper_config)
    # The cached row remains auditable but only for its published session date.
    assert policy.fee_for(
        SYMBOL, as_of_date=datetime.now(timezone.utc).date()
    ).execution_per_contract == Decimal("3.93")
    try:
        policy.fee_for(
            SYMBOL, as_of_date=datetime.now(timezone.utc).date() + timedelta(days=1)
        )
    except (FuturesPaperPolicyError, ValueError):
        pass
    else:
        raise AssertionError("A cached MOEX fee must not be extended to another day")
