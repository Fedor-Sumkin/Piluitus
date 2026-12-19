from datetime import date
from decimal import Decimal
from types import SimpleNamespace

import pytest

from futures.contracts import FuturesContractSpec
from futures.paper_gate import (
    FuturesPaperGatePolicy,
    FuturesPaperRiskState,
    evaluate_futures_paper_candidate,
)


def make_contract(**overrides):
    values = dict(
        symbol="Si-3.27",
        exchange="RTSX",
        currency="RUB",
        price_tick=Decimal("1"),
        tick_value=Decimal("10"),
        tick_value_source="FINAM_OFFICIAL_SPEC",
        quantity_step=1,
        minimum_quantity=1,
        initial_margin_long=Decimal("12000"),
        initial_margin_short=Decimal("12500"),
        expiration_date=date(2027, 3, 18),
        last_trade_date=date(2027, 3, 18),
        is_tradable=True,
        metadata_source="FINAM_GET_ASSET",
    )
    values.update(overrides)
    return FuturesContractSpec(**values)


def make_scenario(**overrides):
    values = dict(
        symbol="Si-3.27",
        setup="PULLBACK_CONTINUATION",
        direction="BUY",
        status="SHADOW_READY",
        reason="FLOW_AND_STRUCTURE_ALIGNED",
        evidence=("SPREAD_ACCEPTABLE", "QUEUE_IMBALANCE_SUPPORTS_DIRECTION"),
        blockers=(),
        order_flow_source="FINAM",
        structure_source="CLOSED_BARS",
    )
    values.update(overrides)
    return SimpleNamespace(**values)


def make_risk(**overrides):
    values = dict(
        equity=Decimal("1000000"),
        available_margin=Decimal("500000"),
        daily_realized_pnl=Decimal("0"),
        daily_loss_limit_pct=Decimal("0.03"),
        consecutive_losses=0,
        max_consecutive_losses=5,
        session_open=True,
        market_data_fresh=True,
    )
    values.update(overrides)
    return FuturesPaperRiskState(**values)


def evaluate(**overrides):
    values = dict(
        contract=make_contract(),
        scenario=make_scenario(),
        quantity=1,
        entry_price="92000",
        stop_distance_ticks=10,
        fee_round_trip_per_contract="5",
        slippage_ticks_per_side="0.5",
        risk=make_risk(),
        today=date(2026, 12, 8),
    )
    values.update(overrides)
    return evaluate_futures_paper_candidate(**values)


def test_candidate_is_eligible_only_after_all_explicit_gates_pass():
    result = evaluate()
    assert result.eligible is True
    assert result.status == "PAPER_ELIGIBLE"
    assert result.reasons == ()
    assert result.required_margin == Decimal("12000")
    # 10 stop ticks + 2 executable slippage ticks + 5 RUB round-trip fee.
    assert result.estimated_stop_risk == Decimal("125")


@pytest.mark.parametrize(
    ("scenario", "reason"),
    [
        (make_scenario(status="OBSERVE"), "SCENARIO_NOT_SHADOW_READY"),
        (make_scenario(status="BLOCKED"), "SCENARIO_NOT_SHADOW_READY"),
        (make_scenario(direction=None), "SCENARIO_NOT_SHADOW_READY"),
    ],
)
def test_non_ready_scenarios_are_blocked(scenario, reason):
    result = evaluate(scenario=scenario)
    assert not result.eligible
    assert reason in result.reasons


def test_stale_data_closed_session_and_loss_streak_block():
    risk = make_risk(session_open=False, market_data_fresh=False, consecutive_losses=5)
    result = evaluate(risk=risk)
    assert not result.eligible
    assert {"TRADING_SESSION_CLOSED", "MARKET_DATA_NOT_FRESH", "LOSS_STREAK_LIMIT_REACHED"} <= set(result.reasons)


def test_operational_gate_flags_require_real_booleans():
    with pytest.raises(ValueError, match="session_open must be boolean"):
        evaluate(risk=make_risk(session_open="false"))
    with pytest.raises(ValueError, match="market_data_fresh must be boolean"):
        evaluate(risk=make_risk(market_data_fresh="false"))


@pytest.mark.parametrize("days", [True, -1, 1.5, "5"])
def test_expiry_buffer_requires_non_negative_integer(days):
    with pytest.raises(ValueError, match="no_new_entries_before_expiry_days"):
        evaluate(policy=FuturesPaperGatePolicy(no_new_entries_before_expiry_days=days))


def test_daily_loss_and_per_trade_stop_risk_are_enforced():
    risk = make_risk(daily_realized_pnl=Decimal("-30000"))
    result = evaluate(risk=risk)
    assert "DAILY_LOSS_LIMIT_REACHED" in result.reasons

    result = evaluate(stop_distance_ticks=10000)
    assert "STOP_RISK_EXCEEDS_TRADE_BUDGET" in result.reasons


def test_daily_loss_gate_uses_fixed_starting_equity_after_equity_growth():
    risk = make_risk(
        equity=Decimal("200000"),
        daily_loss_reference_equity=Decimal("100000"),
        daily_realized_pnl=Decimal("-3100"),
    )
    result = evaluate(risk=risk)
    assert "DAILY_LOSS_LIMIT_REACHED" in result.reasons


def test_margin_budget_is_enforced():
    risk = make_risk(available_margin=Decimal("1000"))
    result = evaluate(risk=risk)
    assert "MARGIN_EXCEEDS_AVAILABLE_BUDGET" in result.reasons


@pytest.mark.parametrize("currency", ["USD", "CNY", "EUR"])
def test_non_rub_contract_currency_is_blocked_without_fx_conversion(currency):
    result = evaluate(contract=make_contract(currency=currency))
    assert not result.eligible
    assert "CONTRACT_CURRENCY_UNSUPPORTED_FOR_RUB_ACCOUNT" in result.reasons


def test_contract_identity_and_tick_alignment_are_enforced():
    result = evaluate(scenario=make_scenario(symbol="CNY-3.27"))
    assert "CONTRACT_SCENARIO_SYMBOL_MISMATCH" in result.reasons

    result = evaluate(entry_price="92000.5")
    assert "ENTRY_PRICE_NOT_TICK_ALIGNED" in result.reasons


def test_contract_identity_includes_market_identifier():
    contract = make_contract(symbol="Si-3.27@RTSX")
    scenario = make_scenario(symbol="Si-3.27@XNYM")
    result = evaluate(contract=contract, scenario=scenario)
    assert not result.eligible
    assert "CONTRACT_SCENARIO_SYMBOL_MISMATCH" in result.reasons


def test_contract_identity_rejects_missing_market_identifier():
    contract = make_contract(symbol="Si-3.27@RTSX")
    scenario = make_scenario(symbol="Si-3.27")
    result = evaluate(contract=contract, scenario=scenario)
    assert not result.eligible
    assert "CONTRACT_SCENARIO_SYMBOL_MISMATCH" in result.reasons


def test_variable_tick_band_uses_price_cost_for_stop_risk_and_alignment():
    from futures.contracts import PriceTickBand
    contract = make_contract(price_tick=Decimal("0.05"), tick_value=Decimal("0.5"), price_cost=Decimal("10"), price_cost_source="OFFICIAL_TEST", price_tick_bands=(PriceTickBand(None, Decimal("100"), Decimal("0.05")), PriceTickBand(Decimal("100"), None, Decimal("0.1"))))
    result = evaluate(contract=contract, entry_price="100.2", stop_distance_ticks=10)
    assert result.eligible
    assert result.estimated_stop_risk == Decimal("17")


def test_variable_tick_stop_risk_uses_worst_band_even_when_entry_is_in_cheaper_band():
    from futures.contracts import PriceTickBand

    contract = make_contract(
        symbol="Si-3.27@RTSX",
        price_tick=Decimal("0.05"),
        tick_value=Decimal("0.5"),
        price_cost=Decimal("10"),
        price_cost_source="OFFICIAL_TEST",
        price_tick_bands=(
            PriceTickBand(None, Decimal("100"), Decimal("0.05")),
            PriceTickBand(Decimal("100"), None, Decimal("0.1")),
        ),
    )
    scenario = make_scenario(symbol=contract.symbol)
    result = evaluate(
        contract=contract, scenario=scenario, entry_price="99.5",
        stop_distance_ticks=10,
    )
    assert result.eligible
    assert result.estimated_stop_risk == Decimal("17")


def test_variable_tick_band_rejects_unaligned_entry_price():
    from futures.contracts import PriceTickBand
    contract = make_contract(price_tick=Decimal("0.05"), tick_value=Decimal("0.5"), price_cost=Decimal("10"), price_cost_source="OFFICIAL_TEST", price_tick_bands=(PriceTickBand(Decimal("100"), None, Decimal("0.1")),))
    result = evaluate(contract=contract, entry_price="100.05")
    assert "ENTRY_PRICE_NOT_TICK_ALIGNED" in result.reasons


def test_unknown_tick_value_blocks_without_inventing_stop_risk():
    result = evaluate(contract=make_contract(tick_value=None, tick_value_source="unknown"))
    assert not result.eligible
    assert result.estimated_stop_risk is None
    assert "CONTRACT_TICK_VALUE_UNCONFIRMED" in result.reasons


def test_missing_side_specific_margin_blocks():
    result = evaluate(contract=make_contract(initial_margin_long=None))
    assert not result.eligible
    assert "CONTRACT_MARGIN_UNCONFIRMED_OR_QUANTITY_INVALID" in result.reasons


def test_shadow_ready_requires_unblocked_sourced_evidence():
    result = evaluate(scenario=make_scenario(blockers=("STALE_BOOK",)))
    assert not result.eligible
    assert "SCENARIO_HAS_BLOCKERS" in result.reasons

    result = evaluate(scenario=make_scenario(evidence=()))
    assert not result.eligible
    assert "SCENARIO_EVIDENCE_MISSING" in result.reasons
