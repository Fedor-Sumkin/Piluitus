from types import SimpleNamespace

import pytest

from futures.adaptive_exit import (
    FuturesAdaptiveExitError, FuturesAdaptiveExitPolicy, evaluate_adaptive_exit,
)


def policy(**changes):
    raw = {
        "enabled": True, "flow_support_threshold": "0.05",
        "weakening_observations": 3, "scenario_reversal_confirmations": 2,
        "stuck_exit_attempt_threshold": 3, "stuck_exit_age_sec": 10,
        "atr_trailing_multiplier": "1.5", "source": "TEST_VERIFIED", "verified": True,
    }
    raw.update(changes)
    return FuturesAdaptiveExitPolicy.from_mapping(raw)


def observation(queue, trade, *, trend="NEUTRAL", failed=None, direction=None):
    flow = SimpleNamespace(
        valid=True, queue_imbalance=queue, trade_data_available=True,
        trade_data_fresh=True, trade_imbalance=trade,
    )
    context = SimpleNamespace(
        trend_direction=trend, failed_breakout_direction=failed,
        structure_age_sec=1.0,
    )
    structure = SimpleNamespace(context=context)
    scenario = SimpleNamespace(direction=direction)
    return SimpleNamespace(order_flow=flow, structure=structure, scenario=scenario)


def test_adaptive_policy_requires_verified_source_and_bounded_thresholds():
    with pytest.raises(FuturesAdaptiveExitError):
        policy(verified=False)
    with pytest.raises(FuturesAdaptiveExitError):
        policy(flow_support_threshold=2)


def test_flow_weakening_requires_consecutive_fresh_observations():
    selected = policy()
    state = {}
    assert evaluate_adaptive_exit(observation(0.8, 0.7), position_side="BUY", state=state, policy=selected) is None
    assert evaluate_adaptive_exit(observation(-0.2, -0.1), position_side="BUY", state=state, policy=selected) is None
    assert evaluate_adaptive_exit(observation(0.0, 0.0), position_side="BUY", state=state, policy=selected) is None
    result = evaluate_adaptive_exit(observation(-0.1, 0.0), position_side="BUY", state=state, policy=selected)
    assert result["reason"] == "ORDER_FLOW_MOMENTUM_WEAKENED"


def test_scenario_reversal_requires_confirmation():
    selected = policy()
    state = {}
    opposite = observation(0.5, 0.5, trend="SELL", direction="SELL")
    assert evaluate_adaptive_exit(opposite, position_side="BUY", state=state, policy=selected) is None
    result = evaluate_adaptive_exit(opposite, position_side="BUY", state=state, policy=selected)
    assert result["reason"] == "SCENARIO_REVERSAL_CONFIRMED"


def test_missing_or_invalid_flow_never_counts_as_weakening():
    selected = policy()
    state = {}
    missing = SimpleNamespace(order_flow=None, structure=None, scenario=None)
    for _ in range(5):
        assert evaluate_adaptive_exit(missing, position_side="BUY", state=state, policy=selected) is None
    assert state.get("adaptive_flow_history", []) == []


def test_disabled_policy_never_triggers():
    selected = FuturesAdaptiveExitPolicy.from_mapping({"enabled": False})
    state = {}
    assert evaluate_adaptive_exit(observation(-1, -1), position_side="BUY", state=state, policy=selected) is None


def test_missing_flow_does_not_retrigger_from_old_weak_samples():
    selected = policy(weakening_observations=2)
    state = {}
    weak = observation(-0.2, -0.1)
    assert evaluate_adaptive_exit(weak, position_side="BUY", state=state, policy=selected) is None
    missing = SimpleNamespace(order_flow=None, structure=None, scenario=None)
    assert evaluate_adaptive_exit(missing, position_side="BUY", state=state, policy=selected) is None
