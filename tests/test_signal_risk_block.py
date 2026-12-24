from strategy.signal_risk_block import build_risk_block_signal_verdict


def _build(candidate):
    return build_risk_block_signal_verdict(
        verdict_id="v-1",
        timestamp="10:11:12",
        timestamp_iso="2026-12-23T10:11:12.000+03:00",
        ticker="sber",
        price=123.45,
        candidate_direction=candidate,
        reason="RiskManager blocked the trading session.",
        tactic_opinion="No tactic.",
        critic_opinion="Risk gate active.",
    )


def test_directional_candidate_is_recorded_as_blocked_without_execution():
    verdict = _build("BUY")

    assert verdict["ticker"] == "SBER"
    assert verdict["decision"] == "HOLD"
    assert verdict["candidate_decision"] == "BUY"
    assert verdict["signal_status"] == "BLOCKED"
    assert verdict["decision_source"] == "RISK_MANAGER"
    assert verdict["execution_status"] == "NOT_REQUESTED"
    assert verdict["confidence"] is None


def test_non_directional_candidate_is_recorded_as_no_entry():
    verdict = _build("hold")

    assert verdict["candidate_decision"] == "HOLD"
    assert verdict["signal_status"] == "NO_ENTRY"
    assert verdict["decision"] == "HOLD"
    assert verdict["execution_status"] == "NOT_REQUESTED"
