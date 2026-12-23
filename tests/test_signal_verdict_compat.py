from strategy.signal_verdict_compat import build_legacy_signal_verdict_aliases


def test_legacy_aliases_preserve_existing_payload_names_and_values():
    aliases = build_legacy_signal_verdict_aliases(
        verdict_id="v-1",
        model_decision="BUY",
        final_decision="HOLD",
        model_confidence_pct=None,
        final_confidence_pct=None,
        signal_status="SHADOW_BLOCKED",
        reason_code="INSUFFICIENT_SUPPORT",
        local_guard="SIGNAL_BLOCKED:INSUFFICIENT_SUPPORT",
        shadow_linked=False,
    )

    assert aliases == {
        "llm_verdict_id": "v-1",
        "llm_model_decision": "BUY",
        "llm_final_decision": "HOLD",
        "llm_confidence_pct": None,
        "llm_final_confidence_pct": None,
        "llm_signal_status": "SHADOW_BLOCKED",
        "llm_reason_code": "INSUFFICIENT_SUPPORT",
        "llm_local_guard": "SIGNAL_BLOCKED:INSUFFICIENT_SUPPORT",
        "llm_shadow_linked": False,
    }


def test_shadow_link_alias_is_normalized_to_boolean():
    aliases = build_legacy_signal_verdict_aliases(
        verdict_id="v-2",
        model_decision="SELL",
        final_decision="SELL",
        model_confidence_pct=0.0,
        final_confidence_pct=None,
        signal_status="SHADOW_PASS",
        reason_code="SIGNAL_ELIGIBLE",
        local_guard="DETERMINISTIC_SIGNAL_VALIDATED",
        shadow_linked=1,
    )
    assert aliases["llm_shadow_linked"] is True
