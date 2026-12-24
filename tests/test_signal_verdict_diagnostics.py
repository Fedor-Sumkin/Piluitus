from strategy.signal_verdict_diagnostics import build_signal_verdict_diagnostics


def test_diagnostics_keep_canonical_fields_and_legacy_aliases_in_sync():
    features = {"trend": "up"}
    post = {"spread": 0.02}
    diagnostics = build_signal_verdict_diagnostics(
        signal_input_features=features,
        pre_signal_features=features,
        post_signal_features=post,
        post_signal_evidence_validation=True,
        post_signal_evidence_reason="FRESH",
        post_signal_refresh={"updated": True},
        candidate_direction="BUY",
        signal_decision="BUY",
        signal_reason_code="SIGNAL_ELIGIBLE",
        reason_code_raw="SIGNAL_ELIGIBLE",
        reason_validation="VALID",
        m1_evidence_state="CONFIRMED",
        legacy_prompt_chars=None,
        legacy_prompt_fingerprint=None,
    )

    assert diagnostics["signal_input_features"] is features
    assert diagnostics["llm_input_features"] is features
    assert diagnostics["llm_candidate_direction"] == "BUY"
    assert diagnostics["llm_model_decision"] == "BUY"
    assert diagnostics["llm_reason_code"] == "SIGNAL_ELIGIBLE"
    assert diagnostics["pre_signal_features"] is features
    assert diagnostics["post_signal_features"] is post
    assert diagnostics["llm_prompt_chars"] is None
    assert diagnostics["llm_prompt_fingerprint"] is None


def test_diagnostic_builder_preserves_unknown_metadata_without_inference():
    diagnostics = build_signal_verdict_diagnostics(
        signal_input_features={},
        pre_signal_features={},
        post_signal_features={},
        post_signal_evidence_validation="UNKNOWN",
        post_signal_evidence_reason="",
        post_signal_refresh={},
        candidate_direction="NONE",
        signal_decision="HOLD",
        signal_reason_code="NO_DIRECTIONAL_CANDIDATE",
        reason_code_raw="NOT_PROVIDED",
        reason_validation="UNKNOWN",
        m1_evidence_state="UNAVAILABLE",
        legacy_prompt_chars=None,
        legacy_prompt_fingerprint=None,
    )
    assert diagnostics["llm_m1_evidence_state"] == "UNAVAILABLE"
    assert diagnostics["llm_reason_validation"] == "UNKNOWN"
