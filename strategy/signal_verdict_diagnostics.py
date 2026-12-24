"""Diagnostic metadata contract for persisted deterministic signal verdicts."""
from __future__ import annotations

from typing import Any


def build_signal_verdict_diagnostics(
    *,
    signal_input_features: Any,
    pre_signal_features: Any,
    post_signal_features: Any,
    post_signal_evidence_validation: Any,
    post_signal_evidence_reason: Any,
    post_signal_refresh: Any,
    candidate_direction: str,
    signal_decision: str,
    signal_reason_code: str,
    reason_code_raw: Any,
    reason_validation: Any,
    m1_evidence_state: Any,
    legacy_prompt_chars: Any,
    legacy_prompt_fingerprint: Any,
) -> dict[str, Any]:
    """Build canonical diagnostics and explicit legacy aliases.

    Prompt metadata is retained only because persisted verdict consumers still
    read the historical llm_* schema; it is not used to invoke a model.
    """
    return {
        "signal_input_features": signal_input_features,
        "pre_signal_features": pre_signal_features,
        "post_signal_features": post_signal_features,
        "post_signal_evidence_validation": post_signal_evidence_validation,
        "post_signal_evidence_reason": post_signal_evidence_reason,
        "post_signal_refresh": post_signal_refresh,
        # Compatibility aliases for clients and stored history using the old schema.
        "llm_input_features": signal_input_features,
        "llm_candidate_direction": candidate_direction,
        "llm_model_decision": signal_decision,
        "llm_reason_code": signal_reason_code,
        "llm_reason_code_raw": reason_code_raw,
        "llm_reason_validation": reason_validation,
        "llm_m1_evidence_state": m1_evidence_state,
        "llm_prompt_chars": legacy_prompt_chars,
        "llm_prompt_fingerprint": legacy_prompt_fingerprint,
    }
