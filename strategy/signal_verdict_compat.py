"""Compatibility fields for legacy signal-verdict consumers.

Canonical signal fields remain authoritative. These aliases preserve the
existing dashboard/log payload contract while downstream consumers migrate.
"""
from __future__ import annotations

from typing import Any


def build_legacy_signal_verdict_aliases(
    *,
    verdict_id: str,
    model_decision: str,
    final_decision: str,
    model_confidence_pct: float | None,
    final_confidence_pct: float | None,
    signal_status: str,
    reason_code: str,
    local_guard: str,
    shadow_linked: bool,
) -> dict[str, Any]:
    """Return legacy llm_* keys without invoking or implying an LLM runtime."""
    return {
        "llm_verdict_id": verdict_id,
        "llm_model_decision": model_decision,
        "llm_final_decision": final_decision,
        "llm_confidence_pct": model_confidence_pct,
        "llm_final_confidence_pct": final_confidence_pct,
        "llm_signal_status": signal_status,
        "llm_reason_code": reason_code,
        "llm_local_guard": local_guard,
        "llm_shadow_linked": bool(shadow_linked),
    }
