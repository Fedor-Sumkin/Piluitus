"""Model-independent context preparation for deterministic stock signals."""
from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from strategy.decision_diagnostics import build_signal_snapshot
from strategy.market_evidence import classify_m1_evidence_state


def build_signal_input_context(
    metrics: object,
    candidate_direction: str,
) -> dict[str, Any]:
    """Build an isolated, JSON-safe signal context without mutating caller data.

    The M1 evidence label is calculated from the same point-in-time metrics
    passed to the signal engine. The feature snapshot is diagnostic only and
    never authorizes execution.
    """
    context = dict(metrics) if isinstance(metrics, Mapping) else {}
    context["m1_evidence_state"] = classify_m1_evidence_state(
        context, candidate_direction
    )
    return {
        "metrics": context,
        "features": build_signal_snapshot(context),
    }
