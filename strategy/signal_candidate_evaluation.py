"""Integrate refreshed market evidence with deterministic signal and entry guards."""
from __future__ import annotations

import math
from collections.abc import Callable, Mapping
from typing import Any

from strategy.signal_entry_pipeline import evaluate_signal_entry_pipeline
from strategy.signal_runtime import build_signal_runtime_result


def _positive_finite(value: Any) -> float | None:
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return parsed if math.isfinite(parsed) and parsed > 0.0 else None


def refresh_and_validate_signal_candidate(
    *,
    ticker: str,
    candidate_direction: str,
    evidence: Mapping[str, Any] | None,
    price: Any,
    signal_runtime: Mapping[str, Any],
    paper_mode: bool,
    require_strategy_quality: bool,
    queue_flow_conflict_reason: Callable[[str, Mapping[str, Any] | None], str] | None,
    refresh_evidence: Callable[[str, dict[str, Any]], tuple[dict[str, Any], Mapping[str, Any]]],
    classify_m1: Callable[[Mapping[str, Any], str], str],
    classify_direction: Callable[[str, Mapping[str, Any]], str],
) -> dict[str, Any]:
    """Refresh executable evidence, re-evaluate the signal, and apply entry guards.

    The first signal evaluation remains outside this function so the caller can
    retain its pre-refresh diagnostics. Directional candidates are re-evaluated
    only after refreshed evidence is classified. All execution/risk controls
    remain downstream and execution authorization stays disabled.
    """
    side = str(candidate_direction or "").strip().upper()
    current_evidence = dict(evidence) if isinstance(evidence, Mapping) else {}
    current_price = price
    post_signal_refresh: Mapping[str, Any] = {}

    if side in {"BUY", "SELL"}:
        refreshed_evidence, refresh_result = refresh_evidence(ticker, current_evidence)
        if not isinstance(refreshed_evidence, dict):
            refreshed_evidence = {}
        if not isinstance(refresh_result, Mapping):
            refresh_result = {}
        current_evidence = refreshed_evidence
        post_signal_refresh = dict(refresh_result)
        current_evidence["m1_evidence_state"] = classify_m1(current_evidence, side)
        current_evidence["direction_evidence_state"] = classify_direction(side, current_evidence)

        if (
            post_signal_refresh.get("trade_refresh_status") == "PASS"
            and post_signal_refresh.get("price_refreshed")
        ):
            refreshed_price = _positive_finite(current_evidence.get("current_price"))
            if refreshed_price is not None:
                current_price = refreshed_price

        signal_runtime = build_signal_runtime_result(side, current_evidence)
        signal_reason = (
            "Детерминированная стратегия не подтвердила сигнал на обновлённых данных: "
            + (", ".join(signal_runtime.get("block_reasons", [])) or signal_runtime.get("reason_code", "UNKNOWN"))
            if signal_runtime.get("decision") == "HOLD" else ""
        )
    else:
        signal_runtime = dict(signal_runtime)
        signal_reason = ""

    entry_pipeline = evaluate_signal_entry_pipeline(
        side,
        current_evidence,
        paper_mode=paper_mode,
        require_strategy_quality=require_strategy_quality,
        queue_flow_conflict_reason=queue_flow_conflict_reason,
        signal_runtime_result=signal_runtime,
    )
    final_runtime = entry_pipeline["signal_runtime"]
    if isinstance(evidence, dict):
        evidence.update(current_evidence)

    return {
        "evidence": current_evidence,
        "price": current_price,
        "post_signal_refresh": dict(post_signal_refresh),
        "signal_runtime": final_runtime,
        "entry_validation": entry_pipeline["entry_validation"],
        "entry_eligible": bool(entry_pipeline.get("entry_eligible", False)),
        "execution_authorized": False,
        "signal_reason": signal_reason,
    }
