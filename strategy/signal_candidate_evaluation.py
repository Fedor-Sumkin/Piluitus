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


def _blocked_runtime(runtime: Mapping[str, Any], reason: str) -> dict[str, Any]:
    """Turn an interrupted refresh/evaluation into an explicit non-entry result."""
    result = dict(runtime)
    raw_blocks = result.get("block_reasons", [])
    blocks = [str(item) for item in raw_blocks] if isinstance(raw_blocks, (list, tuple)) else []
    if reason not in blocks:
        blocks.append(reason)
    evaluation = dict(result.get("evaluation")) if isinstance(result.get("evaluation"), Mapping) else {}
    analysis = dict(result.get("analysis")) if isinstance(result.get("analysis"), Mapping) else {}
    evaluation.update({
        "signal_decision": "HOLD",
        "signal_status": "SHADOW_BLOCKED",
        "signal_block_reasons": blocks,
        "signal_reason_code": reason,
        "strategy_eligible": False,
        "authorization": "SHADOW_ONLY",
        "execution_authorized": False,
    })
    analysis.update({
        "final_decision": "HOLD",
        "signal_decision": "HOLD",
        "signal_status": "SHADOW_BLOCKED",
        "signal_block_reasons": blocks,
        "signal_reason_code": reason,
        "authorization": "SHADOW_ONLY",
        "execution_authorized": False,
    })
    result.update({
        "evaluation": evaluation,
        "decision": "HOLD",
        "reason_code": reason,
        "block_reasons": blocks,
        "analysis": analysis,
    })
    return result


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

    Refresh, classification, or evaluator failures become explicit HOLD results.
    A failure must not discard the candidate's verdict or reuse a stale BUY/SELL.
    Execution/risk controls remain downstream and execution authorization stays disabled.
    """
    side = str(candidate_direction or "").strip().upper()
    current_evidence = dict(evidence) if isinstance(evidence, Mapping) else {}
    current_price = price
    post_signal_refresh: Mapping[str, Any] = {}

    if side in {"BUY", "SELL"}:
        try:
            refreshed_evidence, refresh_result = refresh_evidence(ticker, dict(current_evidence))
            if not isinstance(refreshed_evidence, dict) or not isinstance(refresh_result, Mapping):
                raise ValueError("INVALID_REFRESH_RESULT")
            current_evidence = refreshed_evidence
            post_signal_refresh = dict(refresh_result)
        except Exception:
            post_signal_refresh = {
                "trade_refresh_status": "ERROR",
                "reason_code": "SIGNAL_EVIDENCE_REFRESH_FAILED",
            }
            signal_runtime = _blocked_runtime(signal_runtime, "SIGNAL_EVIDENCE_REFRESH_FAILED")
            signal_reason = "Обновление исполнимых рыночных данных завершилось ошибкой; вход заблокирован."
        else:
            try:
                m1_state = classify_m1(current_evidence, side)
                direction_state = classify_direction(side, current_evidence)
                if not isinstance(m1_state, str) or not m1_state.strip():
                    raise ValueError("INVALID_M1_CLASSIFICATION")
                if not isinstance(direction_state, str) or not direction_state.strip():
                    raise ValueError("INVALID_DIRECTION_CLASSIFICATION")
                current_evidence["m1_evidence_state"] = m1_state
                current_evidence["direction_evidence_state"] = direction_state
            except Exception:
                post_signal_refresh = {
                    **post_signal_refresh,
                    "classification_status": "ERROR",
                    "reason_code": "SIGNAL_EVIDENCE_CLASSIFICATION_FAILED",
                }
                signal_runtime = _blocked_runtime(
                    signal_runtime, "SIGNAL_EVIDENCE_CLASSIFICATION_FAILED"
                )
                signal_reason = "Классификация обновлённых рыночных данных завершилась ошибкой; вход заблокирован."
            else:
                if (
                    post_signal_refresh.get("trade_refresh_status") == "PASS"
                    and post_signal_refresh.get("price_refreshed")
                ):
                    refreshed_price = _positive_finite(current_evidence.get("current_price"))
                    if refreshed_price is not None:
                        current_price = refreshed_price

                try:
                    signal_runtime = build_signal_runtime_result(side, current_evidence)
                    signal_reason = (
                        "Детерминированная стратегия не подтвердила сигнал на обновлённых данных: "
                        + (", ".join(signal_runtime.get("block_reasons", [])) or signal_runtime.get("reason_code", "UNKNOWN"))
                        if signal_runtime.get("decision") == "HOLD" else ""
                    )
                except Exception:
                    signal_runtime = _blocked_runtime(
                        signal_runtime, "SIGNAL_EVALUATION_FAILED"
                    )
                    signal_reason = "Оценка детерминированного сигнала завершилась ошибкой; вход заблокирован."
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
