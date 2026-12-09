"""Evidence-based adaptive exit signals for the isolated Futures PAPER manager.

Only fresh Research Shadow observations are considered. Missing or stale inputs
never become a reversal signal. This module has no execution or broker access.
"""
from __future__ import annotations

from dataclasses import dataclass
from math import isfinite
from typing import Any, Mapping


class FuturesAdaptiveExitError(ValueError):
    """Invalid adaptive exit policy."""


@dataclass(frozen=True, slots=True)
class FuturesAdaptiveExitPolicy:
    enabled: bool = False
    flow_support_threshold: float = 0.05
    weakening_observations: int = 3
    scenario_reversal_confirmations: int = 2
    stuck_exit_attempt_threshold: int = 3
    stuck_exit_age_sec: float = 10.0
    atr_trailing_multiplier: float = 1.5
    source: str = "disabled"
    verified: bool = False

    @classmethod
    def from_mapping(cls, raw: Mapping[str, Any] | None) -> "FuturesAdaptiveExitPolicy":
        if raw is None:
            return cls()
        if not isinstance(raw, Mapping):
            raise FuturesAdaptiveExitError("adaptive exit profile must be an object")
        enabled = raw.get("enabled", False)
        if not isinstance(enabled, bool):
            raise FuturesAdaptiveExitError("adaptive.enabled must be boolean")
        if not enabled:
            return cls()
        source = str(raw.get("source") or "").strip()
        if not source or source.lower() in {"unknown", "unconfirmed"} or raw.get("verified") is not True:
            raise FuturesAdaptiveExitError("adaptive exit policy is not verified")
        try:
            threshold = float(raw.get("flow_support_threshold"))
            flow_count = raw.get("weakening_observations")
            scenario_count = raw.get("scenario_reversal_confirmations")
            stuck_attempts = raw.get("stuck_exit_attempt_threshold", 3)
            stuck_age = float(raw.get("stuck_exit_age_sec", 10.0))
            atr_multiplier = float(raw.get("atr_trailing_multiplier"))
        except (TypeError, ValueError, OverflowError):
            raise FuturesAdaptiveExitError("adaptive exit thresholds are invalid") from None
        if not isfinite(threshold) or not -1.0 <= threshold <= 1.0:
            raise FuturesAdaptiveExitError("flow_support_threshold must be between -1 and 1")
        for value, name, minimum, maximum in (
            (flow_count, "weakening_observations", 2, 6),
            (scenario_count, "scenario_reversal_confirmations", 1, 4),
            (stuck_attempts, "stuck_exit_attempt_threshold", 1, 20),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
                raise FuturesAdaptiveExitError(f"{name} is outside allowed range")
        if not isfinite(stuck_age) or stuck_age <= 0:
            raise FuturesAdaptiveExitError("stuck_exit_age_sec must be positive and finite")
        if not isfinite(atr_multiplier) or atr_multiplier <= 0:
            raise FuturesAdaptiveExitError("atr_trailing_multiplier must be positive and finite")
        return cls(True, threshold, flow_count, scenario_count, stuck_attempts, stuck_age, atr_multiplier, source, True)


def evaluate_adaptive_exit(
    observation: Any,
    *,
    position_side: str,
    state: dict[str, Any],
    policy: FuturesAdaptiveExitPolicy,
) -> dict[str, Any] | None:
    """Update compact confirmation state and return a confirmed exit reason, if any."""
    if not policy.enabled or observation is None:
        return None
    side = str(position_side).upper()
    if side not in {"BUY", "SELL"}:
        return None
    sign = 1.0 if side == "BUY" else -1.0
    flow = getattr(observation, "order_flow", None)
    scores = list(state.get("adaptive_flow_history", []))
    score = None
    if flow is not None and getattr(flow, "valid", False):
        components: list[float] = []
        queue = getattr(flow, "queue_imbalance", None)
        if isinstance(queue, (int, float)) and isfinite(float(queue)) and -1 <= float(queue) <= 1:
            components.append(sign * float(queue))
        if (
            getattr(flow, "trade_data_available", False)
            and getattr(flow, "trade_data_fresh", False)
            and getattr(flow, "trade_imbalance", None) is not None
        ):
            trade = float(flow.trade_imbalance)
            if isfinite(trade) and -1 <= trade <= 1:
                components.append(sign * trade)
        if components:
            score = sum(components) / len(components)
            scores.append(score)
            scores = scores[-12:]
            state["adaptive_flow_history"] = scores

    scenario_conflict = False
    structure = getattr(observation, "structure", None)
    context = getattr(structure, "context", None) if structure is not None else None
    if context is not None:
        age = getattr(context, "structure_age_sec", None)
        trend = str(getattr(context, "trend_direction", "NEUTRAL")).upper()
        failed = str(getattr(context, "failed_breakout_direction", "") or "").upper()
        fresh = isinstance(age, (int, float)) and isfinite(float(age)) and float(age) <= 5.0
        scenario_conflict = fresh and (
            trend == ("SELL" if side == "BUY" else "BUY")
            or failed == side
        )
    scenario = getattr(observation, "scenario", None)
    scenario_direction = str(getattr(scenario, "direction", "") or "").upper()
    if scenario_direction == ("SELL" if side == "BUY" else "BUY"):
        scenario_conflict = True
    confirmations = int(state.get("adaptive_scenario_conflicts", 0))
    confirmations = confirmations + 1 if scenario_conflict else 0
    state["adaptive_scenario_conflicts"] = confirmations

    if confirmations >= policy.scenario_reversal_confirmations:
        return {"reason": "SCENARIO_REVERSAL_CONFIRMED", "flow_support": score, "confirmations": confirmations}
    count = policy.weakening_observations
    if score is not None and len(scores) >= count and all(value <= policy.flow_support_threshold for value in scores[-count:]):
        return {
            "reason": "ORDER_FLOW_MOMENTUM_WEAKENED",
            "flow_support": score,
            "confirmations": count,
        }
    return None
