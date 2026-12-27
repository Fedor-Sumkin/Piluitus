"""Forward outcome labelling for research-only PILUITUS strategy candidates.

All observations are hypothetical. Entries and exits use the executable side
of a fresh BBO, with the PAPER commission/slippage settings applied for
sensitivity analysis. Nothing in this module submits, changes or closes orders.
"""
from __future__ import annotations

import logging
import math
import time
from collections import deque
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from statistics import median
from typing import Any

from config import Settings, get_parameter
from strategy.market_context import classify_market_regime, estimate_entry_economics
from strategy.shadow_label_quality import finite_number, positive_integer
from strategy.execution_status import is_execution_status_transition_allowed
from uuid import uuid4

logger = logging.getLogger("Piluitus.StrategyShadow")

# Keep the in-memory replay dedupe window aligned with the durable Redis journal.
SHADOW_COMPLETED_LABEL_JOURNAL_LIMIT = 20_000
_MOSCOW_TZ = timezone(timedelta(hours=3), name="MSK")

_COMPONENT_NAMES = (
    "direction", "m1_pattern", "queue_imbalance",
    "trade_flow_confirmation", "volume", "spread_vs_atr", "freshness",
)


def _monotonic_stamp(value: object | None = None) -> float | None:
    """Return a finite non-negative monotonic timestamp, or reject it safely."""
    if value is None:
        try:
            value = time.monotonic()
        except (TypeError, ValueError, OverflowError, RuntimeError):
            return None
    if isinstance(value, bool):
        return None
    try:
        stamp = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return stamp if math.isfinite(stamp) and stamp >= 0.0 else None


def _component_score_bucket(value: float) -> str:
    """Map a component contribution to a bounded, interpretable score band."""
    if value < 0.0:
        return "negative"
    if value == 0.0:
        return "zero"
    if value <= 5.0:
        return "gt_0_le_5"
    if value <= 10.0:
        return "gt_5_le_10"
    if value <= 20.0:
        return "gt_10_le_20"
    return "gt_20"


def _signal_attribution_state(label: Mapping[str, Any]) -> str:
    """Classify whether a completed Shadow row has trustworthy Signal attribution."""
    if "signal_attribution_state" not in label:
        return "LEGACY"
    state = str(label.get("signal_attribution_state") or "").strip().upper()
    linked = label.get("signal_linked") is True
    verdict_id = label.get("signal_verdict_id")
    has_verdict_id = isinstance(verdict_id, str) and bool(verdict_id.strip())
    if state == "PENDING":
        return "PENDING" if not linked and not has_verdict_id else "INVALID"
    if state == "NOT_EVALUATED":
        return "NOT_EVALUATED" if not linked and not has_verdict_id else "INVALID"
    if state != "LINKED" or not linked or not has_verdict_id:
        return "INVALID"
    decision = str(label.get("signal_decision") or "").strip().upper()
    candidate_decision = str(label.get("signal_candidate_decision") or "").strip().upper()
    status = str(label.get("signal_status") or "").strip().upper()
    if decision not in {"BUY", "SELL", "HOLD"}:
        return "INVALID"
    if candidate_decision and candidate_decision not in {"BUY", "SELL", "HOLD"}:
        return "INVALID"
    if status and status not in {"APPROVED", "BLOCKED", "NO_ENTRY"}:
        return "INVALID"
    if decision in {"BUY", "SELL"} and candidate_decision and candidate_decision != decision:
        return "INVALID"
    return "LINKED"


def _number(metrics: Mapping[str, Any], key: str, default: float = 0.0) -> float:
    value = metrics.get(key, default)
    if isinstance(value, bool):
        return float(value)
    if not isinstance(value, (int, float, str)):
        return default
    try:
        numeric = float(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return numeric if math.isfinite(numeric) else default


def _cost_settings() -> tuple[float, float]:
    """Use the same conservative commission default as PAPER execution.

    Explicit environment values remain authoritative, including zero for
    deliberate sensitivity tests. When a variable is absent or malformed,
    fall back to the canonical Settings value rather than silently labelling
    shadow outcomes with a zero commission.
    """
    default_commission = float(getattr(Settings, "PAPER_COMMISSION_PCT", 0.0354))
    try:
        raw_commission = get_parameter("PAPER_COMMISSION_PCT", default_commission)
        commission_pct = min(
            1.0,
            max(0.0, float(raw_commission)) if raw_commission is not None else default_commission,
        )
    except (TypeError, ValueError, OverflowError):
        commission_pct = default_commission
    try:
        raw_slippage = get_parameter("PAPER_SLIPPAGE_BPS", 0.0)
        slippage_bps = min(
            100.0,
            max(0.0, float(raw_slippage)) if raw_slippage is not None else 0.0,
        )
    except (TypeError, ValueError, OverflowError):
        slippage_bps = 0.0
    if not math.isfinite(commission_pct):
        commission_pct = default_commission
    if not math.isfinite(slippage_bps):
        slippage_bps = 0.0
    return commission_pct, slippage_bps



def _ratio_limit_env(name: str, default: float = 0.50) -> float:
    try:
        value = float(get_parameter(name.removeprefix("PILUITUS_"), default))
    except (TypeError, ValueError, OverflowError):
        value = default
    if not math.isfinite(value) or value <= 0.0:
        value = default
    return min(2.0, max(0.05, value))


def _gate_distance_band(ratio: object, limit: float) -> str:
    """Bucket a measured ratio by distance from its existing active gate."""
    try:
        value = float(ratio)
    except (TypeError, ValueError, OverflowError):
        return "unavailable"
    if not math.isfinite(value) or value < 0.0 or not math.isfinite(limit) or limit <= 0.0:
        return "unavailable"
    relative = value / limit
    if relative <= 0.80:
        return "comfortable"
    if relative <= 1.0 + 1e-9:
        return "near_pass"
    if relative <= 1.25 + 1e-9:
        return "near_fail"
    return "far_fail"


def _apply_adverse_slippage(price: float, transaction_side: str, slippage_bps: float) -> float:
    rate = max(0.0, slippage_bps) / 10_000.0
    adjusted = price * (1.0 + rate if transaction_side == "BUY" else 1.0 - rate)
    return adjusted if math.isfinite(adjusted) and adjusted > 0.0 else price


class ShadowForwardTracker:
    """Label candidate forward performance at fixed horizons using fresh executable BBO."""

    def __init__(
        self,
        horizons_seconds: tuple[int, ...] = (60, 180, 300, 600),
        *,
        max_label_lag_sec: float = 30.0,
        on_time_label_lag_sec: float = 10.0,
        max_pending_per_ticker: int = 100,
        completed_label_capacity: int = SHADOW_COMPLETED_LABEL_JOURNAL_LIMIT,
    ) -> None:
        if not isinstance(horizons_seconds, (list, tuple)) or not horizons_seconds:
            raise ValueError("At least one positive integral shadow horizon is required.")
        parsed_horizons = [positive_integer(value) for value in horizons_seconds]
        if any(value is None for value in parsed_horizons):
            raise ValueError("Shadow horizons must be positive integral seconds.")
        normalized = tuple(sorted(set(parsed_horizons)))
        self.horizons_seconds = normalized

        max_label_lag = finite_number(max_label_lag_sec)
        on_time_label_lag = finite_number(on_time_label_lag_sec)
        pending_limit = finite_number(max_pending_per_ticker)
        if (
            max_label_lag is None or on_time_label_lag is None
            or pending_limit is None or pending_limit < 0.0
            or not pending_limit.is_integer()
        ):
            raise ValueError("Shadow tracker limits must be finite numeric values; pending limit must be integral.")
        self.max_label_lag_sec = max(1.0, max_label_lag)
        self.on_time_label_lag_sec = max(0.0, on_time_label_lag)
        # This is a warning threshold, not a hard cap. Dropping the oldest
        # candidate here silently destroys forward-label coverage precisely
        # during high-activity periods. Keep every candidate until its horizons
        # are labelled and expose sustained backlog through a rate-limited log.
        self.max_pending_per_ticker = max(1, int(pending_limit))
        completed_capacity = positive_integer(completed_label_capacity)
        if completed_capacity is None:
            raise ValueError("Completed-label deduplication capacity must be a positive integer.")
        self.completed_label_capacity = completed_capacity
        self._pending: dict[str, list[dict[str, Any]]] = {}
        self._pending_backlog_warned: set[str] = set()
        # Match the bounded persistent outcome journal: retain only identities
        # that can still be replayed from that journal, in chronological order.
        self._completed_label_keys: set[tuple[str, int]] = set()
        self._completed_label_order: deque[tuple[str, int]] = deque()
        self.max_segment_groups = 1800
        self._segment_overflow_labels = 0
        self._segment_overflow_key_updates = 0
        self._label_stats: dict[str, dict[str, float | int]] = {
            "eligible": self._new_stats_bucket(),
            "ineligible": self._new_stats_bucket(),
        }
        # Bounded cross-sections let PAPER research compare direction, ticker,
        # market regime, score band, horizon and Moscow trading hour.
        self._segment_stats: dict[str, dict[str, float | int]] = {}
        self._signal_attribution_counts = {
            "LINKED": 0, "PENDING": 0, "NOT_EVALUATED": 0, "LEGACY": 0, "INVALID": 0,
        }
        self._signal_execution_counts = {
            "NOT_REQUESTED": 0, "PENDING": 0, "OPENED": 0,
            "ACCEPTED": 0, "BLOCKED": 0, "FAILED": 0, "INVALID": 0,
        }
        # Per-ticker ATR reference uses only earlier, distinct closed-M1 buckets.
        self._atr_history: dict[str, deque[float]] = {}
        self._atr_history_last_bucket: dict[str, int] = {}
        # No-pattern observations cannot pass the active M1 entry guard. Keep
        # only one shadow row per ticker/side/closed M1 bucket to prevent quote
        # bursts from dominating forward-label statistics.
        self._no_pattern_candidate_ids: dict[tuple[str, str, int], str] = {}
        self._no_pattern_dedup_capacity = 4096

    def clear(self) -> int:
        """Drop pending labels and all in-memory aggregates for a clean session."""
        discarded_pending = sum(len(rows) for rows in self._pending.values())
        self._pending.clear()
        self._pending_backlog_warned.clear()
        self._completed_label_keys.clear()
        self._completed_label_order.clear()
        self._label_stats = {
            "eligible": self._new_stats_bucket(),
            "ineligible": self._new_stats_bucket(),
        }
        self._segment_stats.clear()
        self._signal_attribution_counts = {
            "LINKED": 0, "PENDING": 0, "NOT_EVALUATED": 0, "LEGACY": 0, "INVALID": 0,
        }
        self._signal_execution_counts = {
            "NOT_REQUESTED": 0, "PENDING": 0, "OPENED": 0,
            "ACCEPTED": 0, "BLOCKED": 0, "FAILED": 0, "INVALID": 0,
        }
        self._segment_overflow_labels = 0
        self._segment_overflow_key_updates = 0
        self._atr_history.clear()
        self._atr_history_last_bucket.clear()
        self._no_pattern_candidate_ids.clear()
        return discarded_pending

    @staticmethod
    def _new_stats_bucket() -> dict[str, float | int]:
        return {
            "labels": 0, "ok": 0, "late": 0, "no_fresh_bbo": 0,
            "positive": 0, "negative": 0, "net_sum_pct": 0.0, "gross_sum_pct": 0.0,
            "net_positive_sum_pct": 0.0, "net_negative_sum_pct": 0.0,
            "mfe_sum_pct": 0.0, "mae_sum_pct": 0.0,
            "mfe_time_sum_sec": 0.0, "mae_time_sum_sec": 0.0,
            "valid_bbo_observations_sum": 0, "bbo_observation_span_sum_sec": 0.0,
        }

    @staticmethod
    def _accumulate_stats(bucket: dict[str, float | int], label: Mapping[str, Any]) -> None:
        bucket["labels"] = int(bucket["labels"]) + 1
        result = str(label.get("result") or "")
        if result == "OK":
            bucket["ok"] = int(bucket["ok"]) + 1
            net = _number(label, "net_executable_return_pct", math.nan)
            gross = _number(label, "gross_executable_return_pct", math.nan)
            if math.isfinite(net):
                bucket["net_sum_pct"] = float(bucket["net_sum_pct"]) + net
                if net > 0.0:
                    bucket["positive"] = int(bucket["positive"]) + 1
                    bucket["net_positive_sum_pct"] = float(bucket["net_positive_sum_pct"]) + net
                elif net < 0.0:
                    bucket["negative"] = int(bucket["negative"]) + 1
                    bucket["net_negative_sum_pct"] = float(bucket["net_negative_sum_pct"]) + abs(net)
            if math.isfinite(gross):
                bucket["gross_sum_pct"] = float(bucket["gross_sum_pct"]) + gross
            bucket["mfe_sum_pct"] = float(bucket["mfe_sum_pct"]) + _number(label, "mfe_executable_pct")
            bucket["mae_sum_pct"] = float(bucket["mae_sum_pct"]) + _number(label, "mae_executable_pct")
            bucket["mfe_time_sum_sec"] = float(bucket["mfe_time_sum_sec"]) + _number(label, "time_to_mfe_sec")
            bucket["mae_time_sum_sec"] = float(bucket["mae_time_sum_sec"]) + _number(label, "time_to_mae_sec")
            bucket["valid_bbo_observations_sum"] = int(bucket["valid_bbo_observations_sum"]) + int(max(0.0, _number(label, "valid_bbo_observations")))
            bucket["bbo_observation_span_sum_sec"] = float(bucket["bbo_observation_span_sum_sec"]) + max(0.0, _number(label, "bbo_observation_span_sec"))
        elif result == "LABEL_LATE":
            bucket["late"] = int(bucket["late"]) + 1
        elif result == "NO_FRESH_BBO":
            bucket["no_fresh_bbo"] = int(bucket["no_fresh_bbo"]) + 1

    @staticmethod
    def _score_band(score: float) -> str:
        value = min(100.0, max(0.0, score))
        lower = 90 if value >= 90 else int(value // 10) * 10
        upper = 100 if lower == 90 else lower + 9
        return f"{lower:02d}-{upper:02d}"

    @staticmethod
    def _fresh_bbo(metrics: Mapping[str, Any]) -> tuple[bool, dict[str, Any]]:
        bid = _number(metrics, "bid")
        ask = _number(metrics, "ask")
        bid_age = _number(metrics, "bid_quote_age_sec", math.inf)
        ask_age = _number(metrics, "ask_quote_age_sec", math.inf)
        max_age = min(5.0, max(0.25, _number(metrics, "bbo_max_age_sec", 2.0)))
        if _number(metrics, "bid_ask_available") < 0.5 or _number(metrics, "spread_available") < 0.5:
            unavailable_reason = "MISSING_BBO_FLAGS"
        elif bid <= 0.0:
            unavailable_reason = "MISSING_BID"
        elif ask <= 0.0:
            unavailable_reason = "MISSING_ASK"
        elif ask < bid:
            unavailable_reason = "CROSSED_BBO"
        elif bid_age < 0.0 or bid_age > max_age:
            unavailable_reason = "BID_STALE"
        elif ask_age < 0.0 or ask_age > max_age:
            unavailable_reason = "ASK_STALE"
        else:
            unavailable_reason = "OK"
        valid = unavailable_reason == "OK"
        return valid, {
            "bid": bid,
            "ask": ask,
            "bid_age_sec": bid_age,
            "ask_age_sec": ask_age,
            "max_age_sec": max_age,
            "unavailable_reason": unavailable_reason,
        }

    def prepare_candidate_metrics(
        self,
        ticker: str,
        metrics: Mapping[str, Any],
        *,
        now_mono: float | None = None,
    ) -> float | None:
        """Attach point-in-time ATR/regime context before strategy scoring.

        Only a coherent fresh BBO can seed the baseline. ATR references use
        earlier, distinct closed-M1 buckets; the current observation is appended
        only after its own regime has been classified.
        """
        symbol = str(ticker or "").strip().upper().split("@")[0]
        if not symbol or not isinstance(metrics, Mapping) or not isinstance(metrics, dict):
            return None
        fresh, _quote = self._fresh_bbo(metrics)
        if not fresh:
            return None
        stamp = _monotonic_stamp(now_mono)
        if stamp is None:
            return None

        atr_pct = _number(metrics, "bar_atr_pct", math.nan)
        atr_age_sec = _number(metrics, "bar_atr_age_sec", math.nan)
        atr_observation_time = (
            stamp - atr_age_sec
            if math.isfinite(atr_age_sec) and atr_age_sec >= 0.0
            else stamp
        )
        atr_minute_bucket = int(atr_observation_time // 60.0)
        atr_history = self._atr_history.setdefault(symbol, deque(maxlen=300))
        prior_atr = list(atr_history)
        atr_reference = median(prior_atr) if len(prior_atr) >= 20 else None
        market_context = classify_market_regime(
            metrics,
            atr_reference_pct=atr_reference,
            atr_reference_samples=len(prior_atr),
        )

        # A quote burst within one completed M1 candle is one volatility sample,
        # never a synthetic enlargement of the historical reference population.
        if math.isfinite(atr_pct) and atr_pct > 0.0:
            if self._atr_history_last_bucket.get(symbol) != atr_minute_bucket:
                atr_history.append(atr_pct)
                self._atr_history_last_bucket[symbol] = atr_minute_bucket
        metrics.update({
            "atr_reference_pct": atr_reference,
            "atr_reference_samples": len(prior_atr),
            **market_context,
        })
        return stamp

    def record_candidate(
        self,
        ticker: str,
        direction: str,
        metrics: Mapping[str, Any],
        shadow_result: Mapping[str, Any],
        *,
        market_context_prepared: bool = False,
        now_mono: float | None = None,
    ) -> str | None:
        """Start a forward label only when the candidate had a fresh coherent BBO."""
        symbol = str(ticker or "").strip().upper().split("@")[0]
        side = str(direction or "").strip().upper()
        if not symbol or side not in {"BUY", "SELL"} or not isinstance(metrics, Mapping):
            return None
        fresh, quote = self._fresh_bbo(metrics)
        if not fresh:
            return None

        stamp = _monotonic_stamp(now_mono)
        if stamp is None:
            return None
        if not market_context_prepared:
            prepared_stamp = self.prepare_candidate_metrics(
                symbol, metrics, now_mono=stamp
            )
            if prepared_stamp is None:
                return None
            stamp = prepared_stamp
        now_mono = stamp

        # No confirmed M1 trigger means the candidate is not eligible for the
        # active entry path. Repeated quote events for the same closed candle
        # therefore share one research observation instead of multiplying labels.
        no_pattern_key: tuple[str, str, int] | None = None
        if _number(metrics, "bar_pattern_confirmed") < 0.5:
            atr_age_sec = _number(metrics, "bar_atr_age_sec", math.nan)
            if math.isfinite(atr_age_sec) and atr_age_sec >= 0.0:
                observed_at = now_mono - atr_age_sec
                no_pattern_key = (symbol, side, int(observed_at // 60.0))
                prior_candidate_id = self._no_pattern_candidate_ids.get(no_pattern_key)
                if prior_candidate_id:
                    return prior_candidate_id

        entry_bid = quote["bid"]
        entry_ask = quote["ask"]
        entry_price = entry_ask if side == "BUY" else entry_bid
        entry_mid = (entry_bid + entry_ask) / 2.0
        commission_pct, slippage_bps = _cost_settings()
        entry_fill = _apply_adverse_slippage(
            entry_price, "BUY" if side == "BUY" else "SELL", slippage_bps
        )
        atr_pct = _number(metrics, "bar_atr_pct", math.nan)
        market_context = {
            key: metrics.get(key)
            for key in (
                "market_regime", "volatility_regime", "liquidity_regime",
                "directional_regime", "atr_pct", "atr_reference_pct",
                "atr_reference_samples", "atr_vs_reference_ratio",
                "spread_atr_ratio", "trade_count_60s", "direction_evidence_count",
            )
            if key in metrics
        }
        entry_economics = estimate_entry_economics(
            side=side, bid=entry_bid, ask=entry_ask,
            commission_pct_per_side=commission_pct,
            slippage_bps_per_side=slippage_bps, atr_pct=atr_pct,
        )
        cost_limit = _ratio_limit_env("PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO", 0.50)
        cost_ratio = (
            entry_economics.get("cost_to_atr_ratio")
            if entry_economics.get("available") else None
        )
        spread_ratio = _number(shadow_result, "spread_atr_ratio", math.nan)
        if not math.isfinite(spread_ratio):
            spread_value = _number(metrics, "spread_pct", math.nan)
            if math.isfinite(spread_value) and math.isfinite(atr_pct) and atr_pct > 0.0:
                spread_ratio = spread_value / atr_pct
        spread_limit = _ratio_limit_env("PILUITUS_MAX_SPREAD_TO_ATR_RATIO", 0.50)
        created_at_utc = datetime.now(timezone.utc)
        created_at_msk = created_at_utc.astimezone(_MOSCOW_TZ)
        candidate_id = uuid4().hex[:16]
        raw_components = shadow_result.get("components", {})
        component_source = raw_components if isinstance(raw_components, Mapping) else {}
        row = {
            "candidate_id": candidate_id,
            "ticker": symbol,
            "side": side,
            "created_monotonic": now_mono,
            "created_at_utc": created_at_utc.isoformat(timespec="milliseconds"),
            "created_at_msk": created_at_msk.isoformat(timespec="milliseconds"),
            "entry_hour_msk": created_at_msk.strftime("%H"),
            "entry_bid": entry_bid,
            "entry_ask": entry_ask,
            "entry_bid_age_sec": quote["bid_age_sec"],
            "entry_ask_age_sec": quote["ask_age_sec"],
            "entry_bbo_max_age_sec": quote["max_age_sec"],
            "entry_mid": entry_mid,
            "entry_executable_price": entry_price,
            "entry_fill_price": entry_fill,
            "commission_pct_per_side": commission_pct,
            "slippage_bps": slippage_bps,
            "score": _number(shadow_result, "score"),
            "strategy_score": _number(shadow_result, "strategy_score", math.nan),
            "strategy_score_min": _number(shadow_result, "strategy_score_min", math.nan),
            "strategy_eligible": (
                bool(shadow_result.get("strategy_eligible"))
                if isinstance(shadow_result.get("strategy_eligible"), bool) else None
            ),
            "strategy_variant": str(shadow_result.get("strategy_variant") or "UNAVAILABLE"),
            "strategy_variant_id": str(
                shadow_result.get("strategy_variant_id") or f"{side}|UNAVAILABLE"
            ),
            "strategy_edge_model_version": int(
                _number(shadow_result, "strategy_edge_model_version", 0.0)
            ),
            "expected_net_edge_pct": shadow_result.get("expected_net_edge_pct"),
            "net_edge_to_cost_ratio": shadow_result.get("net_edge_to_cost_ratio"),
            "net_reward_to_risk": shadow_result.get("net_reward_to_risk"),
            "strategy_hard_blocks": [
                str(item) for item in shadow_result.get("strategy_hard_blocks", [])
                if str(item).strip()
            ][:12] if isinstance(shadow_result.get("strategy_hard_blocks", []), (list, tuple, set)) else [],
            "component_points": {
                name: round(_number(component_source, name, math.nan), 3)
                for name in _COMPONENT_NAMES
                if math.isfinite(_number(component_source, name, math.nan))
            },
            "shadow_eligible": bool(shadow_result.get("eligible", False)),
            "regime": str(shadow_result.get("regime") or "UNKNOWN"),
            **market_context,
            "entry_economics": entry_economics,
            "minimum_favorable_move_pct": (
                entry_economics.get("minimum_favorable_move_pct")
                if entry_economics.get("available") else None
            ),
            # Persist the PRE-LLM planned reward and cost contract used by the
            # active entry gate, so forward labels can be grouped by expected
            # net payoff rather than only by raw signal score.
            "entry_cost_to_atr_ratio": _number(metrics, "entry_cost_to_atr_ratio", math.nan),
            "entry_minimum_favorable_move_pct": _number(metrics, "entry_minimum_favorable_move_pct", math.nan),
            "planned_target_move_pct": _number(metrics, "entry_target_move_pct", math.nan),
            "planned_net_reward_to_risk": _number(metrics, "entry_net_reward_to_risk", math.nan),
            "entry_cost_evaluation_limit": _number(metrics, "entry_cost_evaluation_limit", math.nan),
            "cost_to_atr_ratio": cost_ratio,
            "cost_gate_band": _gate_distance_band(cost_ratio, cost_limit),
            "cost_gate_limit": cost_limit,
            "cost_to_atr_gate_variants": {
                f"{threshold:.2f}": bool(
                    cost_ratio is not None
                    and math.isfinite(float(cost_ratio))
                    and float(cost_ratio) <= threshold
                )
                for threshold in (0.25, 0.35, 0.50, 0.65, 0.80, 1.00, 1.25)
            },
            "spread_atr_ratio": spread_ratio if math.isfinite(spread_ratio) else None,
            "spread_gate_band": _gate_distance_band(spread_ratio, spread_limit),
            "spread_gate_limit": spread_limit,
            "hard_blocks": [
                str(item) for item in shadow_result.get("hard_blocks", [])
                if str(item).strip()
            ][:12] if isinstance(shadow_result.get("hard_blocks", []), (list, tuple, set)) else [],
            "reasons": [
                str(item) for item in shadow_result.get("reasons", [])
                if str(item).strip()
            ][:12] if isinstance(shadow_result.get("reasons", []), (list, tuple, set)) else [],
            "queue_imbalance": _number(metrics, "queue_imbalance") if _number(metrics, "queue_imbalance_available") >= 0.5 else None,
            "queue_imbalance_5s": _number(metrics, "queue_imbalance_5s") if _number(metrics, "queue_imbalance_5s_available") >= 0.5 else None,
            "queue_imbalance_5s_coverage_sec": _number(metrics, "queue_imbalance_5s_coverage_sec"),
            "queue_imbalance_5s_samples": int(max(0.0, _number(metrics, "queue_imbalance_5s_samples"))),
            "queue_imbalance_5s_positive_time_pct": _number(metrics, "queue_imbalance_5s_positive_time_pct", math.nan),
            "ofi_5s": _number(metrics, "ofi_5s") if _number(metrics, "ofi_5s_available") >= 0.5 else math.nan,
            "ofi_5s_available": bool(_number(metrics, "ofi_5s_available") >= 0.5),
            "ofi_5s_samples": int(max(0.0, _number(metrics, "ofi_5s_samples"))),
            "ofi_5s_coverage_sec": _number(metrics, "ofi_5s_coverage_sec"),
            "spread_pct": _number(metrics, "spread_pct"),
            "atr_pct": atr_pct,
            "spread_atr_ratio": _number(shadow_result, "spread_atr_ratio", math.nan),
            "volume_spike": _number(metrics, "volume_spike"),
            "trade_count_60s": int(max(0.0, _number(metrics, "trade_count_60s"))),
            "trade_flow_imbalance_30s": _number(metrics, "trade_flow_imbalance_30s", math.nan),
            "trade_history_coverage_sec": _number(metrics, "trade_history_coverage_sec", math.nan),
            "trade_realized_volatility_60s_pct": _number(metrics, "trade_realized_volatility_60s_pct", math.nan),
            "trade_volume_5s": _number(metrics, "trade_volume_5s", math.nan),
            "trade_volume_baseline_5s": _number(metrics, "trade_volume_baseline_5s", math.nan),
            "price_change_pct": _number(metrics, "price_change_pct"),
            "price_vs_vwap_pct": _number(metrics, "price_vs_vwap_pct"),
            "m1_pattern_confirmed": _number(metrics, "bar_pattern_confirmed"),
            "m1_pattern": str(metrics.get("bar_pattern_name") or ""),
            "m1_pattern_regime": str(metrics.get("bar_pattern_regime") or "UNCLASSIFIED"),
            "m1_pattern_candidate": str(metrics.get("bar_pattern_candidate") or ""),
            "m1_pattern_quality_score": _number(metrics, "bar_pattern_quality_score", math.nan),
            "m1_pattern_rejection_reason": str(metrics.get("bar_pattern_rejection_reason") or ""),
            "m1_breakout_retest_confirmed": _number(metrics, "bar_breakout_retest_confirmed", math.nan),
            "m1_signal_gap_atr": _number(metrics, "bar_signal_gap_atr", math.nan),
            "m1_breakout_extension_atr": _number(metrics, "bar_breakout_extension_atr", math.nan),
            "m1_breakout_actual_extension_atr": _number(metrics, "bar_breakout_actual_extension_atr", math.nan),
            "m1_breakout_max_extension_atr": _number(metrics, "bar_breakout_max_extension_atr", math.nan),
            "remaining_horizons": list(self.horizons_seconds),
            # Excursions are net of configured two-sided costs; gross values are
            # retained separately. Zero is the entry-time baseline when no
            # favorable/adverse movement has yet been observed.
            "mfe_executable_pct": 0.0,
            "mae_executable_pct": 0.0,
            "mfe_gross_executable_pct": 0.0,
            "mae_gross_executable_pct": 0.0,
            "time_to_mfe_sec": 0.0,
            "time_to_mae_sec": 0.0,
            "mfe_at_utc": created_at_utc.isoformat(timespec="milliseconds"),
            "mae_at_utc": created_at_utc.isoformat(timespec="milliseconds"),
            "valid_bbo_observations": 0,
            "first_valid_bbo_elapsed_sec": None,
            "last_valid_bbo_elapsed_sec": None,
            "bbo_observation_span_sec": 0.0,
            "no_fresh_bbo_observations": 0,
            "last_bbo_unavailable_reason": None,
            "signal_engine_version": str(shadow_result.get("signal_engine") or "UNAVAILABLE"),
            "signal_decision": str(shadow_result.get("signal") or "UNAVAILABLE").strip().upper(),
            "signal_status": str(shadow_result.get("signal_status") or "UNAVAILABLE").strip().upper(),
            "signal_score": _number(shadow_result, "signal_score", math.nan),
            "signal_block_reasons": [
                str(reason)[:120]
                for reason in (
                    shadow_result.get("signal_block_reasons")
                    if isinstance(shadow_result.get("signal_block_reasons"), (list, tuple))
                    else []
                )
            ][:30],
            "signal_linked": False,
            "signal_attribution_state": "PENDING",
            "signal_verdict_id": None,
            "signal_candidate_decision": side,
            "signal_verdict_status": "UNAVAILABLE",
            "signal_reason_code": "PENDING",
            "signal_execution_status": "NOT_REQUESTED",
        }
        pending = self._pending.setdefault(symbol, [])
        pending.append(row)
        if no_pattern_key is not None:
            self._no_pattern_candidate_ids[no_pattern_key] = candidate_id
            while len(self._no_pattern_candidate_ids) > self._no_pattern_dedup_capacity:
                oldest_key = next(iter(self._no_pattern_candidate_ids))
                self._no_pattern_candidate_ids.pop(oldest_key, None)
        if len(pending) >= self.max_pending_per_ticker and symbol not in self._pending_backlog_warned:
            self._pending_backlog_warned.add(symbol)
            logger.warning(
                "[STRATEGY SHADOW BACKLOG] ticker=%s pending=%d warning_threshold=%d; "
                "no candidates were discarded; all forward horizons remain queued.",
                symbol, len(pending), self.max_pending_per_ticker,
            )
        logger.info(
            "[STRATEGY SHADOW SAMPLE] id=%s ticker=%s side=%s score=%.1f eligible=%s "
            "entry=%s entry_fill=%.6f commission=%.4f%%/side slippage=%.2fbps "
            "trades60=%d flow30=%s spread_ATR=%s market_regime=%s "
            "min_favorable_move=%s cost_to_ATR=%s",
            candidate_id, symbol, side, row["score"], row["shadow_eligible"],
            "ASK" if side == "BUY" else "BID", entry_fill, commission_pct, slippage_bps,
            row["trade_count_60s"],
            f'{row["trade_flow_imbalance_30s"]:+.3f}' if math.isfinite(row["trade_flow_imbalance_30s"]) else "NA",
            f'{row["spread_atr_ratio"]:.3f}' if math.isfinite(row["spread_atr_ratio"]) else "NA",
            row.get("market_regime", "UNKNOWN"),
            f'{row["minimum_favorable_move_pct"]:.4f}%' if row.get("minimum_favorable_move_pct") is not None else "NA",
            f'{row["cost_to_atr_ratio"]:.3f}' if row.get("cost_to_atr_ratio") is not None else "NA",
        )
        return candidate_id

    def attach_signal_verdict(
        self,
        candidate_id: str,
        *,
        verdict_id: str | None,
        engine_version: str,
        decision: str,
        signal_status: str,
        signal_score: float | None,
        block_reasons: list[str] | tuple[str, ...] = (),
        reason_code: str = "",
        execution_status: str = "PENDING",
        candidate_decision: str | None = None,
        verdict_status: str | None = None,
    ) -> bool:
        """Attach a deterministic signal decision without probability semantics."""
        identifier = str(candidate_id or "").strip()
        verdict_identifier = str(verdict_id or "").strip()
        if not identifier or not verdict_identifier:
            return False
        score_value: float | None
        try:
            parsed_score = float(signal_score) if signal_score is not None else math.nan
        except (TypeError, ValueError, OverflowError):
            parsed_score = math.nan
        score_value = parsed_score if math.isfinite(parsed_score) else None
        raw_reasons = block_reasons if isinstance(block_reasons, (list, tuple, set)) else ()
        reasons = [
            str(reason).strip()[:120]
            for reason in raw_reasons
            if str(reason).strip()
        ][:30]
        normalized_decision = str(decision or "").strip().upper()
        normalized_status = str(signal_status or "UNKNOWN").strip().upper()
        normalized_reason = str(reason_code or "NOT_PROVIDED").strip().upper()[:80]
        if not isinstance(execution_status, str):
            return False
        normalized_execution_status = execution_status.strip().upper()
        if normalized_execution_status not in {
            "NOT_REQUESTED", "PENDING", "OPENED", "ACCEPTED", "BLOCKED", "FAILED",
        }:
            return False
        for rows in self._pending.values():
            for row in rows:
                if row.get("candidate_id") != identifier:
                    continue
                state = row.get("signal_attribution_state")
                if state == "NOT_EVALUATED":
                    return False
                if state == "LINKED":
                    # Duplicate delivery is idempotent; a second verdict cannot
                    # rewrite the decision already attributed to this candidate.
                    return row.get("signal_verdict_id") == verdict_identifier
                side = str(row.get("side") or "").strip().upper()
                if normalized_decision not in {"BUY", "SELL", "HOLD"}:
                    normalized_decision = "HOLD"
                    normalized_status = "SHADOW_BLOCKED"
                    normalized_reason = "INVALID_SIGNAL_DECISION"
                    reasons = list(dict.fromkeys([*reasons, normalized_reason]))[:30]
                elif normalized_decision in {"BUY", "SELL"} and normalized_decision != side:
                    normalized_decision = "HOLD"
                    normalized_status = "SHADOW_BLOCKED"
                    normalized_reason = "SIGNAL_DIRECTION_CONFLICT"
                    reasons = list(dict.fromkeys([*reasons, normalized_reason]))[:30]
                normalized_candidate_decision = str(
                    candidate_decision or side
                ).strip().upper()
                if normalized_candidate_decision not in {"BUY", "SELL", "HOLD"}:
                    normalized_candidate_decision = side
                normalized_verdict_status = str(
                    verdict_status or normalized_status
                ).strip().upper()[:40] or "UNKNOWN"
                row.update({
                    "signal_linked": True,
                    "signal_attribution_state": "LINKED",
                    "signal_verdict_id": verdict_identifier,
                    "signal_engine_version": str(engine_version or "UNAVAILABLE")[:80],
                    "signal_candidate_decision": normalized_candidate_decision,
                    "signal_decision": normalized_decision,
                    "signal_status": normalized_status,
                    "signal_verdict_status": normalized_verdict_status,
                    "signal_score": score_value,
                    "signal_block_reasons": reasons,
                    "signal_reason_code": normalized_reason,
                    "signal_execution_status": normalized_execution_status,
                })
                return True
        return False

    def mark_signal_not_evaluated(
        self, candidate_id: str, *, reason_code: str,
    ) -> bool:
        """Record a candidate rejected before deterministic signal evaluation."""
        identifier = str(candidate_id or "").strip()
        reason = str(reason_code or "PREFILTER_BLOCKED").strip().upper()[:80]
        if not identifier:
            return False
        for rows in self._pending.values():
            for row in rows:
                if row.get("candidate_id") != identifier:
                    continue
                if row.get("signal_attribution_state") == "LINKED":
                    return False
                row.update({
                    "signal_linked": False,
                    "signal_attribution_state": "NOT_EVALUATED",
                    "signal_reason_code": reason,
                    "signal_status": "NOT_EVALUATED",
                    "signal_execution_status": "NOT_REQUESTED",
                })
                return True
        return False

    def attach_llm_verdict(
        self,
        candidate_id: str,
        *,
        verdict_id: str,
        model_decision: str,
        final_decision: str,
        signal_status: str,
        confidence: float | None,
        reason_code: str,
        local_guard: str,
        execution_status: str,
    ) -> bool:
        """Attach the final LLM/system verdict to its still-pending shadow candidate."""
        identifier = str(candidate_id or "").strip()
        if not identifier:
            return False
        model = str(model_decision or "UNKNOWN").strip().upper()
        final = str(final_decision or "HOLD").strip().upper()
        status = str(signal_status or "UNKNOWN").strip().upper()
        try:
            confidence_value = float(confidence) if confidence is not None else math.nan
        except (TypeError, ValueError, OverflowError):
            confidence_value = math.nan
        if not math.isfinite(confidence_value):
            confidence_value = None
        else:
            confidence_value = min(100.0, max(0.0, confidence_value))
        for rows in self._pending.values():
            for row in rows:
                if row.get("candidate_id") != identifier:
                    continue
                if row.get("llm_attribution_state") == "NOT_CALLED":
                    return False
                row.update({
                    "llm_linked": True,
                    "llm_attribution_state": "LINKED",
                    "llm_not_called_reason": None,
                    "llm_verdict_id": str(verdict_id or "") or None,
                    "llm_model_decision": model,
                    "llm_final_decision": final,
                    "llm_signal_status": status,
                    "llm_confidence": confidence_value,
                    "llm_reason_code": str(reason_code or "NOT_PROVIDED")[:80],
                    "llm_local_guard": str(local_guard or "")[:160],
                    "llm_execution_status": str(execution_status or "UNKNOWN").upper(),
                })
                return True
        return False

    def mark_llm_not_called(self, candidate_id: str, *, reason_code: str) -> bool:
        """Record a known pre-LLM rejection without confusing it with a lost link."""
        identifier = str(candidate_id or "").strip()
        reason = str(reason_code or "PREFILTER_BLOCKED").strip().upper()[:80]
        if not identifier:
            return False
        for rows in self._pending.values():
            for row in rows:
                if row.get("candidate_id") != identifier:
                    continue
                if row.get("llm_attribution_state") == "LINKED":
                    return False
                row.update({
                    "llm_linked": False,
                    "llm_attribution_state": "NOT_CALLED",
                    "llm_not_called_reason": reason,
                    "llm_model_decision": "NOT_CALLED",
                    "llm_final_decision": "NOT_CALLED",
                    "llm_signal_status": "NOT_CALLED",
                    "llm_reason_code": reason,
                    "llm_local_guard": "PRE_LLM_FILTER",
                    "llm_execution_status": "NOT_REQUESTED",
                })
                return True
        return False

    def update_execution_result(
        self,
        candidate_id: str,
        *,
        execution_status: str,
        expected_verdict_id: str | None = None,
        expected_ticker: str | None = None,
    ) -> bool:
        """Update a linked candidate only when its optional verdict and ticker identities match."""
        identifier = str(candidate_id or "").strip()
        if not identifier:
            return False
        if expected_verdict_id is not None and (
            not isinstance(expected_verdict_id, str) or not expected_verdict_id.strip()
        ):
            return False
        if not isinstance(execution_status, str):
            return False
        status = execution_status.strip().upper()
        if status not in {"PENDING", "OPENED", "ACCEPTED", "BLOCKED", "FAILED"}:
            return False
        for rows in self._pending.values():
            for row in rows:
                if row.get("candidate_id") != identifier:
                    continue
                field = (
                    "signal_execution_status" if row.get("signal_linked")
                    else "llm_execution_status" if row.get("llm_linked")
                    else None
                )
                if field is None:
                    return False
                if (
                    expected_verdict_id is not None
                    and row.get("signal_verdict_id") != expected_verdict_id
                ):
                    return False
                if expected_ticker is not None:
                    if (
                        not isinstance(expected_ticker, str)
                        or not expected_ticker.strip()
                        or str(row.get("ticker") or "").strip().upper()
                        != expected_ticker.strip().upper()
                    ):
                        return False
                current = str(row.get(field) or "NOT_REQUESTED").strip().upper()
                if not is_execution_status_transition_allowed(current, status):
                    return False
                row[field] = status
                return True
        return False

    @staticmethod
    def _signal_label_fields(row: Mapping[str, Any]) -> dict[str, Any]:
        """Expose deterministic signal attribution without probability semantics."""
        return {
            "signal_linked": bool(row.get("signal_linked", False)),
            "signal_attribution_state": str(row.get("signal_attribution_state") or "PENDING"),
            "signal_verdict_id": row.get("signal_verdict_id"),
            "signal_engine_version": str(row.get("signal_engine_version") or "UNAVAILABLE"),
            "signal_decision": str(row.get("signal_decision") or "UNAVAILABLE"),
            "signal_status": str(row.get("signal_status") or "UNAVAILABLE"),
            "signal_score": row.get("signal_score"),
            "signal_block_reasons": list(row.get("signal_block_reasons") or []),
            "signal_reason_code": str(row.get("signal_reason_code") or "PENDING"),
            "signal_execution_status": str(row.get("signal_execution_status") or "NOT_REQUESTED"),
        }

    @staticmethod
    def _llm_label_fields(row: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "llm_linked": bool(row.get("llm_linked", False)),
            "llm_attribution_state": str(row.get("llm_attribution_state") or "UNKNOWN_LEGACY"),
            "llm_not_called_reason": row.get("llm_not_called_reason"),
            "llm_verdict_id": row.get("llm_verdict_id"),
            "llm_model_decision": str(row.get("llm_model_decision") or "NOT_LINKED"),
            "llm_final_decision": str(row.get("llm_final_decision") or "NOT_LINKED"),
            "llm_signal_status": str(row.get("llm_signal_status") or "NOT_LINKED"),
            "llm_confidence": row.get("llm_confidence"),
            "llm_reason_code": str(row.get("llm_reason_code") or "NOT_LINKED"),
            "llm_local_guard": row.get("llm_local_guard"),
            "llm_execution_status": str(row.get("llm_execution_status") or "NOT_LINKED"),
        }

    @staticmethod
    def _executable_return_pct(row: Mapping[str, Any], exit_raw: float) -> tuple[float, float, float]:
        side = str(row["side"])
        exit_fill = _apply_adverse_slippage(
            exit_raw,
            "SELL" if side == "BUY" else "BUY",
            float(row["slippage_bps"]),
        )
        entry_fill = float(row["entry_fill_price"])
        entry_fill_price = entry_fill
        sign = 1.0 if side == "BUY" else -1.0
        gross_rub_per_share = (exit_fill - entry_fill) * sign
        fee_rub_per_share = (
            entry_fill + exit_fill
        ) * float(row["commission_pct_per_side"]) / 100.0
        net_rub_per_share = gross_rub_per_share - fee_rub_per_share
        gross_pct = gross_rub_per_share / entry_fill_price * 100.0
        net_pct = net_rub_per_share / entry_fill_price * 100.0
        return gross_pct, net_pct, exit_fill

    @staticmethod
    def _excursion_label_fields(row: Mapping[str, Any]) -> dict[str, Any]:
        """Snapshot executable-side excursions and the quality of quote observations."""
        return {
            "mfe_executable_pct": round(_number(row, "mfe_executable_pct"), 6),
            "mae_executable_pct": round(_number(row, "mae_executable_pct"), 6),
            "mfe_gross_executable_pct": round(_number(row, "mfe_gross_executable_pct"), 6),
            "mae_gross_executable_pct": round(_number(row, "mae_gross_executable_pct"), 6),
            "time_to_mfe_sec": round(_number(row, "time_to_mfe_sec"), 3),
            "time_to_mae_sec": round(_number(row, "time_to_mae_sec"), 3),
            "mfe_at_utc": row.get("mfe_at_utc"),
            "mae_at_utc": row.get("mae_at_utc"),
            "valid_bbo_observations": int(max(0.0, _number(row, "valid_bbo_observations"))),
            "first_valid_bbo_elapsed_sec": row.get("first_valid_bbo_elapsed_sec"),
            "last_valid_bbo_elapsed_sec": row.get("last_valid_bbo_elapsed_sec"),
            "bbo_observation_span_sec": round(_number(row, "bbo_observation_span_sec"), 3),
            "no_fresh_bbo_observations": int(max(0.0, _number(row, "no_fresh_bbo_observations"))),
        }

    def observe_market_tick(self, ticker: str, metrics: Mapping[str, Any]) -> list[dict[str, Any]]:
        """Update excursions and emit any horizon labels reached on a fresh quote."""
        symbol = str(ticker or "").strip().upper().split("@")[0]
        pending = self._pending.get(symbol)
        if not symbol or not pending:
            return []
        now_mono = _monotonic_stamp()
        if now_mono is None:
            return []
        fresh, quote = self._fresh_bbo(metrics) if isinstance(metrics, Mapping) else (False, {})
        completed: list[dict[str, Any]] = []
        survivors: list[dict[str, Any]] = []
        observed_at_utc = datetime.now(timezone.utc).isoformat(timespec="milliseconds")

        for row in pending:
            elapsed = max(0.0, now_mono - float(row["created_monotonic"]))
            side = str(row["side"])
            exit_raw = quote.get("bid", 0.0) if side == "BUY" else quote.get("ask", 0.0)
            mid = (
                (quote["bid"] + quote["ask"]) / 2.0 if fresh else 0.0
            )
            if fresh:
                gross_pct, net_pct, exit_fill = self._executable_return_pct(row, float(exit_raw))
                row["valid_bbo_observations"] = int(row.get("valid_bbo_observations", 0)) + 1
                if row.get("first_valid_bbo_elapsed_sec") is None:
                    row["first_valid_bbo_elapsed_sec"] = round(elapsed, 3)
                row["last_valid_bbo_elapsed_sec"] = round(elapsed, 3)
                row["bbo_observation_span_sec"] = round(
                    max(0.0, elapsed - float(row["first_valid_bbo_elapsed_sec"])), 3
                )
                if net_pct > float(row["mfe_executable_pct"]):
                    row["mfe_executable_pct"] = net_pct
                    row["time_to_mfe_sec"] = round(elapsed, 3)
                    row["mfe_at_utc"] = observed_at_utc
                if net_pct < float(row["mae_executable_pct"]):
                    row["mae_executable_pct"] = net_pct
                    row["time_to_mae_sec"] = round(elapsed, 3)
                    row["mae_at_utc"] = observed_at_utc
                if gross_pct > float(row["mfe_gross_executable_pct"]):
                    row["mfe_gross_executable_pct"] = gross_pct
                if gross_pct < float(row["mae_gross_executable_pct"]):
                    row["mae_gross_executable_pct"] = gross_pct
                row["last_bbo_unavailable_reason"] = None
            else:
                gross_pct = net_pct = exit_fill = math.nan
                row["no_fresh_bbo_observations"] = int(row.get("no_fresh_bbo_observations", 0)) + 1
                row["last_bbo_unavailable_reason"] = str(quote.get("unavailable_reason") or "UNKNOWN")

            remaining: list[int] = []
            for horizon in row["remaining_horizons"]:
                if elapsed >= horizon and fresh and elapsed <= horizon + self.max_label_lag_sec:
                    sign = 1.0 if side == "BUY" else -1.0
                    mid_return_pct = (
                        (mid / float(row["entry_mid"]) - 1.0) * 100.0 * sign
                    )
                    label_lag = round(max(0.0, elapsed - horizon), 3)
                    label_quality = (
                        "ON_TIME" if label_lag <= self.on_time_label_lag_sec else "DELAYED"
                    )
                    label = {
                        "candidate_id": row["candidate_id"],
                        **self._signal_label_fields(row),
                        **(self._llm_label_fields(row) if "llm_attribution_state" in row else {}),
                        **self._excursion_label_fields(row),
                        "ticker": symbol,
                        "side": side,
                        "entry_time_utc": row["created_at_utc"],
                        "entry_time_msk": row["created_at_msk"],
                        "entry_hour_msk": row["entry_hour_msk"],
                        "result": "OK",
                        "label_quality": label_quality,
                        "horizon_sec": horizon,
                        "elapsed_sec": round(elapsed, 3),
                        "excursion_observation_end_elapsed_sec": round(elapsed, 3),
                        "label_lag_sec": label_lag,
                        "entry_executable_price": round(float(row["entry_executable_price"]), 6),
                        "entry_fill_price": round(float(row["entry_fill_price"]), 6),
                        "exit_executable_price": round(float(exit_raw), 6),
                        "exit_fill_price": round(float(exit_fill), 6),
                        "exit_bid_age_sec": round(float(quote["bid_age_sec"]), 3),
                        "exit_ask_age_sec": round(float(quote["ask_age_sec"]), 3),
                        "exit_bbo_max_age_sec": round(float(quote["max_age_sec"]), 3),
                        "exit_spread_pct": _number(metrics, "spread_pct"),
                        "mid_return_pct": round(mid_return_pct, 6),
                        "gross_executable_return_pct": round(gross_pct, 6),
                        "net_executable_return_pct": round(net_pct, 6),
                        "score": row["score"],
                        "strategy_score": row.get("strategy_score"),
                        "strategy_score_min": row.get("strategy_score_min"),
                        "strategy_eligible": row.get("strategy_eligible"),
                        "strategy_variant": row.get("strategy_variant", "UNAVAILABLE"),
                        "strategy_variant_id": row.get("strategy_variant_id", f"{side}|UNAVAILABLE"),
                        "strategy_edge_model_version": row.get("strategy_edge_model_version", 0),
                        "expected_net_edge_pct": row.get("expected_net_edge_pct"),
                        "net_edge_to_cost_ratio": row.get("net_edge_to_cost_ratio"),
                        "net_reward_to_risk": row.get("net_reward_to_risk"),
                        "strategy_hard_blocks": list(row.get("strategy_hard_blocks") or []),
                        "component_points": dict(row.get("component_points") or {}),
                        "shadow_eligible": row["shadow_eligible"],
                        "regime": row["regime"],
                        "market_regime": row.get("market_regime", "UNKNOWN"),
                        "volatility_regime": row.get("volatility_regime", "UNKNOWN"),
                        "liquidity_regime": row.get("liquidity_regime", "UNKNOWN"),
                        "directional_regime": row.get("directional_regime", "UNKNOWN"),
                        "atr_reference_pct": row.get("atr_reference_pct"),
                        "atr_reference_samples": row.get("atr_reference_samples", 0),
                        "atr_vs_reference_ratio": row.get("atr_vs_reference_ratio"),
                        "minimum_favorable_move_pct": row.get("minimum_favorable_move_pct"),
                        "cost_to_atr_ratio": row.get("cost_to_atr_ratio"),
                        "cost_gate_band": row.get("cost_gate_band", "unavailable"),
                        "cost_gate_limit": row.get("cost_gate_limit"),
                        "spread_gate_band": row.get("spread_gate_band", "unavailable"),
                        "spread_gate_limit": row.get("spread_gate_limit"),
                        "entry_economics": dict(row.get("entry_economics") or {}),
                        "hard_blocks": list(row.get("hard_blocks", [])),
                        "reasons": list(row.get("reasons", [])),
                        "price_change_pct": row["price_change_pct"],
                        "price_vs_vwap_pct": row["price_vs_vwap_pct"],
                        "m1_pattern_confirmed": row["m1_pattern_confirmed"],
                        "m1_pattern": row["m1_pattern"],
                        "m1_pattern_regime": row["m1_pattern_regime"],
                        "m1_pattern_candidate": row["m1_pattern_candidate"],
                        "m1_pattern_quality_score": row["m1_pattern_quality_score"],
                        "m1_pattern_rejection_reason": row["m1_pattern_rejection_reason"],
                        "m1_breakout_retest_confirmed": row["m1_breakout_retest_confirmed"],
                        "m1_signal_gap_atr": row["m1_signal_gap_atr"],
                        "m1_breakout_extension_atr": row["m1_breakout_extension_atr"],
                        "m1_breakout_actual_extension_atr": row["m1_breakout_actual_extension_atr"],
                        "m1_breakout_max_extension_atr": row["m1_breakout_max_extension_atr"],
                        "queue_imbalance": row["queue_imbalance"],
                        "queue_imbalance_5s": row["queue_imbalance_5s"],
                        "queue_imbalance_5s_coverage_sec": row["queue_imbalance_5s_coverage_sec"],
                        "queue_imbalance_5s_samples": row["queue_imbalance_5s_samples"],
                        "queue_imbalance_5s_positive_time_pct": row["queue_imbalance_5s_positive_time_pct"],
                        "ofi_5s": row["ofi_5s"],
                        "ofi_5s_available": row["ofi_5s_available"],
                        "ofi_5s_samples": row["ofi_5s_samples"],
                        "ofi_5s_coverage_sec": row["ofi_5s_coverage_sec"],
                        "spread_atr_ratio": row["spread_atr_ratio"],
                        "trade_count_60s": row["trade_count_60s"],
                        "trade_flow_imbalance_30s": row["trade_flow_imbalance_30s"],
                        "trade_history_coverage_sec": row["trade_history_coverage_sec"],
                        "trade_realized_volatility_60s_pct": row["trade_realized_volatility_60s_pct"],
                        "trade_volume_5s": row["trade_volume_5s"],
                        "trade_volume_baseline_5s": row["trade_volume_baseline_5s"],
                        "commission_pct_per_side": row["commission_pct_per_side"],
                        "slippage_bps": row["slippage_bps"],
                    }
                    completed.append(label)
                    logger.info(
                        "[STRATEGY SHADOW OUTCOME] id=%s ticker=%s side=%s horizon=%ss "
                        "elapsed=%.2fs lag=%.2fs quality=%s result=OK net=%.5f%% gross=%.5f%% "
                        "mid=%.5f%% MFE=%.5f%% MAE=%.5f%% score=%.1f eligible=%s "
                        "regime=%s entry_time_msk=%s hard_blocks=%s trades60=%d flow30=%s spread_ATR=%s",
                        label["candidate_id"], symbol, side, horizon, elapsed,
                        label["label_lag_sec"], label_quality, net_pct, gross_pct, mid_return_pct,
                        row["mfe_executable_pct"], row["mae_executable_pct"],
                        row["score"], row["shadow_eligible"], row["regime"],
                        row["created_at_msk"], ",".join(row.get("hard_blocks", [])) or "-",
                        row["trade_count_60s"],
                        f'{row["trade_flow_imbalance_30s"]:+.3f}' if math.isfinite(row["trade_flow_imbalance_30s"]) else "NA",
                        f'{row["spread_atr_ratio"]:.3f}' if math.isfinite(row["spread_atr_ratio"]) else "NA",
                    )
                elif elapsed > horizon + self.max_label_lag_sec:
                    label = {
                        "candidate_id": row["candidate_id"],
                        **self._signal_label_fields(row),
                        **(self._llm_label_fields(row) if "llm_attribution_state" in row else {}),
                        **self._excursion_label_fields(row),
                        "ticker": symbol,
                        "side": side,
                        "entry_time_utc": row["created_at_utc"],
                        "entry_time_msk": row["created_at_msk"],
                        "entry_hour_msk": row["entry_hour_msk"],
                        "result": "LABEL_LATE" if fresh else "NO_FRESH_BBO",
                        "label_quality": "LABEL_LATE" if fresh else "NO_FRESH_BBO",
                        "horizon_sec": horizon,
                        "elapsed_sec": round(elapsed, 3),
                        "excursion_observation_end_elapsed_sec": round(elapsed, 3),
                        "label_lag_sec": round(max(0.0, elapsed - horizon), 3),
                        "score": row["score"],
                        "strategy_score": row.get("strategy_score"),
                        "strategy_score_min": row.get("strategy_score_min"),
                        "strategy_eligible": row.get("strategy_eligible"),
                        "strategy_variant": row.get("strategy_variant", "UNAVAILABLE"),
                        "strategy_hard_blocks": list(row.get("strategy_hard_blocks") or []),
                        "component_points": dict(row.get("component_points") or {}),
                        "shadow_eligible": row["shadow_eligible"],
                        "regime": row["regime"],
                        "market_regime": row.get("market_regime", "UNKNOWN"),
                        "volatility_regime": row.get("volatility_regime", "UNKNOWN"),
                        "liquidity_regime": row.get("liquidity_regime", "UNKNOWN"),
                        "directional_regime": row.get("directional_regime", "UNKNOWN"),
                        "atr_reference_pct": row.get("atr_reference_pct"),
                        "atr_reference_samples": row.get("atr_reference_samples", 0),
                        "atr_vs_reference_ratio": row.get("atr_vs_reference_ratio"),
                        "minimum_favorable_move_pct": row.get("minimum_favorable_move_pct"),
                        "cost_to_atr_ratio": row.get("cost_to_atr_ratio"),
                        "cost_gate_band": row.get("cost_gate_band", "unavailable"),
                        "cost_gate_limit": row.get("cost_gate_limit"),
                        "spread_gate_band": row.get("spread_gate_band", "unavailable"),
                        "spread_gate_limit": row.get("spread_gate_limit"),
                        "entry_economics": dict(row.get("entry_economics") or {}),
                        "hard_blocks": list(row.get("hard_blocks", [])),
                        "reasons": list(row.get("reasons", [])),
                        "price_change_pct": row["price_change_pct"],
                        "price_vs_vwap_pct": row["price_vs_vwap_pct"],
                        "m1_pattern_confirmed": row["m1_pattern_confirmed"],
                        "m1_pattern": row["m1_pattern"],
                        "m1_pattern_regime": row["m1_pattern_regime"],
                        "m1_pattern_candidate": row["m1_pattern_candidate"],
                        "m1_pattern_quality_score": row["m1_pattern_quality_score"],
                        "m1_pattern_rejection_reason": row["m1_pattern_rejection_reason"],
                        "m1_breakout_retest_confirmed": row["m1_breakout_retest_confirmed"],
                        "m1_signal_gap_atr": row["m1_signal_gap_atr"],
                        "m1_breakout_extension_atr": row["m1_breakout_extension_atr"],
                        "m1_breakout_actual_extension_atr": row["m1_breakout_actual_extension_atr"],
                        "m1_breakout_max_extension_atr": row["m1_breakout_max_extension_atr"],
                        "queue_imbalance": row["queue_imbalance"],
                        "queue_imbalance_5s": row["queue_imbalance_5s"],
                        "queue_imbalance_5s_coverage_sec": row["queue_imbalance_5s_coverage_sec"],
                        "queue_imbalance_5s_samples": row["queue_imbalance_5s_samples"],
                        "queue_imbalance_5s_positive_time_pct": row["queue_imbalance_5s_positive_time_pct"],
                        "ofi_5s": row["ofi_5s"],
                        "ofi_5s_available": row["ofi_5s_available"],
                        "ofi_5s_samples": row["ofi_5s_samples"],
                        "ofi_5s_coverage_sec": row["ofi_5s_coverage_sec"],
                        "spread_atr_ratio": row["spread_atr_ratio"],
                        "trade_count_60s": row["trade_count_60s"],
                        "trade_flow_imbalance_30s": row["trade_flow_imbalance_30s"],
                        "trade_history_coverage_sec": row["trade_history_coverage_sec"],
                        "trade_realized_volatility_60s_pct": row["trade_realized_volatility_60s_pct"],
                        "trade_volume_5s": row["trade_volume_5s"],
                        "trade_volume_baseline_5s": row["trade_volume_baseline_5s"],
                        "bbo_unavailable_reason": (
                            str(quote.get("unavailable_reason") or row.get("last_bbo_unavailable_reason") or "UNKNOWN")
                            if not fresh else "LABEL_LATE"
                        ),
                        "no_fresh_bbo_observations": int(row.get("no_fresh_bbo_observations", 0)),
                        "entry_bid_age_sec": row["entry_bid_age_sec"],
                        "entry_ask_age_sec": row["entry_ask_age_sec"],
                    }
                    completed.append(label)
                    logger.warning(
                        "[STRATEGY SHADOW OUTCOME] id=%s ticker=%s side=%s horizon=%ss "
                        "elapsed=%.2fs quality=%s reason=%s invalid_observations=%d result=%s "
                        "regime=%s score=%.1f entry_time_msk=%s hard_blocks=%s",
                        label["candidate_id"], symbol, side, horizon, elapsed,
                        label["label_quality"], label["bbo_unavailable_reason"],
                        label["no_fresh_bbo_observations"], label["result"], row["regime"],
                        row["score"], row["created_at_msk"],
                        ",".join(row.get("hard_blocks", [])) or "-",
                    )
                else:
                    remaining.append(horizon)
            row["remaining_horizons"] = remaining
            if remaining:
                survivors.append(row)

        if survivors:
            self._pending[symbol] = survivors
            if len(survivors) < self.max_pending_per_ticker:
                self._pending_backlog_warned.discard(symbol)
        else:
            self._pending.pop(symbol, None)
            self._pending_backlog_warned.discard(symbol)
        self.restore_completed_labels(completed)
        return completed

    @staticmethod
    def validated_completed_labels(labels: Any) -> list[dict[str, Any]]:
        """Return valid, batch-deduplicated rows from the persisted outcome journal.

        This is the canonical archive filter used by both tracker restoration
        and consumers that retain the raw completed-label rows.
        """
        if not isinstance(labels, (list, tuple)):
            return []
        accepted: list[dict[str, Any]] = []
        seen: set[tuple[str, int]] = set()
        for label in labels:
            if not isinstance(label, Mapping):
                continue
            if str(label.get("result") or "") not in {"OK", "LABEL_LATE", "NO_FRESH_BBO"}:
                continue
            candidate_id = str(label.get("candidate_id") or "").strip()
            ticker = str(label.get("ticker") or "").strip().upper()
            if not candidate_id or not ticker:
                continue
            if str(label.get("side") or "").upper() not in {"BUY", "SELL"}:
                continue
            horizon = positive_integer(label.get("horizon_sec"))
            if horizon is None or not isinstance(label.get("shadow_eligible"), bool):
                continue
            identity = (candidate_id, horizon)
            if identity in seen:
                continue
            seen.add(identity)
            accepted.append(dict(label))
        return accepted

    def restore_completed_labels(
        self, labels: Any, *, newest_first: bool = False,
    ) -> int:
        """Restore cumulative statistics and bounded completed-label identities.

        newest_first is used when loading the persistent newest-first journal:
        statistics are accumulated in its existing order, while identity retention
        is seeded oldest-to-newest so the most recent replayable rows stay indexed.
        """
        if not isinstance(labels, (list, tuple)):
            return 0
        restored = 0
        accepted_identities: list[tuple[str, int]] = []
        for label in self.validated_completed_labels(labels):
            candidate_id = str(label.get("candidate_id") or "").strip()
            horizon = positive_integer(label.get("horizon_sec"))
            if horizon is None:
                continue
            identity = (candidate_id, horizon)
            if identity in self._completed_label_keys:
                continue
            self._accumulate_completed_label(label)
            restored += 1
            if newest_first:
                accepted_identities.append(identity)
            else:
                self._remember_completed_label(identity)
        if newest_first:
            for identity in reversed(accepted_identities):
                self._remember_completed_label(identity)
        return restored

    def _remember_completed_label(self, identity: tuple[str, int]) -> None:
        """Remember a completed outcome within the persistent journal's replay window."""
        if identity in self._completed_label_keys:
            return
        self._completed_label_keys.add(identity)
        self._completed_label_order.append(identity)
        while len(self._completed_label_order) > self.completed_label_capacity:
            expired = self._completed_label_order.popleft()
            self._completed_label_keys.discard(expired)

    def _accumulate_completed_label(self, label: Mapping[str, Any]) -> None:
        attribution_state = _signal_attribution_state(label)
        self._signal_attribution_counts[attribution_state] += 1
        if attribution_state == "LINKED":
            execution_status = str(label.get("signal_execution_status") or "NOT_REQUESTED").strip().upper()
            if execution_status in self._signal_execution_counts:
                self._signal_execution_counts[execution_status] += 1
            else:
                self._signal_execution_counts["INVALID"] += 1
        eligible = bool(label.get("shadow_eligible"))
        self._accumulate_stats(
            self._label_stats["eligible" if eligible else "ineligible"], label
        )
        side = str(label.get("side") or "UNKNOWN").upper()
        ticker = str(label.get("ticker") or "UNKNOWN").upper()
        regime = str(label.get("regime") or "UNKNOWN")
        score_band = self._score_band(_number(label, "score"))
        horizon = int(_number(label, "horizon_sec"))
        hour_msk = str(label.get("entry_hour_msk") or "UNKNOWN")
        eligibility = "eligible" if eligible else "ineligible"
        raw_strategy_eligibility = label.get("strategy_eligible")
        strategy_eligibility = (
            "eligible" if raw_strategy_eligibility is True
            else "ineligible" if raw_strategy_eligibility is False
            else "unknown"
        )
        strategy_score_value = _number(label, "strategy_score", math.nan)
        strategy_score_band = (
            self._score_band(strategy_score_value)
            if math.isfinite(strategy_score_value) else "unavailable"
        )
        strategy_variant = str(label.get("strategy_variant") or "UNAVAILABLE")

        market_regime = str(label.get("market_regime") or "UNKNOWN")
        volatility_regime = str(label.get("volatility_regime") or "UNKNOWN")
        liquidity_regime = str(label.get("liquidity_regime") or "UNKNOWN")
        directional_regime = str(label.get("directional_regime") or "UNKNOWN")
        cost_gate_band = str(label.get("cost_gate_band") or "unavailable")
        spread_gate_band = str(label.get("spread_gate_band") or "unavailable")
        cost_to_atr = _number(label, "cost_to_atr_ratio", math.nan)
        if not math.isfinite(cost_to_atr) or cost_to_atr < 0.0:
            cost_to_atr_bucket = "unavailable"
        elif cost_to_atr <= 0.25:
            cost_to_atr_bucket = "le_0.25"
        elif cost_to_atr <= 0.50:
            cost_to_atr_bucket = "0.25-0.50"
        elif cost_to_atr <= 1.0:
            cost_to_atr_bucket = "0.50-1.00"
        else:
            cost_to_atr_bucket = "gt_1.00"

        spread_atr = _number(label, "spread_atr_ratio", math.nan)
        if not math.isfinite(spread_atr) or spread_atr < 0.0:
            spread_atr_bucket = "unavailable"
        elif spread_atr <= 0.10:
            spread_atr_bucket = "le_0.10"
        elif spread_atr <= 0.20:
            spread_atr_bucket = "0.10-0.20"
        elif spread_atr <= 0.35:
            spread_atr_bucket = "0.20-0.35"
        elif spread_atr <= 0.50:
            spread_atr_bucket = "0.35-0.50"
        else:
            spread_atr_bucket = "gt_0.50"
        
        m1_pattern = str(label.get("m1_pattern") or "NONE")
        m1_pattern_regime = str(label.get("m1_pattern_regime") or "UNCLASSIFIED")
        m1_pattern_candidate = str(label.get("m1_pattern_candidate") or "NONE")
        m1_pattern_quality = _number(label, "m1_pattern_quality_score", math.nan)
        m1_pattern_quality_bucket = (
            "unavailable" if not math.isfinite(m1_pattern_quality)
            else "lt_40" if m1_pattern_quality < 40.0
            else "40_59" if m1_pattern_quality < 60.0
            else "60_79" if m1_pattern_quality < 80.0
            else "80_100"
        )
        m1_gap = _number(label, "m1_signal_gap_atr", math.nan)
        if not math.isfinite(m1_gap) or m1_gap < 0.0:
            m1_gap_bucket = "unavailable"
        elif m1_gap <= 0.05:
            m1_gap_bucket = "le_0.05"
        elif m1_gap <= 0.10:
            m1_gap_bucket = "0.05-0.10"
        elif m1_gap <= 0.25:
            m1_gap_bucket = "0.10-0.25"
        elif m1_gap <= 0.35:
            m1_gap_bucket = "0.25-0.35"
        else:
            m1_gap_bucket = "gt_0.35"
        
        trade_count = int(max(0.0, _number(label, "trade_count_60s")))
        if trade_count < 10:
            trade_count_bucket = "lt_10"
        elif trade_count < 20:
            trade_count_bucket = "10-19"
        elif trade_count < 50:
            trade_count_bucket = "20-49"
        else:
            trade_count_bucket = "ge_50"
        
        queue_value = _number(label, "queue_imbalance_5s", math.nan)
        if not math.isfinite(queue_value):
            queue_alignment = "unavailable"
        else:
            signed_queue = queue_value if side == "BUY" else -queue_value
            if signed_queue >= 0.25:
                queue_alignment = "strong_aligned"
            elif signed_queue >= 0.10:
                queue_alignment = "aligned"
            elif signed_queue > -0.10:
                queue_alignment = "neutral"
            else:
                queue_alignment = "opposed"

        ofi_value = _number(label, "ofi_5s", math.nan)
        if not bool(label.get("ofi_5s_available", False)) or not math.isfinite(ofi_value):
            ofi_alignment = "unavailable"
        else:
            signed_ofi = ofi_value if side == "BUY" else -ofi_value
            if signed_ofi >= 0.05:
                ofi_alignment = "aligned"
            elif signed_ofi <= -0.05:
                ofi_alignment = "opposed"
            else:
                ofi_alignment = "neutral"

        flow = _number(label, "trade_flow_imbalance_30s", math.nan)
        if not math.isfinite(flow):
            flow_alignment = "unavailable"
        else:
            signed_flow = flow if side == "BUY" else -flow
            if signed_flow >= 0.25:
                flow_alignment = "strong_aligned"
            elif signed_flow >= 0.10:
                flow_alignment = "aligned"
            elif signed_flow > -0.10:
                flow_alignment = "neutral"
            else:
                flow_alignment = "opposed"
        
        segment_keys = (
            f"side={side}",
            f"ticker={ticker}",
            f"regime={regime}",
            f"market_regime={market_regime}",
            f"volatility_regime={volatility_regime}",
            f"liquidity_regime={liquidity_regime}",
            f"directional_regime={directional_regime}",
            f"cost_to_atr_bucket={cost_to_atr_bucket}",
            f"cost_gate_band={cost_gate_band}",
            f"side_cost_gate_band={side}|{cost_gate_band}",
            f"spread_gate_band={spread_gate_band}",
            f"side_spread_gate_band={side}|{spread_gate_band}",
            f"side_market_regime={side}|{market_regime}",
            f"side_cost_to_atr_bucket={side}|{cost_to_atr_bucket}",
            f"score_band={score_band}",
            f"strategy_score_band={strategy_score_band}",
            f"strategy_eligibility={strategy_eligibility}",
            f"strategy_variant={strategy_variant}",
            f"side_strategy_variant={side}|{strategy_variant}",
            f"strategy_variant_id={str(label.get('strategy_variant_id') or f'{side}|{strategy_variant}')}",
            f"strategy_edge_model_version={int(_number(label, 'strategy_edge_model_version', 0.0))}",
            f"horizon_strategy_variant={horizon}s|{strategy_variant}",
            f"horizon_strategy_score_band={horizon}s|{strategy_score_band}",
            *(f"strategy_hard_block={reason}" for reason in label.get("strategy_hard_blocks", [])),
            *(
                key
                for component_points in (
                    label.get("component_points")
                    if isinstance(label.get("component_points"), Mapping) else {},
                )
                for name in _COMPONENT_NAMES
                if math.isfinite(_number(component_points, name, math.nan))
                for key in (
                    f"component={name}|{_component_score_bucket(_number(component_points, name))}",
                    f"horizon_component={horizon}s|{name}|{_component_score_bucket(_number(component_points, name))}",
                )
            ),
            f"horizon={horizon}s",
            f"hour_msk={hour_msk}",
            f"spread_atr_bucket={spread_atr_bucket}",
            f"trade_count_bucket={trade_count_bucket}",
            f"flow_alignment={flow_alignment}",
            f"side_flow_alignment={side}|{flow_alignment}",
            f"queue_alignment_5s={queue_alignment}",
            f"side_queue_alignment_5s={side}|{queue_alignment}",
            f"ofi_alignment_5s={ofi_alignment}",
            f"side_ofi_alignment_5s={side}|{ofi_alignment}",
            f"market_regime_queue_alignment_5s={market_regime}|{side}|{queue_alignment}",
            f"market_regime_flow_alignment_30s={market_regime}|{side}|{flow_alignment}",
            f"market_regime_ofi_alignment_5s={market_regime}|{side}|{ofi_alignment}",
            f"market_regime_signal_confluence={market_regime}|{side}|Q={queue_alignment}|FLOW={flow_alignment}|OFI={ofi_alignment}",
            f"side_regime={side}|{regime}",
            f"side_score_band={side}|{score_band}",
            f"side_spread_atr_bucket={side}|{spread_atr_bucket}",
            f"side_trade_count_bucket={side}|{trade_count_bucket}",
            f"m1_pattern={m1_pattern}",
            f"side_m1_pattern={side}|{m1_pattern}",
            f"m1_pattern_regime={m1_pattern_regime}",
            f"side_m1_pattern_regime={side}|{m1_pattern_regime}",
            f"m1_pattern_candidate={m1_pattern_candidate}",
            f"m1_pattern_quality={m1_pattern_quality_bucket}",
            f"side_m1_pattern_quality={side}|{m1_pattern_quality_bucket}",
            f"m1_pattern_rejection={str(label.get('m1_pattern_rejection_reason') or 'NONE')}",
            f"m1_gap_bucket={m1_gap_bucket}",
            f"side_m1_gap_bucket={side}|{m1_gap_bucket}",
            f"side_eligibility={side}|{eligibility}",
            f"ticker_eligibility={ticker}|{eligibility}",
            f"signal_linked={bool(label.get('signal_linked', False))}",
            f"signal_attribution_state={str(label.get('signal_attribution_state') or 'PENDING')}",
            f"signal_engine={str(label.get('signal_engine_version') or 'UNAVAILABLE')}",
            f"signal_candidate_decision={str(label.get('signal_candidate_decision') or side)}",
            f"signal_decision={str(label.get('signal_decision') or 'UNAVAILABLE')}",
            f"signal_status={str(label.get('signal_status') or 'UNAVAILABLE')}",
            f"signal_verdict_status={str(label.get('signal_verdict_status') or label.get('signal_status') or 'UNAVAILABLE')}",
            f"signal_candidate_vs_final={str(label.get('signal_candidate_decision') or side)}|{str(label.get('signal_decision') or 'UNAVAILABLE')}",
            f"horizon_signal_candidate_decision={horizon}s|{str(label.get('signal_candidate_decision') or side)}",
            f"horizon_signal_candidate_vs_final={horizon}s|{str(label.get('signal_candidate_decision') or side)}|{str(label.get('signal_decision') or 'UNAVAILABLE')}",
            f"signal_reason_code={str(label.get('signal_reason_code') or 'PENDING')}",
            f"signal_execution_status={str(label.get('signal_execution_status') or 'NOT_REQUESTED')}",
            f"signal_score_band={self._score_band(_number(label, 'signal_score', math.nan)) if math.isfinite(_number(label, 'signal_score', math.nan)) else 'unavailable'}",
            f"horizon_signal_decision={horizon}s|{str(label.get('signal_decision') or 'UNAVAILABLE')}",
            f"horizon_signal_status={horizon}s|{str(label.get('signal_status') or 'UNAVAILABLE')}",
            f"horizon_signal_execution={horizon}s|{str(label.get('signal_execution_status') or 'NOT_REQUESTED')}",
            *(f"signal_block={str(reason)[:120]}" for reason in label.get("signal_block_reasons", [])),
            f"llm_linked={bool(label.get('llm_linked', False))}",
            f"llm_attribution_state={str(label.get('llm_attribution_state') or 'UNKNOWN_LEGACY')}",
            f"llm_not_called_reason={str(label.get('llm_not_called_reason') or 'NONE')}",
            f"llm_model_decision={str(label.get('llm_model_decision') or 'NOT_LINKED')}",
            f"llm_final_decision={str(label.get('llm_final_decision') or 'NOT_LINKED')}",
            f"llm_signal_status={str(label.get('llm_signal_status') or 'NOT_LINKED')}",
            f"llm_reason_code={str(label.get('llm_reason_code') or 'NOT_LINKED')}",
            f"llm_execution_status={str(label.get('llm_execution_status') or 'NOT_LINKED')}",
            f"llm_confidence_bucket={self._score_band(_number(label, 'llm_confidence', 0.0)) if label.get('llm_confidence') is not None else 'unavailable'}",
            # Interactions are essential: a confidence band or decision can
            # behave very differently at 60s versus 600s. These bounded keys
            # let the scorecard compare them without mixing horizons.
            f"horizon_llm_model_decision={horizon}s|{str(label.get('llm_model_decision') or 'NOT_LINKED')}",
            f"horizon_llm_final_decision={horizon}s|{str(label.get('llm_final_decision') or 'NOT_LINKED')}",
            f"horizon_llm_confidence={horizon}s|{self._score_band(_number(label, 'llm_confidence', 0.0)) if label.get('llm_confidence') is not None else 'unavailable'}",
            f"horizon_llm_decision_confidence={horizon}s|{str(label.get('llm_model_decision') or 'NOT_LINKED')}|{self._score_band(_number(label, 'llm_confidence', 0.0)) if label.get('llm_confidence') is not None else 'unavailable'}",
            f"horizon_llm_execution={horizon}s|{str(label.get('llm_execution_status') or 'NOT_LINKED')}",
            *(f"hard_block={reason}" for reason in label.get("hard_blocks", [])),
        )
        # Signal decision cohorts are meaningful only when the verdict-to-
        # candidate identity is validated. Keep the attribution-state segment
        # for every row, but exclude unlinked, legacy and malformed rows from
        # decision/score/execution cross-sections.
        signal_segment_prefixes = (
            "signal_linked=", "signal_attribution_state=", "signal_engine=", "signal_candidate_decision=",
            "signal_decision=", "signal_status=", "signal_verdict_status=",
            "signal_candidate_vs_final=", "horizon_signal_candidate_decision=",
            "horizon_signal_candidate_vs_final=", "signal_reason_code=",
            "signal_execution_status=", "signal_score_band=",
            "horizon_signal_decision=", "horizon_signal_status=",
            "horizon_signal_execution=", "signal_block=",
        )
        segment_keys = tuple(
            key for key in segment_keys
            if not key.startswith(signal_segment_prefixes)
        ) + (f"signal_attribution_state={attribution_state}",)
        if attribution_state == "LINKED":
            linked_keys = (
                f"signal_linked=True",
                f"signal_engine={str(label.get('signal_engine_version') or 'UNAVAILABLE')}",
                f"signal_candidate_decision={str(label.get('signal_candidate_decision') or side)}",
                f"signal_decision={str(label.get('signal_decision') or 'UNAVAILABLE')}",
                f"signal_status={str(label.get('signal_status') or 'UNAVAILABLE')}",
                f"signal_verdict_status={str(label.get('signal_verdict_status') or label.get('signal_status') or 'UNAVAILABLE')}",
                f"signal_candidate_vs_final={str(label.get('signal_candidate_decision') or side)}|{str(label.get('signal_decision') or 'UNAVAILABLE')}",
                f"horizon_signal_candidate_decision={horizon}s|{str(label.get('signal_candidate_decision') or side)}",
                f"horizon_signal_candidate_vs_final={horizon}s|{str(label.get('signal_candidate_decision') or side)}|{str(label.get('signal_decision') or 'UNAVAILABLE')}",
                f"signal_reason_code={str(label.get('signal_reason_code') or 'PENDING')}",
                f"signal_execution_status={str(label.get('signal_execution_status') or 'NOT_REQUESTED')}",
                f"signal_score_band={self._score_band(_number(label, 'signal_score', math.nan)) if math.isfinite(_number(label, 'signal_score', math.nan)) else 'unavailable'}",
                f"horizon_signal_decision={horizon}s|{str(label.get('signal_decision') or 'UNAVAILABLE')}",
                f"horizon_signal_status={horizon}s|{str(label.get('signal_status') or 'UNAVAILABLE')}",
                f"horizon_signal_execution={horizon}s|{str(label.get('signal_execution_status') or 'NOT_REQUESTED')}",
                *(f"signal_block={str(reason)[:120]}" for reason in label.get("signal_block_reasons", [])),
            )
            segment_keys += linked_keys
        label_overflowed = False
        for key in segment_keys:
            if key not in self._segment_stats:
                if len(self._segment_stats) >= self.max_segment_groups:
                    label_overflowed = True
                    self._segment_overflow_key_updates += 1
                    continue
                self._segment_stats[key] = self._new_stats_bucket()
            self._accumulate_stats(self._segment_stats[key], label)
        if label_overflowed:
            self._segment_overflow_labels += 1

    def statistics_snapshot(self) -> dict[str, Any]:
        """Cumulative outcomes by eligibility and bounded research cross-sections."""
        def summarize(values: Mapping[str, float | int]) -> dict[str, float | int | str | None]:
            row = dict(values)
            count = int(row["ok"])
            total_labels = int(row.get("labels", 0))
            ok_labels = int(row.get("ok", 0))
            late_labels = int(row.get("late", 0))
            no_fresh_labels = int(row.get("no_fresh_bbo", 0))
            row["ok_rate_pct"] = (
                round(ok_labels / total_labels * 100.0, 2) if total_labels else 0.0
            )
            row["late_rate_pct"] = (
                round(late_labels / total_labels * 100.0, 2) if total_labels else 0.0
            )
            row["no_fresh_bbo_rate_pct"] = (
                round(no_fresh_labels / total_labels * 100.0, 2) if total_labels else 0.0
            )
            row["positive_rate_pct"] = (
                round(int(row["positive"]) / count * 100.0, 2) if count else 0.0
            )
            loss_sum = float(row.get("net_negative_sum_pct", 0.0))
            profit_sum = float(row.get("net_positive_sum_pct", 0.0))
            row["profit_factor"] = round(profit_sum / loss_sum, 4) if loss_sum > 0.0 else None
            positive_count = int(row.get("positive", 0))
            negative_count = int(row.get("negative", 0))
            row["average_win_pct"] = (
                round(profit_sum / positive_count, 6) if positive_count else 0.0
            )
            row["average_loss_pct"] = (
                round(loss_sum / negative_count, 6) if negative_count else 0.0
            )
            row["sample_quality"] = (
                "INSUFFICIENT_LT_30" if count < 30 else
                "PRELIMINARY_30_99" if count < 100 else
                "DEVELOPING_100_299" if count < 300 else
                "LARGE_300_PLUS"
            )
            for metric, total in (
                ("average_net_return_pct", "net_sum_pct"),
                ("average_gross_return_pct", "gross_sum_pct"),
                ("average_mfe_pct", "mfe_sum_pct"),
                ("average_mae_pct", "mae_sum_pct"),
                ("average_time_to_mfe_sec", "mfe_time_sum_sec"),
                ("average_time_to_mae_sec", "mae_time_sum_sec"),
                ("average_bbo_observation_span_sec", "bbo_observation_span_sum_sec"),
            ):
                row[metric] = round(float(row[total]) / count, 3 if metric.endswith("_sec") else 6) if count else 0.0
            row["average_valid_bbo_observations"] = (
                round(int(row["valid_bbo_observations_sum"]) / count, 2) if count else 0.0
            )
            return row

        snapshot: dict[str, Any] = {
            name: summarize(values) for name, values in self._label_stats.items()
        }
        snapshot["segments"] = {
            key: summarize(values) for key, values in self._segment_stats.items()
        }
        # Expose the primary horizons directly for compact diagnostic comparisons.
        snapshot["by_horizon"] = {
            key.split("=", 1)[1]: summarize(values)
            for key, values in self._segment_stats.items()
            if key.startswith("horizon=")
        }
        pending_by_ticker = {
            ticker: len(rows)
            for ticker, rows in sorted(self._pending.items())
            if rows
        }
        snapshot["segment_capacity"] = {
            "groups_retained": len(self._segment_stats),
            "groups_limit": self.max_segment_groups,
            "capacity_utilization_pct": round(
                len(self._segment_stats) / self.max_segment_groups * 100.0, 2
            ) if self.max_segment_groups > 0 else 0.0,
            "labels_with_omitted_segments": self._segment_overflow_labels,
            "omitted_segment_key_updates": self._segment_overflow_key_updates,
        }
        snapshot["signal_attribution"] = {
            "states": dict(self._signal_attribution_counts),
            "total_labels": sum(self._signal_attribution_counts.values()),
            "linked_execution_statuses": dict(self._signal_execution_counts),
        }
        snapshot["operational"] = {
            "pending_candidates": sum(pending_by_ticker.values()),
            "pending_tickers": len(pending_by_ticker),
            "pending_by_ticker": pending_by_ticker,
            "completed_label_identities_retained": len(self._completed_label_keys),
            "completed_label_identity_capacity": self.completed_label_capacity,
        }
        commission_pct, slippage_bps = _cost_settings()
        costs_configured = commission_pct > 0.0 and slippage_bps > 0.0
        snapshot["cost_model"] = {
            "commission_pct_per_side": commission_pct,
            "slippage_bps": slippage_bps,
            "status": "CONFIGURED" if costs_configured else "INCOMPLETE",
            "note": (
                "Both costs are configured; verify commission against the active Finam tariff."
                if costs_configured else
                "Net returns are not fully calibrated: configure the actual Finam commission and a justified additional-slippage assumption."
            ),
        }
        return snapshot

    def pending_count(self, ticker: str | None = None) -> int:
        if ticker is None:
            return sum(len(rows) for rows in self._pending.values())
        symbol = str(ticker or "").strip().upper().split("@")[0]
        return len(self._pending.get(symbol, []))
