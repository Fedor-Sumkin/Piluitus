"""Pure market-data integrity and freshness policy for shadow qualification."""
from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any


def _number(metrics: Mapping[str, Any], key: str, default: float = 0.0) -> float:
    value = metrics.get(key, default)
    if isinstance(value, bool):
        return float(value)
    if not isinstance(value, (int, float, str)):
        return default
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return number if math.isfinite(number) else default


def assess_market_data_readiness(
    metrics: Mapping[str, Any],
    *,
    minimum_atr_periods: int = 5,
) -> dict[str, Any]:
    """Return unchanged shadow hard-block codes and normalized readiness facts.

    This policy is diagnostic/shadow-only. It does not authorize or route orders.
    Thresholds intentionally match the legacy evaluator exactly.
    """
    hard_blocks: list[str] = []
    if _number(metrics, "bid_ask_available") < 0.5 or _number(metrics, "spread_available") < 0.5:
        hard_blocks.append("bbo_unavailable")
    if _number(metrics, "order_book_valid") < 0.5:
        hard_blocks.append("order_book_not_confirmed")

    spread_value = _number(metrics, "spread_pct", math.nan)
    if not math.isfinite(spread_value) or spread_value < 0.0:
        hard_blocks.append("spread_unavailable_or_invalid")
    elif spread_value > 0.50:
        hard_blocks.append("spread_above_0.50_pct")

    bid = _number(metrics, "bid", math.nan)
    ask = _number(metrics, "ask", math.nan)
    if not math.isfinite(bid) or not math.isfinite(ask) or bid <= 0.0 or ask <= 0.0 or ask < bid:
        hard_blocks.append("bbo_prices_invalid")

    atr = _number(metrics, "bar_atr")
    atr_periods = int(max(0.0, _number(metrics, "bar_atr_periods")))
    if atr <= 0.0 or atr_periods < minimum_atr_periods:
        hard_blocks.append("atr_not_ready")

    max_age = min(5.0, max(0.25, _number(metrics, "bbo_max_age_sec", 2.0)))
    bid_age = _number(metrics, "bid_quote_age_sec", math.inf)
    ask_age = _number(metrics, "ask_quote_age_sec", math.inf)
    if bid_age < 0.0 or ask_age < 0.0 or bid_age > max_age or ask_age > max_age:
        hard_blocks.append("bbo_stale")

    queue_available = (
        _number(metrics, "queue_imbalance_5s_available") >= 0.5
        and _number(metrics, "queue_imbalance_available") >= 0.5
        and _number(metrics, "order_book_valid") >= 0.5
    )
    queue_age = _number(metrics, "queue_imbalance_5s_age_sec", math.inf)
    queue_imbalance = _number(metrics, "queue_imbalance_5s", math.nan)
    queue_coverage = _number(metrics, "queue_imbalance_5s_coverage_sec")
    queue_samples = int(max(0.0, _number(metrics, "queue_imbalance_5s_samples")))
    flow_age = _number(metrics, "trade_metrics_age_sec", math.inf)
    flow_ready = _number(metrics, "trade_data_ready") >= 0.5 and 0.0 <= flow_age <= 5.0
    flow_imbalance = _number(metrics, "trade_flow_imbalance_30s", math.nan)
    queue_history_ready = bool(
        queue_available and math.isfinite(queue_imbalance)
        and 0.0 <= queue_age <= max_age
        and queue_coverage >= 3.0 and queue_samples >= 5
    )
    return {
        "hard_blocks": hard_blocks,
        "max_age": max_age,
        "bid_age": bid_age,
        "ask_age": ask_age,
        "queue_available": queue_available,
        "queue_age": queue_age,
        "queue_imbalance": queue_imbalance,
        "queue_coverage": queue_coverage,
        "queue_samples": queue_samples,
        "flow_age": flow_age,
        "flow_ready": flow_ready,
        "flow_imbalance": flow_imbalance,
        "queue_history_ready": queue_history_ready,
    }
