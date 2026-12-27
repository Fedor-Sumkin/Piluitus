"""High-confidence volume exception for closed-M1 EMA pullback entries.

The exception is deliberately narrower than a generic volume relaxation:
it requires a fresh, high-quality same-side pullback, a sufficiently covered
aggressor sample, and persistent same-side queue support. Range breakouts keep
the standard relative-volume requirement.
"""
from __future__ import annotations

import math
import time

from config import get_parameterfrom collections.abc import Mapping
from typing import Any


def _number(metrics: Mapping[str, Any], key: str, default: float = math.nan) -> float:
    value = metrics.get(key)
    if isinstance(value, bool):
        return float(value)
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return number if math.isfinite(number) else default


def _setting(name: str, default: float, *, minimum: float, maximum: float) -> float:
    try:
        value = float(get_parameter(name.removeprefix("PILUITUS_"), default))
    except (TypeError, ValueError, OverflowError):
        return default
    if not math.isfinite(value):
        return default
    return min(maximum, max(minimum, value))


def validate_m1_pullback_volume_override(
    direction: object,
    metrics: Mapping[str, Any] | None,
) -> tuple[bool, str]:
    """Validate the exceptional lower-volume path; no missing data is imputed."""
    side = str(direction or "").strip().upper()
    if side not in {"BUY", "SELL"} or not isinstance(metrics, Mapping):
        return False, "INVALID_SIDE_OR_METRICS"
    enabled = str(get_parameter("M1_PULLBACK_VOLUME_OVERRIDE_ENABLED", True)).lower().strip().lower()
    if enabled in {"0", "false", "no", "off", "disabled"}:
        return False, "OVERRIDE_DISABLED"

    pattern_name = str(metrics.get("bar_pattern_name") or "").strip().upper()
    expected_name = f"M1_EMA_PULLBACK_{side}"
    expected_flag = "bar_pullback_buy" if side == "BUY" else "bar_pullback_sell"
    expected_code = 1.0 if side == "BUY" else -1.0
    if (
        pattern_name != expected_name
        or _number(metrics, "bar_pattern_confirmed", 0.0) < 0.5
        or _number(metrics, expected_flag, 0.0) < 0.5
        or _number(metrics, "bar_pattern_direction_code", 0.0) * expected_code < 0.5
    ):
        return False, "FRESH_MATCHING_EMA_PULLBACK_REQUIRED"

    signal_at = _number(metrics, "_bar_pattern_signal_at_monotonic")
    if not math.isfinite(signal_at) or signal_at <= 0.0:
        return False, "M1_PATTERN_TIMESTAMP_UNAVAILABLE"
    try:
        max_pattern_age = max(2.0, float(str(get_parameter("PATTERN_SIGNAL_MAX_AGE_SEC", 15.0))))
    except (TypeError, ValueError, OverflowError):
        max_pattern_age = 15.0
    signal_age = time.monotonic() - signal_at
    if signal_age < -0.25 or signal_age > max_pattern_age:
        return False, "M1_PATTERN_STALE"

    quality = _number(metrics, "bar_pattern_quality_score", 0.0)
    minimum_quality = _setting(
        "PILUITUS_M1_PULLBACK_MIN_PATTERN_QUALITY", 70.0, minimum=60.0, maximum=100.0
    )
    if quality < minimum_quality:
        return False, "M1_PULLBACK_QUALITY_TOO_LOW"

    volume_spike = _number(metrics, "volume_spike", 0.0)
    minimum_volume = _setting(
        "PILUITUS_M1_PULLBACK_MIN_VOLUME_SPIKE", 1.0, minimum=0.75, maximum=1.49
    )
    if volume_spike < minimum_volume:
        return False, "VOLUME_BELOW_PULLBACK_FLOOR"

    if _number(metrics, "trade_data_ready", 0.0) < 0.5:
        return False, "TRADE_DATA_NOT_READY"
    trade_age = _number(metrics, "trade_metrics_age_sec")
    if not math.isfinite(trade_age) or trade_age < 0.0 or trade_age > 5.0:
        return False, "TRADE_DATA_STALE"
    history_coverage = _number(metrics, "trade_history_coverage_sec", 0.0)
    if history_coverage < 60.0:
        return False, "TRADE_HISTORY_NOT_WARMED"
    baseline_buckets = _number(metrics, "trade_baseline_bucket_count", 0.0)
    minimum_buckets = max(4.0, _number(metrics, "trade_baseline_min_bucket_count", 4.0))
    if baseline_buckets < minimum_buckets:
        return False, "VOLUME_BASELINE_NOT_COVERED"

    flow_ready = _number(metrics, "trade_flow_ready", 0.0)
    if flow_ready < 0.5:
        return False, "AGGRESSOR_FLOW_NOT_READY"
    flow_count = _number(metrics, "trade_flow_known_trade_count_30s", 0.0)
    try:
        configured_count = int(float(str(get_parameter("PAPER_MIN_KNOWN_TRADES_30S", 10))))
    except (TypeError, ValueError, OverflowError):
        configured_count = 10
    provider_count = _number(metrics, "trade_flow_min_known_trades_30s", 3.0)
    required_count = max(3, configured_count, int(max(1.0, provider_count)))
    if not math.isfinite(flow_count) or flow_count < required_count:
        return False, "AGGRESSOR_SAMPLE_TOO_SMALL"
    flow_share = _number(metrics, "trade_flow_known_volume_share_30s")
    provider_share = _number(metrics, "trade_flow_min_known_volume_share", 0.50)
    required_share = min(1.0, max(0.50, provider_share))
    if not math.isfinite(flow_share) or flow_share < required_share:
        return False, "AGGRESSOR_SIDE_COVERAGE_TOO_LOW"

    flow = _number(metrics, "trade_flow_imbalance_30s")
    minimum_flow = _setting(
        "PILUITUS_M1_PULLBACK_MIN_FLOW_IMBALANCE", 0.20, minimum=0.10, maximum=0.75
    )
    signed_flow = flow if side == "BUY" else -flow
    if not math.isfinite(signed_flow) or signed_flow < minimum_flow:
        return False, "AGGRESSOR_FLOW_NOT_ALIGNED"

    if (
        _number(metrics, "order_book_valid", 0.0) < 0.5
        or _number(metrics, "queue_imbalance_available", 0.0) < 0.5
        or _number(metrics, "queue_imbalance_5s_available", 0.0) < 0.5
    ):
        return False, "QUEUE_DATA_NOT_READY"
    queue_age = _number(metrics, "queue_imbalance_5s_age_sec")
    max_queue_age = min(2.0, max(0.25, _number(metrics, "bbo_max_age_sec", 2.0)))
    if not math.isfinite(queue_age) or queue_age < 0.0 or queue_age > max_queue_age:
        return False, "QUEUE_DATA_STALE"
    queue_coverage = _number(metrics, "queue_imbalance_5s_coverage_sec", 0.0)
    queue_samples = _number(metrics, "queue_imbalance_5s_samples", 0.0)
    if queue_coverage < 3.0 or queue_samples < 5.0:
        return False, "QUEUE_HISTORY_NOT_COVERED"
    queue = _number(metrics, "queue_imbalance_5s")
    minimum_queue = _setting(
        "PILUITUS_M1_PULLBACK_MIN_QUEUE_IMBALANCE", 0.10, minimum=0.05, maximum=0.75
    )
    signed_queue = queue if side == "BUY" else -queue
    if not math.isfinite(signed_queue) or signed_queue < minimum_queue:
        return False, "QUEUE_NOT_ALIGNED"

    return True, (
        f"M1_PULLBACK_CONFLUENCE volume={volume_spike:.2f}x quality={quality:.1f} "
        f"flow={signed_flow:.3f} queue={signed_queue:.3f}"
    )
