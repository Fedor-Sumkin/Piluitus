"""Point-in-time microstructure diagnostics for deterministic stock signals."""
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


def build_microstructure_diagnostics(
    *,
    side: str,
    metrics: Mapping[str, Any],
    queue_available: bool,
    queue_imbalance: float,
    queue_coverage: float,
    flow_ready: bool,
    flow_imbalance: float,
    spread_atr_ratio: float,
) -> dict[str, Any]:
    """Build display/research diagnostics without affecting score or eligibility.

    OFI is descriptive only: this payload does not add score points or create
    qualification blocks. Unavailable measurements remain explicitly null.
    """
    normalized_side = str(side or "").strip().upper()
    ofi_available = _number(metrics, "ofi_5s_available") >= 0.5
    ofi_value = _number(metrics, "ofi_5s")
    signed_ofi = ofi_value if normalized_side == "BUY" else -ofi_value
    if not ofi_available:
        ofi_alignment = "NEUTRAL_OR_UNAVAILABLE"
    elif signed_ofi > 0.0:
        ofi_alignment = "SUPPORTS"
    elif signed_ofi < 0.0:
        ofi_alignment = "OPPOSES"
    else:
        ofi_alignment = "NEUTRAL_OR_UNAVAILABLE"

    return {
        "queue_imbalance": (
            round(_number(metrics, "queue_imbalance"), 4)
            if _number(metrics, "queue_imbalance_available") >= 0.5 else None
        ),
        "queue_imbalance_5s": round(queue_imbalance, 4) if queue_available else None,
        "queue_imbalance_5s_coverage_sec": round(queue_coverage, 3),
        "trade_flow_imbalance_30s": (
            round(flow_imbalance, 4) if flow_ready and math.isfinite(flow_imbalance) else None
        ),
        "ofi_5s": round(ofi_value, 6) if ofi_available else None,
        "ofi_5s_available": _number(metrics, "ofi_5s_available"),
        "ofi_5s_samples": int(max(0.0, _number(metrics, "ofi_5s_samples"))),
        "ofi_5s_coverage_sec": round(_number(metrics, "ofi_5s_coverage_sec"), 3),
        "ofi_directional_alignment": ofi_alignment,
        "spread_atr_ratio": (
            round(spread_atr_ratio, 4) if math.isfinite(spread_atr_ratio) else None
        ),
    }
