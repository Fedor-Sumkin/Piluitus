"""Deterministic timing policy for stock signal candidate processing.

The legacy AI-prefixed environment variables remain supported as fallbacks so
existing deployments do not change behavior during the terminology migration.
"""
from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from strategy.numeric_metrics import finite_value


def _positive_float(value: Any, default: float, minimum: float) -> float:
    return max(minimum, finite_value(value, default))


def resolve_signal_candidate_timing(
    environ: Mapping[str, Any] | None = None,
) -> tuple[float, float]:
    """Return (cooldown_seconds, ttl_seconds) using canonical then legacy keys."""
    source = environ or {}
    cooldown = source.get(
        "PILUITUS_SIGNAL_CANDIDATE_COOLDOWN_SEC",
        source.get("PILUITUS_AI_CANDIDATE_COOLDOWN_SEC", "8.0"),
    )
    ttl = source.get(
        "PILUITUS_SIGNAL_CANDIDATE_TTL_SEC",
        source.get("PILUITUS_AI_CANDIDATE_TTL_SEC", "5.0"),
    )
    return (
        _positive_float(cooldown, 8.0, 0.5),
        _positive_float(ttl, 5.0, 1.0),
    )
