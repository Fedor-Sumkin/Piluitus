"""Deterministic timing policy for stock signal candidate processing.

Candidate timing is supplied exclusively from the canonical TOML-backed settings.
"""
from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from strategy.numeric_metrics import finite_value


def _positive_float(value: Any, default: float, minimum: float) -> float:
    return max(minimum, finite_value(value, default))


def resolve_signal_candidate_timing(
    parameters: Mapping[str, Any] | None = None,
) -> tuple[float, float]:
    """Return (cooldown_seconds, ttl_seconds) from canonical settings keys."""
    source = parameters or {}
    cooldown = source.get("SIGNAL_CANDIDATE_COOLDOWN_SEC", 8.0)
    ttl = source.get("SIGNAL_CANDIDATE_TTL_SEC", 5.0)
    return (
        _positive_float(cooldown, 8.0, 0.5),
        _positive_float(ttl, 5.0, 1.0),
    )
