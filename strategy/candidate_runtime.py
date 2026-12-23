"""Lifecycle boundary for queued stock candidates.

Deduplication and market-evidence TTL are kept together so all queue producers
and workers apply the same reservation and expiry semantics.
"""
from __future__ import annotations

from typing import Any, Mapping

from strategy.candidate_dedup import CandidateDeduplicator, candidate_is_expired


class CandidateRuntime:
    """Own candidate reservations, cooldown fingerprints, and queue TTL checks."""

    def __init__(self, cooldown_sec: float = 8.0) -> None:
        self._deduplicator = CandidateDeduplicator(cooldown_sec)

    def reserve(
        self,
        ticker: str,
        direction: str = "NONE",
        metrics: Mapping[str, Any] | None = None,
    ) -> bool:
        pattern = str((metrics or {}).get("bar_pattern_name") or "FLOW")
        if isinstance(metrics, Mapping):
            # A closed M1 candle is one signal; a later candle gets a new
            # fingerprint even when its pattern name is unchanged.
            try:
                signal_at = float(metrics.get("_bar_pattern_signal_at_monotonic"))
            except (TypeError, ValueError, OverflowError):
                signal_at = 0.0
            if signal_at > 0.0:
                pattern = f"{pattern}:{signal_at:.3f}"
        return self._deduplicator.reserve(ticker, direction, pattern)

    def release(self, ticker: str) -> None:
        self._deduplicator.release(ticker)

    def clear(self) -> None:
        self._deduplicator.clear()

    @staticmethod
    def is_expired(
        created_monotonic: object,
        *,
        now: float | None = None,
        ttl_sec: float = 5.0,
    ) -> bool:
        return candidate_is_expired(
            created_monotonic, now=now, ttl_sec=ttl_sec
        )
