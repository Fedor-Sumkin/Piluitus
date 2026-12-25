"""Admission checks for queued stock candidates against the live Screener cohort."""
from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def _normalize_ticker(value: Any) -> str:
    """Normalize provider-qualified and plain ticker symbols consistently."""
    return str(value or "").strip().upper().split("@", 1)[0].strip()


def validate_queued_candidate_cohort(
    ticker: Any,
    funnel_status: Mapping[str, Any] | None,
) -> dict[str, Any]:
    """Fail closed when a queued candidate no longer belongs to the Active cohort.

    The cohort is checked at dequeue time, not only when the event is queued.
    A temporary coverage dip does not invalidate retained Active members:
    readiness is intentionally not used as a substitute for cohort membership.
    """
    symbol = _normalize_ticker(ticker)
    if not symbol:
        return {
            "eligible": False,
            "reason": "CANDIDATE_TICKER_MISSING",
            "ticker": "",
            "active_count": 0,
        }
    if not isinstance(funnel_status, Mapping):
        return {
            "eligible": False,
            "reason": "FUNNEL_STATUS_UNAVAILABLE",
            "ticker": symbol,
            "active_count": 0,
        }

    raw_active = funnel_status.get(
        "active_tickers", funnel_status.get("selected_tickers")
    )
    if not isinstance(raw_active, (list, tuple, set)):
        return {
            "eligible": False,
            "reason": "ACTIVE_COHORT_UNAVAILABLE",
            "ticker": symbol,
            "active_count": 0,
        }

    active = {
        normalized
        for item in raw_active
        if (normalized := _normalize_ticker(item))
    }
    eligible = symbol in active
    return {
        "eligible": eligible,
        "reason": "ACTIVE_COHORT_MEMBER" if eligible else "CANDIDATE_NOT_ACTIVE",
        "ticker": symbol,
        "active_count": len(active),
    }

def read_and_validate_queued_candidate_cohort(
    ticker: Any,
    get_funnel_status: Any,
) -> dict[str, Any]:
    """Read the live cohort safely; provider/status faults fail closed."""
    if not callable(get_funnel_status):
        return validate_queued_candidate_cohort(ticker, None)
    try:
        status = get_funnel_status()
    except Exception:
        status = None
    return validate_queued_candidate_cohort(ticker, status)

