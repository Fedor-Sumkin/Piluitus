"""Pure payload builder for candidates blocked by the global risk manager."""
from __future__ import annotations

from typing import Any


def build_risk_block_signal_verdict(
    *,
    verdict_id: str,
    timestamp: str,
    timestamp_iso: str,
    ticker: str,
    price: Any,
    candidate_direction: str,
    reason: str,
    tactic_opinion: str,
    critic_opinion: str,
) -> dict[str, Any]:
    """Build a HOLD verdict without invoking signal evaluation or execution."""
    candidate = str(candidate_direction or "HOLD").strip().upper()
    return {
        "verdict_id": str(verdict_id),
        "timestamp": str(timestamp),
        "timestamp_iso": str(timestamp_iso),
        "ticker": str(ticker or "UNKNOWN").strip().upper(),
        "price": price,
        "decision": "HOLD",
        "candidate_decision": candidate,
        "confidence": None,
        "decision_source": "RISK_MANAGER",
        "signal_status": "BLOCKED" if candidate in {"BUY", "SELL"} else "NO_ENTRY",
        "signal_reason": str(reason),
        "execution_status": "NOT_REQUESTED",
        "execution_message": "Не запрашивалось: торговля остановлена RiskManager.",
        "tactic_opinion": str(tactic_opinion),
        "critic_opinion": str(critic_opinion),
    }
