from __future__ import annotations

from typing import Any


def normalize_quote_event(event: Any) -> dict[str, Any]:
    """Normalize a QUOTES event while preserving provider-presence semantics.

    Instrument trades and order-book deltas are routed before this function.
    This helper deliberately performs no validation or market-state mutation;
    callers retain responsibility for rejecting unusable prices and volumes.
    """
    if isinstance(event, dict):
        ticker = event.get("security_code") or event.get("ticker", "SBER")
        price = float(event.get("price", 0.0) or 0.0)
        volume = float(event.get("volume", 0.0) or 0.0)
        bid = float(event.get("bid", 0.0) or 0.0)
        ask = float(event.get("ask", 0.0) or 0.0)
        bid_size = float(event.get("bid_size", event.get("bidSize", 0.0)) or 0.0)
        ask_size = float(event.get("ask_size", event.get("askSize", 0.0)) or 0.0)
        bid_present = bool(event.get("bid_present", bid > 0.0))
        ask_present = bool(event.get("ask_present", ask > 0.0))
        bid_size_present = bool(event.get("bid_size_present", bid_size > 0.0))
        ask_size_present = bool(event.get("ask_size_present", ask_size > 0.0))
        day_volume = float(event.get("day_volume", 0.0) or 0.0)
        supplied_metrics = event.get("metrics", {})
        event_timestamp = event.get("timestamp") or event.get("datetime") or event.get("time")
        received_monotonic = event.get("received_monotonic")
    else:
        ticker = getattr(event, "security_code", getattr(event, "ticker", "SBER"))
        price = float(getattr(event, "price", 0.0) or 0.0)
        volume = float(getattr(event, "volume", 0.0) or 0.0)
        bid = float(getattr(event, "bid", 0.0) or 0.0)
        ask = float(getattr(event, "ask", 0.0) or 0.0)
        bid_size = float(getattr(event, "bid_size", getattr(event, "bidSize", 0.0)) or 0.0)
        ask_size = float(getattr(event, "ask_size", getattr(event, "askSize", 0.0)) or 0.0)
        bid_present = bool(getattr(event, "bid_present", bid > 0.0))
        ask_present = bool(getattr(event, "ask_present", ask > 0.0))
        bid_size_present = bool(getattr(event, "bid_size_present", bid_size > 0.0))
        ask_size_present = bool(getattr(event, "ask_size_present", ask_size > 0.0))
        day_volume = float(getattr(event, "day_volume", 0.0) or 0.0)
        supplied_metrics = getattr(event, "metrics", {})
        event_timestamp = (
            getattr(event, "timestamp", None)
            or getattr(event, "datetime", None)
            or getattr(event, "time", None)
        )
        received_monotonic = getattr(event, "received_monotonic", None)

    return {
        "ticker": str(ticker or "").strip().upper().split("@")[0],
        "price": price,
        "volume": volume,
        "bid": bid,
        "ask": ask,
        "bid_size": bid_size,
        "ask_size": ask_size,
        "bid_present": bid_present,
        "ask_present": ask_present,
        "bid_size_present": bid_size_present,
        "ask_size_present": ask_size_present,
        "day_volume": day_volume,
        "supplied_metrics": supplied_metrics,
        "event_timestamp": event_timestamp,
        "received_monotonic": received_monotonic,
    }
