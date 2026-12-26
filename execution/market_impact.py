"""Deterministic order-book depth and market-impact audit helpers.

Prices and displayed sizes must use the same units as the requested quantity.
This module is diagnostic only and does not submit or modify orders.
"""
from __future__ import annotations

import math
from collections.abc import Iterable, Mapping
from typing import Any


def estimate_book_execution(
    levels: Iterable[object],
    *,
    transaction_side: str,
    quantity: float,
    best_bid: float | None = None,
    best_ask: float | None = None,
) -> dict[str, Any]:
    """Sweep visible depth and estimate VWAP/shortfall for a marketable order.

    BUY consumes asks from lowest to highest; SELL consumes bids from highest
    to lowest. A partial book never produces a fabricated full-quantity VWAP.
    """
    side = str(transaction_side or "").strip().upper()
    try:
        requested = float(quantity)
    except (TypeError, ValueError, OverflowError):
        requested = math.nan
    if side not in {"BUY", "SELL"}:
        return {"status": "INVALID_INPUT", "reason": "TRANSACTION_SIDE_INVALID"}
    if not math.isfinite(requested) or requested <= 0.0:
        return {"status": "INVALID_INPUT", "reason": "QUANTITY_INVALID"}

    parsed: list[tuple[float, float]] = []
    rejected_levels = 0
    for level in levels:
        if isinstance(level, Mapping):
            raw_price = level.get("price")
            raw_size = level.get("size", level.get("quantity"))
        elif isinstance(level, (list, tuple)) and len(level) >= 2:
            raw_price, raw_size = level[0], level[1]
        else:
            rejected_levels += 1
            continue
        if isinstance(raw_price, bool) or isinstance(raw_size, bool):
            rejected_levels += 1
            continue
        try:
            price, size = float(raw_price), float(raw_size)
        except (TypeError, ValueError, OverflowError):
            rejected_levels += 1
            continue
        if not math.isfinite(price) or not math.isfinite(size) or price <= 0.0 or size <= 0.0:
            rejected_levels += 1
            continue
        parsed.append((price, size))

    if best_bid is not None or best_ask is not None:
        try:
            bid = float(best_bid) if best_bid is not None else None
            ask = float(best_ask) if best_ask is not None else None
        except (TypeError, ValueError, OverflowError):
            return {"status": "INVALID_BOOK", "reason": "BBO_INVALID"}
        if (
            (bid is not None and (not math.isfinite(bid) or bid <= 0.0))
            or (ask is not None and (not math.isfinite(ask) or ask <= 0.0))
            or (bid is not None and ask is not None and ask < bid)
        ):
            return {"status": "INVALID_BOOK", "reason": "BBO_CROSSED_OR_INVALID"}

    if not parsed:
        return {
            "status": "INSUFFICIENT_DEPTH", "reason": "NO_VALID_LEVELS",
            "requested_quantity": requested, "filled_quantity": 0.0,
            "unfilled_quantity": requested, "rejected_level_count": rejected_levels,
        }

    parsed.sort(key=lambda item: item[0], reverse=(side == "SELL"))
    best_price = parsed[0][0]
    remaining = requested
    notional = 0.0
    filled = 0.0
    consumed: list[dict[str, float]] = []
    for price, available in parsed:
        take = min(remaining, available)
        if take <= 0.0:
            break
        notional += take * price
        filled += take
        remaining -= take
        consumed.append({"price": price, "quantity": take})
        if remaining <= 1e-12:
            break

    if remaining > 1e-9:
        return {
            "status": "INSUFFICIENT_DEPTH", "reason": "VISIBLE_BOOK_CANNOT_FILL_REQUEST",
            "requested_quantity": requested, "filled_quantity": filled,
            "unfilled_quantity": remaining, "available_quantity": filled,
            "best_executable_price": best_price, "consumed_levels": consumed,
            "rejected_level_count": rejected_levels,
        }

    vwap = notional / requested
    shortfall = (vwap - best_price) if side == "BUY" else (best_price - vwap)
    impact_bps = max(0.0, shortfall / best_price * 10_000.0)
    return {
        "status": "ESTIMATED",
        "requested_quantity": requested,
        "filled_quantity": requested,
        "unfilled_quantity": 0.0,
        "best_executable_price": best_price,
        "estimated_vwap": vwap,
        "estimated_notional": notional,
        "estimated_market_impact_rub_per_share": shortfall,
        "estimated_market_impact_bps": impact_bps,
        "consumed_levels": consumed,
        "rejected_level_count": rejected_levels,
        "note": "Estimate uses visible snapshot depth only; it is not a fill guarantee.",
    }
