"""Deterministic policy for bounded Finam market-data subscriptions."""
from __future__ import annotations

from collections.abc import Iterable, Mapping


def _normalize_symbols(tickers: Iterable[object], limit: int | None = None) -> list[str]:
    normalized: list[str] = []
    seen: set[str] = set()
    for raw_ticker in tickers:
        ticker = str(raw_ticker or "").strip().upper().split("@", 1)[0]
        if not ticker or ticker in seen:
            continue
        seen.add(ticker)
        normalized.append(f"{ticker}@MISX")
        if limit is not None and len(normalized) >= max(0, int(limit)):
            break
    return normalized


def build_finam_subscription_targets(
    selected_tickers: Iterable[object],
    position_tickers: Iterable[object],
    *,
    order_book_limit: int,
    trade_subscription_top_n: int,
) -> tuple[list[str], set[str], set[str], set[str]]:
    """Build Active and open-position targets without subscribing Reserve symbols."""
    active = _normalize_symbols(selected_tickers, order_book_limit)
    positions = set(_normalize_symbols(position_tickers))
    order_book_wanted = set(active) | positions
    trade_wanted = set(active[:max(0, int(trade_subscription_top_n))]) | positions
    return active, positions, order_book_wanted, trade_wanted


def retain_finam_subscriptions(
    subscribed: set[str],
    desired: set[str],
    subscribed_since: Mapping[str, float],
    *,
    now: float,
    min_hold_sec: float,
    max_overbook: int,
) -> set[str]:
    """Retain the newest obsolete subscriptions within hold-time and overbook bounds."""
    obsolete = subscribed - desired
    protected = {
        symbol for symbol in obsolete
        if now - float(subscribed_since.get(symbol, 0.0)) < max(0.0, float(min_hold_sec))
    }
    limit = max(0, int(max_overbook))
    if len(protected) > limit:
        protected = set(sorted(
            protected,
            key=lambda item: float(subscribed_since.get(item, 0.0)),
            reverse=True,
        )[:limit])
    return set(desired) | protected
