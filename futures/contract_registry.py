"""Validated futures contract registry and fail-closed PAPER readiness checks."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from threading import RLock
from typing import Iterable

from futures.contracts import FuturesContractSpec
from futures.order_flow import OrderBookState


@dataclass(frozen=True, slots=True)
class FuturesContractReadiness:
    symbol: str
    ready: bool
    reasons: tuple[str, ...]


class FuturesContractRegistry:
    """In-memory registry populated only from authoritative metadata adapters.

    Discovery does not imply tradability. The registry reports missing facts and
    never fills them with defaults.
    """

    def __init__(self) -> None:
        self._specs: dict[str, FuturesContractSpec] = {}
        self._updated_at: datetime | None = None
        self._lock = RLock()

    def replace(self, specs: Iterable[FuturesContractSpec]) -> int:
        normalized: dict[str, FuturesContractSpec] = {}
        for spec in specs:
            if not isinstance(spec, FuturesContractSpec):
                raise TypeError("all registry entries must be FuturesContractSpec")
            if spec.symbol in normalized:
                raise ValueError(f"duplicate futures contract: {spec.symbol}")
            normalized[spec.symbol] = spec
        with self._lock:
            self._specs = normalized
            self._updated_at = datetime.now(timezone.utc)
            return len(normalized)

    def get(self, symbol: str) -> FuturesContractSpec | None:
        key = str(symbol or "").strip().upper()
        with self._lock:
            return self._specs.get(key)

    def readiness(self, symbol: str) -> FuturesContractReadiness:
        key = str(symbol or "").strip().upper()
        with self._lock:
            spec = self._specs.get(key)
        if spec is None:
            return FuturesContractReadiness(key, False, ("CONTRACT_METADATA_MISSING",))

        reasons: list[str] = []
        if not spec.is_tradable:
            reasons.append("CONTRACT_NOT_CONFIRMED_TRADABLE")
        if spec.tick_value is None or spec.tick_value_source in {"", "unknown", "unconfirmed"}:
            reasons.append("CONTRACT_TICK_VALUE_UNCONFIRMED")
        if spec.initial_margin_long is None or spec.initial_margin_short is None:
            reasons.append("CONTRACT_MARGIN_UNCONFIRMED")
        if not spec.is_perpetual and spec.last_trade_date is None:
            reasons.append("CONTRACT_LAST_TRADE_DATE_UNCONFIRMED")
        if not spec.metadata_source or spec.metadata_source == "unknown":
            reasons.append("CONTRACT_METADATA_SOURCE_UNCONFIRMED")
        return FuturesContractReadiness(key, not reasons, tuple(reasons))

    def readiness_with_book(
        self,
        symbol: str,
        book: OrderBookState | None,
        *,
        now_monotonic: float,
        max_book_age_sec: float = 1.5,
    ) -> FuturesContractReadiness:
        base = self.readiness(symbol)
        reasons = list(base.reasons)
        key = str(symbol or "").strip().upper()
        if book is None:
            reasons.append("FRESH_CONTRACTS_BOOK_MISSING")
        elif book.symbol.strip().upper().split("@", 1)[0] != key.split("@", 1)[0]:
            reasons.append("BOOK_SYMBOL_MISMATCH")
        elif book.quantity_unit != "CONTRACTS":
            reasons.append("BOOK_QUANTITY_UNIT_NOT_CONTRACTS")
        elif not book.is_snapshot or not book.valid or book.received_monotonic <= 0:
            reasons.append("BOOK_INVALID")
        elif now_monotonic < book.received_monotonic or now_monotonic - book.received_monotonic > max_book_age_sec:
            reasons.append("BOOK_STALE")
        return FuturesContractReadiness(key, not reasons, tuple(dict.fromkeys(reasons)))

    def diagnostics(self) -> dict:
        with self._lock:
            specs = tuple(self._specs.values())
            updated_at = self._updated_at
        return {
            "count": len(specs),
            "updated_at": updated_at.isoformat() if updated_at else None,
            "contracts": [
                {
                    "symbol": spec.symbol,
                    "exchange": spec.exchange,
                    "currency": spec.currency,
                    "price_tick": str(spec.price_tick),
                    "tick_value": str(spec.tick_value) if spec.tick_value is not None else None,
                    "quantity_step": spec.quantity_step,
                    "minimum_quantity": spec.minimum_quantity,
                    "has_margin": spec.has_margin_spec,
                    "has_tick_value": spec.has_complete_pnl_spec,
                    "is_tradable": spec.is_tradable,
                    "last_trade_date": spec.last_trade_date.isoformat() if spec.last_trade_date else None,
                    "is_perpetual": spec.is_perpetual,
                    "metadata_source": spec.metadata_source,
                    "tick_value_source": spec.tick_value_source,
                    "readiness": self.readiness(spec.symbol).ready,
                    "reasons": list(self.readiness(spec.symbol).reasons),
                }
                for spec in specs
            ],
        }
