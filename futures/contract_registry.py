"""Validated futures contract registry and fail-closed PAPER readiness checks."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from math import isfinite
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

    @staticmethod
    def _base_symbol(symbol: str) -> str:
        return str(symbol or "").strip().upper().split("@", 1)[0]

    def get(self, symbol: str) -> FuturesContractSpec | None:
        key = str(symbol or "").strip().upper()
        base = self._base_symbol(key)
        with self._lock:
            exact = self._specs.get(key)
            if exact is not None:
                return exact
            # A supplied MIC is an exact identity claim. Never fall back to a
            # same-root contract on another venue when that MIC is unknown.
            if "@" in key:
                return None
            matches = [
                spec for spec in self._specs.values()
                if self._base_symbol(spec.symbol) == base
            ]
        # A bare root ticker may resolve only when it maps to one contract.
        return matches[0] if len(matches) == 1 else None

    def readiness(
        self, symbol: str, *, today: date | None = None
    ) -> FuturesContractReadiness:
        key = str(symbol or "").strip().upper()
        spec = self.get(key)
        if spec is None:
            return FuturesContractReadiness(key, False, ("CONTRACT_METADATA_MISSING",))

        reasons: list[str] = []
        if not spec.is_tradable:
            reasons.append("CONTRACT_NOT_CONFIRMED_TRADABLE")
        if spec.price_tick_bands and not spec.has_verified_price_cost:
            reasons.append("VARIABLE_TICK_BANDS_PRICE_COST_UNCONFIRMED")
        elif not spec.has_complete_pnl_spec:
            reasons.append("CONTRACT_TICK_VALUE_UNCONFIRMED")
        if spec.initial_margin_long is None or spec.initial_margin_short is None:
            reasons.append("CONTRACT_MARGIN_UNCONFIRMED")
        if not spec.is_perpetual and spec.expiration_date is None:
            reasons.append("CONTRACT_EXPIRATION_DATE_UNCONFIRMED")
        if not spec.is_perpetual and spec.last_trade_date is None:
            reasons.append("CONTRACT_LAST_TRADE_DATE_UNCONFIRMED")
        elif today is not None and spec.last_trade_date is not None and spec.last_trade_date < today:
            reasons.append("CONTRACT_EXPIRED")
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
        today: date | None = None,
    ) -> FuturesContractReadiness:
        base = self.readiness(symbol, today=today)
        reasons = list(base.reasons)
        key = str(symbol or "").strip().upper()
        spec = self.get(key)
        expected_symbol = spec.symbol if spec is not None else key
        try:
            now_value = float(now_monotonic)
            max_book_age = float(max_book_age_sec)
        except (TypeError, ValueError, OverflowError):
            now_value = float("nan")
            max_book_age = float("nan")
        if (
            not isfinite(now_value) or now_value < 0
            or not isfinite(max_book_age) or max_book_age <= 0
        ):
            reasons.append("BOOK_FRESHNESS_POLICY_INVALID")
            return FuturesContractReadiness(key, False, tuple(dict.fromkeys(reasons)))
        now_monotonic = now_value
        max_book_age_sec = max_book_age
        if book is None:
            reasons.append("FRESH_CONTRACTS_BOOK_MISSING")
        elif book.symbol.strip().upper() != expected_symbol:
            reasons.append("BOOK_SYMBOL_MISMATCH")
        elif book.quantity_unit != "CONTRACTS":
            reasons.append("BOOK_QUANTITY_UNIT_NOT_CONTRACTS")
        elif not book.is_snapshot or not book.valid:
            reasons.append("BOOK_INVALID")
        else:
            try:
                book_received = float(book.received_monotonic)
            except (TypeError, ValueError, OverflowError):
                book_received = float("nan")
            if not isfinite(book_received) or book_received <= 0:
                reasons.append("BOOK_RECEIVE_TIMESTAMP_INVALID")
            else:
                book_age = now_monotonic - book_received
                if not isfinite(book_age):
                    reasons.append("BOOK_RECEIVE_TIMESTAMP_INVALID")
                elif book_age < 0:
                    reasons.append("BOOK_RECEIVE_TIMESTAMP_IN_FUTURE")
                elif book_age > max_book_age_sec:
                    reasons.append("BOOK_STALE")
        return FuturesContractReadiness(key, not reasons, tuple(dict.fromkeys(reasons)))

    def all_specs(self) -> tuple[FuturesContractSpec, ...]:
        """Return an immutable snapshot of verified contract metadata."""
        with self._lock:
            return tuple(self._specs.values())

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
                    "has_tick_value": spec.tick_value is not None,
                    "has_complete_pnl_spec": spec.has_complete_pnl_spec,
                    "price_cost": str(spec.price_cost) if spec.price_cost is not None else None,
                    "price_cost_source": spec.price_cost_source,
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
