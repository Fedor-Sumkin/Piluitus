"""Validated futures contract registry and fail-closed PAPER readiness checks."""
from __future__ import annotations

from copy import deepcopy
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


def _explicit_contract_symbol(value: object) -> str:
    symbol = str(value or "").strip().upper()
    if (
        not symbol or symbol.count("@") != 1
        or any(character.isspace() for character in symbol)
    ):
        raise ValueError("futures contract symbol must include an explicit MIC")
    ticker, mic = symbol.split("@", 1)
    if not ticker or not mic:
        raise ValueError("futures contract symbol must include an explicit MIC")
    return symbol


class FuturesContractRegistry:
    """In-memory registry populated only from authoritative metadata adapters.

    Discovery does not imply tradability. The registry reports missing facts and
    never fills them with defaults.
    """

    def __init__(self) -> None:
        self._specs: dict[str, FuturesContractSpec] = {}
        self._updated_at: datetime | None = None
        self._catalog_complete = False
        self._discovery_diagnostics: dict = {}
        self._lock = RLock()

    def replace(
        self,
        specs: Iterable[FuturesContractSpec],
        *,
        catalog_complete: bool = True,
        discovery_diagnostics: dict | None = None,
    ) -> int:
        if not isinstance(catalog_complete, bool):
            raise TypeError("catalog_complete must be boolean")
        if discovery_diagnostics is not None and not isinstance(discovery_diagnostics, dict):
            raise TypeError("discovery_diagnostics must be a dict or None")
        normalized: dict[str, FuturesContractSpec] = {}
        for spec in specs:
            if not isinstance(spec, FuturesContractSpec):
                raise TypeError("all registry entries must be FuturesContractSpec")
            symbol = _explicit_contract_symbol(spec.symbol)
            if symbol in normalized:
                raise ValueError(f"duplicate futures contract: {symbol}")
            normalized[symbol] = spec
        # Prepare every potentially failing value before publishing a new generation.
        diagnostics_snapshot = deepcopy(discovery_diagnostics or {})
        updated_at = datetime.now(timezone.utc)
        with self._lock:
            self._specs = normalized
            self._updated_at = updated_at
            self._catalog_complete = catalog_complete
            self._discovery_diagnostics = diagnostics_snapshot
            return len(normalized)

    def get(self, symbol: str) -> FuturesContractSpec | None:
        try:
            key = _explicit_contract_symbol(symbol)
        except ValueError:
            return None
        with self._lock:
            return self._specs.get(key)

    def readiness(
        self, symbol: str, *, today: date | None = None
    ) -> FuturesContractReadiness:
        key = str(symbol or "").strip().upper()
        with self._lock:
            spec = self._specs.get(key)
            if spec is None:
                return FuturesContractReadiness(key, False, ("CONTRACT_METADATA_MISSING",))

            reasons: list[str] = []
            valid_today = today is None or (
                isinstance(today, date) and not isinstance(today, datetime)
            )
            if not valid_today:
                reasons.append("INVALID_EXPIRY_VALIDATION_DATE")
            if not self._catalog_complete:
                reasons.append("CONTRACT_CATALOG_INCOMPLETE")
            if not spec.is_tradable:
                reasons.append("CONTRACT_NOT_CONFIRMED_TRADABLE")
            reasons.extend(spec.metadata_conflicts)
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
            elif valid_today and today is not None and spec.last_trade_date is not None and spec.last_trade_date < today:
                reasons.append("CONTRACT_EXPIRED")
            if spec.metadata_source.lower() in {"", "unknown", "unconfirmed", "none", "null", "n/a"}:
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
        # Keep the contract metadata and catalog state from one registry generation.
        with self._lock:
            base = self.readiness(symbol, today=today)
            reasons = list(base.reasons)
            key = str(symbol or "").strip().upper()
            spec = self.get(key)
            expected_symbol = spec.symbol if spec is not None else key
            try:
                if isinstance(now_monotonic, bool) or isinstance(max_book_age_sec, bool):
                    raise ValueError("boolean freshness values are invalid")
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
            book_usable = False
            if book is None:
                reasons.append("FRESH_CONTRACTS_BOOK_MISSING")
            elif not isinstance(book, OrderBookState):
                reasons.append("BOOK_INVALID")
            elif (
                not isinstance(book.symbol, str) or not book.symbol.strip()
                or not isinstance(book.is_snapshot, bool) or book.is_snapshot is not True
            ):
                reasons.append("BOOK_INVALID")
            elif book.symbol.strip().upper() != expected_symbol:
                reasons.append("BOOK_SYMBOL_MISMATCH")
            elif book.quantity_unit != "CONTRACTS":
                reasons.append("BOOK_QUANTITY_UNIT_NOT_CONTRACTS")
            else:
                try:
                    book_usable = bool(book.valid)
                except (AttributeError, IndexError, TypeError, ValueError):
                    book_usable = False
                if not book_usable:
                    reasons.append("BOOK_INVALID")

            if book_usable:
                try:
                    if isinstance(book.received_monotonic, bool):
                        raise ValueError("boolean receive clock is invalid")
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
        # Keep the registry lock for the entire snapshot: contract entries,
        # catalog completeness and readiness must describe the same refresh.
        with self._lock:
            specs = tuple(self._specs.values())
            updated_at = self._updated_at
            catalog_complete = self._catalog_complete
            contracts = []
            ready_count = 0
            reason_counts: dict[str, int] = {}
            conflicted_count = 0
            for spec in specs:
                readiness = self.readiness(spec.symbol)
                ready_count += int(readiness.ready)
                conflicted_count += int(bool(spec.metadata_conflicts))
                for reason in readiness.reasons:
                    reason_counts[reason] = reason_counts.get(reason, 0) + 1
                contracts.append({
                    "symbol": spec.symbol,
                    "exchange": spec.exchange,
                    "currency": spec.currency,
                    "price_tick": str(spec.price_tick),
                    "price_tick_source": (
                        "FINAM_GET_ASSET_PRICE_STEP"
                        if spec.price_tick_bands
                        else "MOEX_ISS_FORTS_RFUD"
                        if "MOEX_ISS_FORTS_RFUD" in spec.metadata_source.upper()
                        else "REVIEWED_MOEX_REFERENCE"
                        if "MOEX_" in spec.metadata_source.upper()
                        else "FINAM_GET_ASSET"
                    ),
                    "price_tick_bands": [
                        {
                            "min_price": str(band.min_price) if band.min_price is not None else None,
                            "max_price": str(band.max_price) if band.max_price is not None else None,
                            "tick": str(band.tick),
                        }
                        for band in spec.price_tick_bands
                    ],
                    "tick_value": str(spec.tick_value) if spec.tick_value is not None else None,
                    "quantity_step": spec.quantity_step,
                    "minimum_quantity": spec.minimum_quantity,
                    "quantity_unit": "CONTRACTS",
                    "contract_size": str(spec.contract_size) if spec.contract_size is not None else None,
                    "initial_margin_long": (
                        str(spec.initial_margin_long) if spec.initial_margin_long is not None else None
                    ),
                    "initial_margin_short": (
                        str(spec.initial_margin_short) if spec.initial_margin_short is not None else None
                    ),
                    "initial_margin_source": (
                        "FINAM_GET_ASSET_PARAMS"
                        if spec.has_margin_spec and "GET_ASSET_PARAMS" in spec.metadata_source.upper()
                        else "INCOMPLETE_FINAM_GET_ASSET_PARAMS"
                        if "GET_ASSET_PARAMS" in spec.metadata_source.upper()
                        else "UNCONFIRMED"
                    ),
                    "has_margin": spec.has_margin_spec,
                    "has_tick_value": spec.tick_value is not None,
                    "has_complete_pnl_spec": spec.has_complete_pnl_spec,
                    "price_cost": str(spec.price_cost) if spec.price_cost is not None else None,
                    "price_cost_source": spec.price_cost_source,
                    "is_tradable": spec.is_tradable,
                    "last_trade_date": spec.last_trade_date.isoformat() if spec.last_trade_date else None,
                    "expiration_date": spec.expiration_date.isoformat() if spec.expiration_date else None,
                    "is_perpetual": spec.is_perpetual,
                    "metadata_source": spec.metadata_source,
                    "metadata_conflicts": list(spec.metadata_conflicts),
                    "tick_value_source": spec.tick_value_source,
                    "readiness": readiness.ready,
                    "reasons": list(readiness.reasons),
                })
            return {
                "count": len(specs),
                "ready_count": ready_count,
                "blocked_count": len(specs) - ready_count,
                "metadata_conflicted_count": conflicted_count,
                "readiness_reason_counts": dict(sorted(reason_counts.items())),
                "updated_at": updated_at.isoformat() if updated_at else None,
                "catalog_complete": catalog_complete,
                "discovery": deepcopy(self._discovery_diagnostics),
                "contracts": contracts,
            }
