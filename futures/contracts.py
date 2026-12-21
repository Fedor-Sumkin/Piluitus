"""Validated, provider-neutral specifications for exchange-traded futures.

No contract defaults are inferred here. Missing or unverified exchange values
must remain missing and block the dependent trading operation.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from typing import Any


def as_decimal(value: Any, *, field_name: str) -> Decimal:
    """Parse a finite positive decimal without passing through binary float."""
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise ValueError(f"{field_name} must be a decimal number") from None
    if not result.is_finite() or result <= 0:
        raise ValueError(f"{field_name} must be finite and greater than zero")
    return result


def _positive_int(value: Any, *, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise ValueError(f"{field_name} must be a positive integer")
    return value


@dataclass(frozen=True, slots=True)
class PriceTickBand:
    """Verified price interval; min is inclusive and max is exclusive."""

    min_price: Decimal | None
    max_price: Decimal | None
    tick: Decimal

    def __post_init__(self) -> None:
        object.__setattr__(self, "tick", as_decimal(self.tick, field_name="price_tick_band.tick"))
        for name in ("min_price", "max_price"):
            value = getattr(self, name)
            if value is not None:
                try:
                    parsed = Decimal(str(value))
                except (InvalidOperation, TypeError, ValueError):
                    raise ValueError(f"{name} must be a finite decimal") from None
                if not parsed.is_finite():
                    raise ValueError(f"{name} must be a finite decimal")
                object.__setattr__(self, name, parsed)
        if self.min_price is not None and self.max_price is not None and self.min_price >= self.max_price:
            raise ValueError("price tick band min_price must be below max_price")

    def contains(self, price: Decimal) -> bool:
        return ((self.min_price is None or price >= self.min_price)
                and (self.max_price is None or price < self.max_price))


@dataclass(frozen=True, slots=True)
class FuturesContractSpec:
    """Exchange contract facts required by the futures execution engine.

    tick_value is the money value of one minimum price tick for one contract.
    It is intentionally not guessed from contract_size: some derivatives have
    non-linear or currency-converted payoff conventions.
    """

    symbol: str
    exchange: str
    currency: str
    price_tick: Decimal
    tick_value: Decimal | None
    contract_size: Decimal | None = None
    quantity_step: int = 1
    minimum_quantity: int = 1
    initial_margin_long: Decimal | None = None
    initial_margin_short: Decimal | None = None
    expiration_date: date | None = None
    last_trade_date: date | None = None
    is_perpetual: bool = False
    is_tradable: bool = False
    metadata_source: str = "unknown"
    tick_value_source: str = "unknown"
    price_tick_bands: tuple[PriceTickBand, ...] = ()
    price_cost: Decimal | None = None
    price_cost_source: str = "unknown"
    metadata_conflicts: tuple[str, ...] = ()
    exchange_buy_sell_fee: Decimal | None = None
    exchange_scalper_fee: Decimal | None = None
    exchange_negotiated_fee: Decimal | None = None
    exchange_exercise_fee: Decimal | None = None
    exchange_fee_source: str = "unknown"
    contract_size_source: str = "unknown"
    exchange_lot_size: Decimal | None = None
    exchange_lot_size_source: str = "unknown"
    quantity_step_source: str = "unknown"

    def __post_init__(self) -> None:
        symbol = str(self.symbol or "").strip().upper()
        exchange = str(self.exchange or "").strip().upper()
        currency = str(self.currency or "").strip().upper()
        if not symbol:
            raise ValueError("symbol is required")
        if not exchange:
            raise ValueError("exchange is required")
        if not currency:
            raise ValueError("currency is required")
        object.__setattr__(self, "symbol", symbol)
        object.__setattr__(self, "exchange", exchange)
        object.__setattr__(self, "currency", currency)

        if not isinstance(self.is_perpetual, bool):
            raise ValueError("is_perpetual must be boolean")
        if not isinstance(self.is_tradable, bool):
            raise ValueError("is_tradable must be boolean")
        for name in ("expiration_date", "last_trade_date"):
            value = getattr(self, name)
            if value is not None and (not isinstance(value, date) or isinstance(value, datetime)):
                raise ValueError(f"{name} must be a date or None")

        object.__setattr__(self, "price_tick", as_decimal(self.price_tick, field_name="price_tick"))
        if self.tick_value is not None:
            object.__setattr__(self, "tick_value", as_decimal(self.tick_value, field_name="tick_value"))
            object.__setattr__(self, "tick_value_source", str(self.tick_value_source or "unknown").strip())
        else:
            object.__setattr__(self, "tick_value_source", str(self.tick_value_source or "unknown").strip())
        if self.price_cost is not None:
            object.__setattr__(self, "price_cost", as_decimal(self.price_cost, field_name="price_cost"))
            object.__setattr__(self, "price_cost_source", str(self.price_cost_source or "unknown").strip())
        else:
            object.__setattr__(self, "price_cost_source", str(self.price_cost_source or "unknown").strip())
        object.__setattr__(self, "metadata_source", str(self.metadata_source or "unknown").strip())
        conflicts = tuple(dict.fromkeys(
            str(reason or "").strip().upper()
            for reason in (self.metadata_conflicts or ())
            if str(reason or "").strip()
        ))
        if any(any(character.isspace() for character in reason) for reason in conflicts):
            raise ValueError("metadata_conflicts entries must be stable reason codes")
        object.__setattr__(self, "metadata_conflicts", conflicts)
        if self.contract_size is not None:
            object.__setattr__(self, "contract_size", as_decimal(self.contract_size, field_name="contract_size"))
        object.__setattr__(
            self, "contract_size_source",
            str(self.contract_size_source or "unknown").strip(),
        )
        if self.exchange_lot_size is not None:
            object.__setattr__(
                self, "exchange_lot_size",
                as_decimal(self.exchange_lot_size, field_name="exchange_lot_size"),
            )
        object.__setattr__(
            self, "exchange_lot_size_source",
            str(self.exchange_lot_size_source or "unknown").strip(),
        )
        object.__setattr__(
            self, "quantity_step_source",
            str(self.quantity_step_source or "unknown").strip(),
        )
        for name in ("initial_margin_long", "initial_margin_short"):
            value = getattr(self, name)
            if value is not None:
                object.__setattr__(self, name, as_decimal(value, field_name=name))
        for name in (
            "exchange_buy_sell_fee", "exchange_scalper_fee",
            "exchange_negotiated_fee", "exchange_exercise_fee",
        ):
            value = getattr(self, name)
            if value is not None:
                try:
                    parsed_fee = Decimal(str(value))
                except (InvalidOperation, TypeError, ValueError):
                    raise ValueError(f"{name} must be a decimal number") from None
                if not parsed_fee.is_finite() or parsed_fee < 0:
                    raise ValueError(f"{name} must be finite and non-negative")
                object.__setattr__(self, name, parsed_fee)
        object.__setattr__(
            self, "exchange_fee_source",
            str(self.exchange_fee_source or "unknown").strip(),
        )

        bands = tuple(self.price_tick_bands or ())
        if any(not isinstance(band, PriceTickBand) for band in bands):
            raise TypeError("price_tick_bands must contain PriceTickBand values")
        bands = tuple(sorted(
            bands,
            key=lambda band: band.min_price if band.min_price is not None else Decimal("-Infinity"),
        ))
        for previous, current in zip(bands, bands[1:]):
            if previous.max_price is None or current.min_price is None:
                raise ValueError("unbounded price tick bands cannot overlap")
            if previous.max_price > current.min_price:
                raise ValueError("price tick bands must not overlap")
        object.__setattr__(self, "price_tick_bands", bands)

        _positive_int(self.quantity_step, field_name="quantity_step")
        _positive_int(self.minimum_quantity, field_name="minimum_quantity")
        if self.minimum_quantity % self.quantity_step:
            raise ValueError("minimum_quantity must be a multiple of quantity_step")
        if self.last_trade_date and self.expiration_date and self.last_trade_date > self.expiration_date:
            raise ValueError("last_trade_date cannot be after expiration_date")

    @property
    def has_verified_price_cost(self) -> bool:
        return (
            self.price_cost is not None
            and self.price_cost_source.lower() not in {"", "unknown", "unconfirmed", "none", "null", "n/a"}
        )

    @property
    def has_complete_pnl_spec(self) -> bool:
        if self.has_verified_price_cost:
            return True
        if self.price_tick_bands:
            # One fixed tick_value cannot represent a variable price-tick ladder.
            return False
        return (
            self.tick_value is not None
            and self.tick_value_source.lower() not in {"", "unknown", "unconfirmed", "none", "null", "n/a"}
        )

    def tick_value_for(self, price: Decimal | int | str) -> Decimal | None:
        """Return a verified monetary value for one price tick at this price."""
        tick = self.price_tick_for(price)
        if tick is None:
            return None
        if self.has_verified_price_cost:
            return tick * self.price_cost
        if self.price_tick_bands:
            return None
        if self.tick_value is None or self.tick_value_source.lower() in {"", "unknown", "unconfirmed", "none", "null", "n/a"}:
            return None
        return self.tick_value

    @property
    def has_margin_spec(self) -> bool:
        return self.initial_margin_long is not None and self.initial_margin_short is not None

    @property
    def has_verified_contract_size(self) -> bool:
        return (
            self.contract_size is not None
            and self.contract_size_source.lower()
            not in {"", "unknown", "unconfirmed", "none", "null", "n/a"}
        )

    @property
    def has_verified_exchange_fees(self) -> bool:
        source = self.exchange_fee_source.lower()
        return (
            self.exchange_buy_sell_fee is not None
            and self.exchange_scalper_fee is not None
            and source not in {"", "unknown", "unconfirmed", "none", "null", "n/a"}
        )

    def price_tick_for(self, price: Decimal | int | str) -> Decimal | None:
        """Return the verified tick for a price, or None outside configured bands."""
        try:
            value = Decimal(str(price))
        except (InvalidOperation, TypeError, ValueError):
            return None
        if not value.is_finite():
            return None
        if not self.price_tick_bands:
            return self.price_tick
        for band in self.price_tick_bands:
            if band.contains(value):
                return band.tick
        return None

    def validate_quantity(self, quantity: int) -> None:
        if isinstance(quantity, bool) or not isinstance(quantity, int):
            raise ValueError("quantity must be an integer number of contracts")
        if quantity < self.minimum_quantity:
            raise ValueError("quantity is below minimum_quantity")
        if quantity % self.quantity_step:
            raise ValueError("quantity is not aligned to quantity_step")
