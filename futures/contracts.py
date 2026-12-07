"""Validated, provider-neutral specifications for exchange-traded futures.

No contract defaults are inferred here. Missing or unverified exchange values
must remain missing and block the dependent trading operation.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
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
    is_tradable: bool = False
    metadata_source: str = "unknown"
    tick_value_source: str = "unknown"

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

        object.__setattr__(self, "price_tick", as_decimal(self.price_tick, field_name="price_tick"))
        if self.tick_value is not None:
            object.__setattr__(self, "tick_value", as_decimal(self.tick_value, field_name="tick_value"))
            if not str(self.tick_value_source or "").strip():
                raise ValueError("tick_value_source is required when tick_value is supplied")
        if self.contract_size is not None:
            object.__setattr__(self, "contract_size", as_decimal(self.contract_size, field_name="contract_size"))
        for name in ("initial_margin_long", "initial_margin_short"):
            value = getattr(self, name)
            if value is not None:
                object.__setattr__(self, name, as_decimal(value, field_name=name))

        if isinstance(self.quantity_step, bool) or int(self.quantity_step) != self.quantity_step or self.quantity_step <= 0:
            raise ValueError("quantity_step must be a positive integer")
        if isinstance(self.minimum_quantity, bool) or int(self.minimum_quantity) != self.minimum_quantity or self.minimum_quantity <= 0:
            raise ValueError("minimum_quantity must be a positive integer")
        if self.minimum_quantity % self.quantity_step:
            raise ValueError("minimum_quantity must be a multiple of quantity_step")
        if self.last_trade_date and self.expiration_date and self.last_trade_date > self.expiration_date:
            raise ValueError("last_trade_date cannot be after expiration_date")

    @property
    def has_complete_pnl_spec(self) -> bool:
        return self.tick_value is not None

    @property
    def has_margin_spec(self) -> bool:
        return self.initial_margin_long is not None and self.initial_margin_short is not None

    def validate_quantity(self, quantity: int) -> None:
        if isinstance(quantity, bool) or not isinstance(quantity, int):
            raise ValueError("quantity must be an integer number of contracts")
        if quantity < self.minimum_quantity:
            raise ValueError("quantity is below minimum_quantity")
        if quantity % self.quantity_step:
            raise ValueError("quantity is not aligned to quantity_step")
