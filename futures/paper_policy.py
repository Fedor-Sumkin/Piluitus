"""Verified configuration and deterministic position sizing for futures PAPER.

This module is deliberately independent of broker APIs. Missing/unverified
commission data blocks sizing; it never invents fee or capital defaults.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_CEILING
from types import MappingProxyType
from typing import Mapping

from futures.contracts import FuturesContractSpec


PAPER_FEE_CURRENCY = "RUB"


class FuturesPaperPolicyError(ValueError):
    """Raised when futures PAPER policy is missing, unsafe or malformed."""


def _decimal(value: object, name: str, *, positive: bool = False) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise FuturesPaperPolicyError(f"{name} must be a decimal number") from None
    if not result.is_finite() or (result <= 0 if positive else result < 0):
        qualifier = "positive" if positive else "non-negative"
        raise FuturesPaperPolicyError(f"{name} must be finite and {qualifier}")
    return result


def _fraction(value: object, name: str) -> Decimal:
    result = _decimal(value, name, positive=True)
    if result > 1:
        raise FuturesPaperPolicyError(f"{name} must be in (0, 1]")
    return result


def _positive_int(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise FuturesPaperPolicyError(f"{name} must be a positive integer")
    return value


@dataclass(frozen=True, slots=True)
class FuturesPaperFeeSchedule:
    symbol: str
    round_trip_per_contract: Decimal
    execution_per_contract: Decimal
    exit_per_contract: Decimal
    currency: str
    source: str
    verified: bool

    @classmethod
    def from_mapping(cls, symbol: str, raw: Mapping[str, object]) -> "FuturesPaperFeeSchedule":
        if not isinstance(raw, Mapping):
            raise FuturesPaperPolicyError(f"{symbol}: fee schedule must be an object")
        normalized_symbol = str(symbol or "").strip().upper()
        if not normalized_symbol or normalized_symbol.count("@") != 1:
            raise FuturesPaperPolicyError("fee schedule symbol must include an explicit MIC")
        source = str(raw.get("source", "")).strip()
        currency = str(raw.get("currency", "")).strip().upper()
        verified = raw.get("verified")
        if source.lower() in {"", "unknown", "unconfirmed", "none", "null", "n/a"}:
            raise FuturesPaperPolicyError(f"{symbol}: fee source is not confirmed")
        if verified is not True:
            raise FuturesPaperPolicyError(f"{symbol}: fees are not explicitly verified")
        if currency != PAPER_FEE_CURRENCY:
            raise FuturesPaperPolicyError(
                f"{symbol}: fee currency must be explicitly {PAPER_FEE_CURRENCY} for the PAPER account"
            )
        round_trip = _decimal(raw.get("round_trip_per_contract"), f"{symbol}.round_trip_per_contract")
        execution = _decimal(raw.get("execution_per_contract"), f"{symbol}.execution_per_contract")
        exit_fee = _decimal(raw.get("exit_per_contract"), f"{symbol}.exit_per_contract")
        if round_trip != execution + exit_fee:
            raise FuturesPaperPolicyError(f"{symbol}: round_trip_per_contract must equal execution_per_contract + exit_per_contract")
        return cls(symbol=normalized_symbol, round_trip_per_contract=round_trip,
                   execution_per_contract=execution, exit_per_contract=exit_fee,
                   currency=currency, source=source, verified=True)


@dataclass(frozen=True, slots=True)
class FuturesPaperRiskConfig:
    enabled: bool
    starting_equity: Decimal | None
    risk_per_trade_pct: Decimal | None
    max_daily_loss_pct: Decimal | None
    max_margin_utilization_pct: Decimal | None
    max_consecutive_losses: int | None
    max_open_positions: int | None
    fees: Mapping[str, FuturesPaperFeeSchedule]

    def __post_init__(self) -> None:
        if not isinstance(self.fees, Mapping):
            raise FuturesPaperPolicyError("PAPER fee schedules must be a mapping")
        object.__setattr__(self, "fees", MappingProxyType(dict(self.fees)))

    @classmethod
    def from_mapping(cls, raw: Mapping[str, object]) -> "FuturesPaperRiskConfig":
        if not isinstance(raw, Mapping):
            raise FuturesPaperPolicyError("FUTURES_PAPER config must be an object")
        enabled = raw.get("enabled", False)
        if not isinstance(enabled, bool):
            raise FuturesPaperPolicyError("FUTURES_PAPER.enabled must be boolean")

        # A disabled configuration can be safely loaded before operator setup.
        if not enabled:
            return cls(False, None, None, None, None, None, None, {})

        required = (
            "starting_equity", "risk_per_trade_pct", "max_daily_loss_pct",
            "max_margin_utilization_pct", "max_consecutive_losses",
            "max_open_positions",
        )
        missing = [key for key in required if raw.get(key) in (None, "")]
        if missing:
            raise FuturesPaperPolicyError("missing required PAPER settings: " + ",".join(missing))

        fee_raw = raw.get("fees")
        if not isinstance(fee_raw, Mapping) or not fee_raw:
            raise FuturesPaperPolicyError("verified per-contract fee schedules are required")
        fees = {}
        for raw_symbol, schedule in fee_raw.items():
            normalized_symbol = str(raw_symbol or "").strip().upper()
            if normalized_symbol in fees:
                raise FuturesPaperPolicyError(f"duplicate fee schedule symbol: {normalized_symbol}")
            fees[normalized_symbol] = FuturesPaperFeeSchedule.from_mapping(normalized_symbol, schedule)
        return cls(
            enabled=True,
            starting_equity=_decimal(raw["starting_equity"], "starting_equity", positive=True),
            risk_per_trade_pct=_fraction(raw["risk_per_trade_pct"], "risk_per_trade_pct"),
            max_daily_loss_pct=_fraction(raw["max_daily_loss_pct"], "max_daily_loss_pct"),
            max_margin_utilization_pct=_fraction(raw["max_margin_utilization_pct"], "max_margin_utilization_pct"),
            max_consecutive_losses=_positive_int(raw["max_consecutive_losses"], "max_consecutive_losses"),
            max_open_positions=_positive_int(raw["max_open_positions"], "max_open_positions"),
            fees=fees,
        )

    def fee_for(self, symbol: str) -> FuturesPaperFeeSchedule:
        if not self.enabled:
            raise FuturesPaperPolicyError("futures PAPER is disabled")
        fee = self.fees.get(str(symbol).strip().upper())
        if fee is None or not fee.verified or fee.currency != PAPER_FEE_CURRENCY:
            raise FuturesPaperPolicyError(f"{symbol}: verified RUB fee schedule is missing")
        return fee


@dataclass(frozen=True, slots=True)
class FuturesPaperSizingResult:
    quantity: int
    risk_budget: Decimal
    estimated_risk_per_contract: Decimal
    estimated_total_risk: Decimal
    margin_per_contract: Decimal
    estimated_total_margin: Decimal


def calculate_futures_paper_position_size(
    *,
    config: FuturesPaperRiskConfig,
    contract: FuturesContractSpec,
    direction: str,
    stop_distance_ticks: int,
    slippage_ticks_per_side: Decimal | str | int | float,
    available_margin: Decimal | str | int | float,
    entry_price: Decimal | str | int | float | None = None,
) -> FuturesPaperSizingResult:
    """Size down using whole-tick conservative slippage and margin constraints."""
    if not config.enabled:
        raise FuturesPaperPolicyError("futures PAPER is disabled")
    if config.starting_equity is None or config.risk_per_trade_pct is None or config.max_margin_utilization_pct is None:
        raise FuturesPaperPolicyError("PAPER risk configuration is incomplete")
    if isinstance(stop_distance_ticks, bool) or not isinstance(stop_distance_ticks, int) or stop_distance_ticks <= 0:
        raise FuturesPaperPolicyError("stop_distance_ticks must be a positive integer")
    if direction not in {"BUY", "SELL"}:
        raise FuturesPaperPolicyError("direction must be BUY or SELL")
    if not isinstance(contract, FuturesContractSpec):
        raise FuturesPaperPolicyError("contract must be a validated FuturesContractSpec")
    fees = config.fee_for(contract.symbol)
    if entry_price is None and contract.price_tick_bands:
        raise FuturesPaperPolicyError("entry_price is required for variable tick bands")
    entry_tick_value = contract.tick_value_for(entry_price if entry_price is not None else "1")
    if entry_tick_value is None:
        raise FuturesPaperPolicyError("verified monetary tick value is unavailable at entry_price")
    if contract.price_tick_bands:
        # The stop may cross a price-band boundary. Without an exact stop price,
        # use the largest verified band tick value for the whole stop/slippage
        # estimate; using only the entry band's value could understate risk.
        entry_tick_value = max(
            band.tick * contract.price_cost
            for band in contract.price_tick_bands
        )

    slippage = _decimal(slippage_ticks_per_side, "slippage_ticks_per_side")
    slippage = slippage.to_integral_value(rounding=ROUND_CEILING)
    margin = contract.initial_margin_long if direction == "BUY" else contract.initial_margin_short
    if margin is None:
        raise FuturesPaperPolicyError("verified side-specific initial margin is required")
    available = _decimal(available_margin, "available_margin")
    per_contract_risk = (
        Decimal(stop_distance_ticks) * entry_tick_value
        + fees.round_trip_per_contract
        + Decimal(2) * slippage * entry_tick_value
    )
    if per_contract_risk <= 0:
        raise FuturesPaperPolicyError("estimated risk per contract must be positive")

    risk_budget = config.starting_equity * config.risk_per_trade_pct
    margin_budget = min(available, config.starting_equity * config.max_margin_utilization_pct)
    risk_quantity = int((risk_budget / per_contract_risk).to_integral_value(rounding=ROUND_DOWN))
    margin_quantity = int((margin_budget / margin).to_integral_value(rounding=ROUND_DOWN))
    raw_quantity = min(risk_quantity, margin_quantity)
    quantity = (raw_quantity // contract.quantity_step) * contract.quantity_step
    if quantity < contract.minimum_quantity:
        raise FuturesPaperPolicyError("risk or margin budget is below the minimum contract quantity")

    contract.validate_quantity(quantity)
    return FuturesPaperSizingResult(
        quantity=quantity,
        risk_budget=risk_budget,
        estimated_risk_per_contract=per_contract_risk,
        estimated_total_risk=per_contract_risk * quantity,
        margin_per_contract=margin,
        estimated_total_margin=margin * quantity,
    )
