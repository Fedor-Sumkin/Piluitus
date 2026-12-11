"""Deterministic, fail-closed eligibility gate for futures PAPER candidates.

This is deliberately not an order router. It verifies contract facts, scenario
evidence, execution assumptions and account risk before a later PAPER adapter
may consider a candidate.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation, ROUND_CEILING
from typing import Any

from futures.contracts import FuturesContractSpec
from futures.economics import calculate_required_margin, validate_contract_for_entry
from futures.scenarios import FuturesScenario


class FuturesPaperGateError(ValueError):
    """Raised for malformed risk or execution inputs."""


def _decimal(value: Any, name: str, *, positive: bool = False) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise FuturesPaperGateError(f"{name} must be numeric") from None
    if not result.is_finite() or (result <= 0 if positive else result < 0):
        qualifier = "positive" if positive else "non-negative"
        raise FuturesPaperGateError(f"{name} must be finite and {qualifier}")
    return result


@dataclass(frozen=True, slots=True)
class FuturesPaperRiskState:
    """Explicit account and operational state; no defaults imply permission."""

    equity: Decimal
    available_margin: Decimal
    daily_realized_pnl: Decimal
    daily_loss_limit_pct: Decimal
    consecutive_losses: int
    max_consecutive_losses: int
    session_open: bool
    market_data_fresh: bool
    daily_loss_reference_equity: Decimal | None = None


@dataclass(frozen=True, slots=True)
class FuturesPaperGatePolicy:
    max_risk_per_trade_pct: Decimal = Decimal("0.005")
    max_margin_utilization_pct: Decimal = Decimal("0.25")
    no_new_entries_before_expiry_days: int = 5


@dataclass(frozen=True, slots=True)
class FuturesPaperGateResult:
    eligible: bool
    status: str
    reasons: tuple[str, ...]
    required_margin: Decimal | None
    estimated_stop_risk: Decimal | None
    risk_budget: Decimal | None
    margin_budget: Decimal | None


def evaluate_futures_paper_candidate(
    *,
    contract: FuturesContractSpec,
    scenario: FuturesScenario,
    quantity: int,
    entry_price: Decimal | str | int | float,
    stop_distance_ticks: int,
    fee_round_trip_per_contract: Decimal | str | int | float,
    slippage_ticks_per_side: Decimal | str | int | float,
    risk: FuturesPaperRiskState,
    today: date,
    policy: FuturesPaperGatePolicy = FuturesPaperGatePolicy(),
) -> FuturesPaperGateResult:
    """Return PAPER eligibility only; never creates or submits an order.

    Estimated stop risk includes stop-distance loss, explicit round-trip fees,
    and two-sided slippage rounded up to executable whole ticks.
    """
    if not isinstance(risk.session_open, bool):
        raise FuturesPaperGateError("session_open must be boolean")
    if not isinstance(risk.market_data_fresh, bool):
        raise FuturesPaperGateError("market_data_fresh must be boolean")
    if (
        isinstance(policy.no_new_entries_before_expiry_days, bool)
        or not isinstance(policy.no_new_entries_before_expiry_days, int)
        or policy.no_new_entries_before_expiry_days < 0
    ):
        raise FuturesPaperGateError(
            "no_new_entries_before_expiry_days must be a non-negative integer"
        )

    reasons: list[str] = []
    required_margin: Decimal | None = None
    estimated_risk: Decimal | None = None
    risk_budget: Decimal | None = None
    margin_budget: Decimal | None = None

    if scenario.status != "SHADOW_READY" or scenario.direction not in {"BUY", "SELL"}:
        reasons.append("SCENARIO_NOT_SHADOW_READY")
    if not scenario.setup:
        reasons.append("SETUP_UNCONFIRMED")
    if scenario.blockers:
        reasons.append("SCENARIO_HAS_BLOCKERS")
    if not scenario.evidence:
        reasons.append("SCENARIO_EVIDENCE_MISSING")
    # The full instrument key includes the market identifier (MIC). Do not
    # collapse it to a ticker root: the same ticker on another venue is a
    # different contract and must never pass the PAPER identity gate.
    scenario_symbol = str(scenario.symbol or "").strip().upper()
    contract_symbol = contract.symbol.strip().upper()
    if not scenario_symbol or scenario_symbol != contract_symbol:
        reasons.append("CONTRACT_SCENARIO_SYMBOL_MISMATCH")

    contract_ok, contract_reason = validate_contract_for_entry(
        contract, today=today,
        no_new_entries_before_expiry_days=policy.no_new_entries_before_expiry_days,
    )
    if not contract_ok:
        reasons.append(contract_reason)

    if not risk.session_open:
        reasons.append("TRADING_SESSION_CLOSED")
    if not risk.market_data_fresh:
        reasons.append("MARKET_DATA_NOT_FRESH")

    if isinstance(risk.consecutive_losses, bool) or not isinstance(risk.consecutive_losses, int) or risk.consecutive_losses < 0:
        raise FuturesPaperGateError("consecutive_losses must be a non-negative integer")
    if isinstance(risk.max_consecutive_losses, bool) or not isinstance(risk.max_consecutive_losses, int) or risk.max_consecutive_losses <= 0:
        raise FuturesPaperGateError("max_consecutive_losses must be a positive integer")
    if risk.consecutive_losses >= risk.max_consecutive_losses:
        reasons.append("LOSS_STREAK_LIMIT_REACHED")

    equity = _decimal(risk.equity, "equity", positive=True)
    available_margin = _decimal(risk.available_margin, "available_margin")
    daily_pnl = Decimal(str(risk.daily_realized_pnl))
    if not daily_pnl.is_finite():
        raise FuturesPaperGateError("daily_realized_pnl must be finite")
    daily_limit_pct = _decimal(risk.daily_loss_limit_pct, "daily_loss_limit_pct", positive=True)
    risk_pct = _decimal(policy.max_risk_per_trade_pct, "max_risk_per_trade_pct", positive=True)
    margin_pct = _decimal(policy.max_margin_utilization_pct, "max_margin_utilization_pct", positive=True)
    if daily_limit_pct > 1 or risk_pct > 1 or margin_pct > 1:
        raise FuturesPaperGateError("risk percentages must be fractions in (0, 1]")

    risk_budget = equity * risk_pct
    margin_budget = min(available_margin, equity * margin_pct)
    daily_reference = (
        equity
        if risk.daily_loss_reference_equity is None
        else _decimal(risk.daily_loss_reference_equity, "daily_loss_reference_equity", positive=True)
    )
    daily_loss_limit = daily_reference * daily_limit_pct
    if max(Decimal("0"), -daily_pnl) >= daily_loss_limit:
        reasons.append("DAILY_LOSS_LIMIT_REACHED")

    if isinstance(stop_distance_ticks, bool) or not isinstance(stop_distance_ticks, int) or stop_distance_ticks <= 0:
        raise FuturesPaperGateError("stop_distance_ticks must be a positive integer")

    fee = _decimal(fee_round_trip_per_contract, "fee_round_trip_per_contract")
    slippage = _decimal(slippage_ticks_per_side, "slippage_ticks_per_side")
    slippage = slippage.to_integral_value(rounding=ROUND_CEILING)
    price = _decimal(entry_price, "entry_price", positive=True)

    quantity_valid = isinstance(quantity, int) and not isinstance(quantity, bool) and quantity > 0
    if quantity_valid:
        try:
            contract.validate_quantity(quantity)
        except ValueError:
            reasons.append("INVALID_CONTRACT_QUANTITY")
    else:
        reasons.append("INVALID_CONTRACT_QUANTITY")

    entry_tick = contract.price_tick_for(price)
    if entry_tick is None or price % entry_tick != 0:
        reasons.append("ENTRY_PRICE_NOT_TICK_ALIGNED")

    monetary_tick_value = contract.tick_value_for(price)
    if monetary_tick_value is not None and contract.price_tick_bands:
        # A stop can cross into a wider tick band. Use the maximum verified
        # monetary tick value so candidate gating cannot understate stop risk.
        monetary_tick_value = max(
            band.tick * contract.price_cost
            for band in contract.price_tick_bands
        )
    if monetary_tick_value is not None and quantity_valid:
        estimated_risk = (
            Decimal(stop_distance_ticks) * monetary_tick_value * quantity
            + fee * quantity
            + Decimal("2") * slippage * monetary_tick_value * quantity
        )
        if estimated_risk > risk_budget:
            reasons.append("STOP_RISK_EXCEEDS_TRADE_BUDGET")
    else:
        reasons.append("CONTRACT_TICK_VALUE_UNCONFIRMED")

    if quantity_valid:
        try:
            required_margin = calculate_required_margin(contract, quantity, scenario.direction or "")
            if required_margin > margin_budget:
                reasons.append("MARGIN_EXCEEDS_AVAILABLE_BUDGET")
        except (ValueError, TypeError):
            reasons.append("CONTRACT_MARGIN_UNCONFIRMED_OR_QUANTITY_INVALID")

    if reasons:
        return FuturesPaperGateResult(
            False, "BLOCKED", tuple(dict.fromkeys(reasons)),
            required_margin, estimated_risk, risk_budget, margin_budget,
        )
    return FuturesPaperGateResult(
        True, "PAPER_ELIGIBLE", (), required_margin,
        estimated_risk, risk_budget, margin_budget,
    )
