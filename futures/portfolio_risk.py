"""Conservative futures PAPER mark-to-market and portfolio risk controls.

This module consumes durable local positions and explicit fresh contract books.
It has no broker or order-routing dependency and fails closed on missing marks.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from math import isfinite
from typing import Mapping

from futures.contracts import FuturesContractSpec
from futures.economics import (
    PAPER_ACCOUNT_CURRENCY,
    calculate_gross_pnl,
    calculate_required_margin,
)
from futures.order_flow import OrderBookState
from futures.portfolio_state import FuturesPaperLedgerSnapshot, FuturesPaperStateStore


class FuturesPortfolioRiskError(ValueError):
    """Raised when portfolio risk cannot be measured from verified inputs."""


def _decimal(value: object, name: str, *, positive: bool = False) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise FuturesPortfolioRiskError(f"{name} must be numeric") from None
    if not result.is_finite() or (result <= 0 if positive else result < 0):
        qualifier = "positive" if positive else "non-negative"
        raise FuturesPortfolioRiskError(f"{name} must be finite and {qualifier}")
    return result


def _signed_decimal(value: object, name: str) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise FuturesPortfolioRiskError(f"{name} must be numeric") from None
    if not result.is_finite():
        raise FuturesPortfolioRiskError(f"{name} must be finite")
    return result


@dataclass(frozen=True, slots=True)
class FuturesPositionMark:
    symbol: str
    side: str
    quantity: int
    mark_price: Decimal
    gross_unrealized_pnl: Decimal
    net_unrealized_pnl: Decimal
    estimated_exit_fee: Decimal
    margin_reserved: Decimal


@dataclass(frozen=True, slots=True)
class FuturesPortfolioSnapshot:
    positions: tuple[FuturesPositionMark, ...]
    realized_pnl: Decimal
    gross_unrealized_pnl: Decimal
    net_unrealized_pnl: Decimal
    fees_paid: Decimal
    margin_reserved: Decimal
    equity: Decimal
    available_equity: Decimal
    margin_utilization: Decimal


@dataclass(frozen=True, slots=True)
class FuturesPortfolioRiskPolicy:
    max_margin_utilization_pct: Decimal = Decimal("0.25")
    max_daily_loss_pct: Decimal = Decimal("0.03")
    max_consecutive_losses: int = 5
    max_open_positions: int = 3
    daily_loss_reference_equity: Decimal | None = None


@dataclass(frozen=True, slots=True)
class FuturesPortfolioRiskDecision:
    allowed: bool
    blockers: tuple[str, ...]
    daily_loss_limit: Decimal
    margin_limit: Decimal
    position_count: int


def mark_to_market_portfolio(
    *,
    store: FuturesPaperStateStore,
    contracts: Mapping[str, FuturesContractSpec],
    books: Mapping[str, OrderBookState],
    exit_fee_per_contract: Mapping[str, Decimal | str | int | float],
    starting_equity: Decimal | str | int | float,
    now_monotonic: float,
    max_book_age_sec: float = 1.5,
    broker_commission_rate: Decimal | str | int | float = Decimal("0"),
    ledger_snapshot: FuturesPaperLedgerSnapshot | None = None,
) -> FuturesPortfolioSnapshot:
    """Value longs at best bid and shorts at best ask; never use mid-price."""
    capital = _decimal(starting_equity, "starting_equity", positive=True)
    broker_rate = _decimal(broker_commission_rate, "broker_commission_rate")
    if broker_rate > 1:
        raise FuturesPortfolioRiskError("broker_commission_rate must be in [0, 1]")
    if not isfinite(float(now_monotonic)) or not isfinite(float(max_book_age_sec)) or max_book_age_sec <= 0:
        raise FuturesPortfolioRiskError("monotonic time and max_book_age_sec must be finite and valid")

    if ledger_snapshot is None:
        ledger_snapshot = store.read_portfolio_snapshot()
    if not isinstance(ledger_snapshot, FuturesPaperLedgerSnapshot):
        raise FuturesPortfolioRiskError("a valid immutable PAPER ledger snapshot is required")
    positions = ledger_snapshot.positions
    marks: list[FuturesPositionMark] = []
    for position in positions:
        symbol = position.symbol
        spec = contracts.get(symbol)
        book = books.get(symbol)
        if spec is None or spec.symbol != symbol:
            raise FuturesPortfolioRiskError(f"{symbol}: verified contract specification is missing")
        if spec.currency != PAPER_ACCOUNT_CURRENCY:
            raise FuturesPortfolioRiskError(
                f"{symbol}: {spec.currency} PnL cannot be added to the RUB PAPER account without verified FX conversion"
            )
        if book is None or book.symbol != symbol:
            raise FuturesPortfolioRiskError(f"{symbol}: matching order book is missing")
        if book.quantity_unit != "CONTRACTS":
            raise FuturesPortfolioRiskError(f"{symbol}: book quantity unit must be CONTRACTS")
        if not book.is_snapshot or not book.valid:
            raise FuturesPortfolioRiskError(f"{symbol}: valid reconstructed book snapshot is required")
        age = now_monotonic - book.received_monotonic
        if book.received_monotonic <= 0 or age < 0 or age > max_book_age_sec:
            raise FuturesPortfolioRiskError(f"{symbol}: order book is stale or receive time is invalid")
        bid, ask = book.bids[0].price, book.asks[0].price
        bid_tick = spec.price_tick_for(bid)
        ask_tick = spec.price_tick_for(ask)
        if bid_tick is None or ask_tick is None or bid % bid_tick or ask % ask_tick:
            raise FuturesPortfolioRiskError(f"{symbol}: best quote is not aligned to its verified price tick band")
        mark = bid if position.side == "BUY" else ask
        try:
            gross = calculate_gross_pnl(
                spec, position.average_entry_price, mark, position.quantity, position.side
            )
            fee_per_contract = _decimal(exit_fee_per_contract[symbol], f"{symbol}.exit_fee_per_contract")
            broker_exit_fee = Decimal(0)
            if broker_rate:
                if (
                    spec.currency != PAPER_ACCOUNT_CURRENCY
                    or not spec.has_verified_price_cost
                    or spec.price_cost is None or spec.price_cost <= 0
                ):
                    raise FuturesPortfolioRiskError(
                        f"{symbol}: verified RUB price_cost is required for broker turnover commission"
                    )
                broker_exit_fee = mark * spec.price_cost * Decimal(position.quantity) * broker_rate
        except KeyError:
            raise FuturesPortfolioRiskError(f"{symbol}: explicit exit fee is missing") from None
        exit_fee = fee_per_contract * position.quantity + broker_exit_fee
        net = gross - position.entry_fees_remaining - exit_fee
        marks.append(FuturesPositionMark(
            symbol=symbol, side=position.side, quantity=position.quantity,
            mark_price=mark, gross_unrealized_pnl=gross,
            net_unrealized_pnl=net, estimated_exit_fee=exit_fee,
            margin_reserved=calculate_required_margin(spec, position.quantity, position.side),
        ))

    gross_unrealized = sum((p.gross_unrealized_pnl for p in marks), Decimal(0))
    net_unrealized = sum((p.net_unrealized_pnl for p in marks), Decimal(0))
    margin = sum((p.margin_reserved for p in marks), Decimal(0))
    equity = capital + ledger_snapshot.realized_pnl + net_unrealized
    if equity <= 0:
        utilization = Decimal("Infinity")
        available = equity - margin
    else:
        utilization = margin / equity
        available = equity - margin
    return FuturesPortfolioSnapshot(
        positions=tuple(marks), realized_pnl=ledger_snapshot.realized_pnl,
        gross_unrealized_pnl=gross_unrealized,
        net_unrealized_pnl=net_unrealized,
        fees_paid=ledger_snapshot.fees_total, margin_reserved=margin,
        equity=equity, available_equity=available,
        margin_utilization=utilization,
    )


def _validate_risk_snapshot(snapshot: FuturesPortfolioSnapshot) -> None:
    """Reject malformed or internally inconsistent snapshots before risk decisions."""
    if not isinstance(snapshot, FuturesPortfolioSnapshot):
        raise FuturesPortfolioRiskError("a valid portfolio risk snapshot is required")
    if not isinstance(snapshot.positions, tuple):
        raise FuturesPortfolioRiskError("portfolio positions must be an immutable tuple")
    signed_fields = ("realized_pnl", "gross_unrealized_pnl", "net_unrealized_pnl", "equity", "available_equity")
    values: dict[str, Decimal] = {}
    for field in signed_fields:
        values[field] = _signed_decimal(getattr(snapshot, field), field)
    for field in ("fees_paid", "margin_reserved"):
        values[field] = _decimal(getattr(snapshot, field), field)
    gross_total = Decimal(0)
    net_total = Decimal(0)
    margin_total = Decimal(0)
    seen_symbols: set[str] = set()
    for index, position in enumerate(snapshot.positions):
        if not isinstance(position, FuturesPositionMark):
            raise FuturesPortfolioRiskError(f"positions[{index}] is not a valid position mark")
        if (
            not isinstance(position.symbol, str)
            or not position.symbol.strip()
            or position.symbol != position.symbol.strip()
        ):
            raise FuturesPortfolioRiskError(f"positions[{index}].symbol is invalid")
        if position.symbol in seen_symbols:
            raise FuturesPortfolioRiskError(f"duplicate portfolio position symbol: {position.symbol}")
        seen_symbols.add(position.symbol)
        if position.side not in {"BUY", "SELL"}:
            raise FuturesPortfolioRiskError(f"positions[{index}].side is invalid")
        if isinstance(position.quantity, bool) or not isinstance(position.quantity, int) or position.quantity <= 0:
            raise FuturesPortfolioRiskError(f"positions[{index}].quantity must be a positive integer")
        _decimal(position.mark_price, f"positions[{index}].mark_price", positive=True)
        gross = _signed_decimal(position.gross_unrealized_pnl, f"positions[{index}].gross_unrealized_pnl")
        net = _signed_decimal(position.net_unrealized_pnl, f"positions[{index}].net_unrealized_pnl")
        margin = _decimal(position.margin_reserved, f"positions[{index}].margin_reserved")
        _decimal(position.estimated_exit_fee, f"positions[{index}].estimated_exit_fee")
        gross_total += gross
        net_total += net
        margin_total += margin
    if gross_total != values["gross_unrealized_pnl"]:
        raise FuturesPortfolioRiskError("portfolio gross unrealized PnL does not match position marks")
    if net_total != values["net_unrealized_pnl"]:
        raise FuturesPortfolioRiskError("portfolio net unrealized PnL does not match position marks")
    if margin_total != values["margin_reserved"]:
        raise FuturesPortfolioRiskError("portfolio margin does not match position marks")
    if values["available_equity"] != values["equity"] - values["margin_reserved"]:
        raise FuturesPortfolioRiskError("portfolio available equity is inconsistent")
    try:
        utilization = Decimal(str(snapshot.margin_utilization))
    except (InvalidOperation, TypeError, ValueError):
        raise FuturesPortfolioRiskError("margin_utilization must be numeric") from None
    if utilization.is_nan() or utilization < 0:
        raise FuturesPortfolioRiskError("margin_utilization must be non-negative")
    if values["equity"] > 0:
        if not utilization.is_finite() or utilization != values["margin_reserved"] / values["equity"]:
            raise FuturesPortfolioRiskError("portfolio margin utilization is inconsistent")
    elif utilization != Decimal("Infinity"):
        raise FuturesPortfolioRiskError("depleted portfolio must have infinite margin utilization")

def evaluate_portfolio_risk(
    *,
    snapshot: FuturesPortfolioSnapshot,
    daily_realized_pnl: Decimal | str | int | float,
    consecutive_losses: int,
    policy: FuturesPortfolioRiskPolicy = FuturesPortfolioRiskPolicy(),
) -> FuturesPortfolioRiskDecision:
    """Evaluate portfolio-wide limits before any additional PAPER entry."""
    if not isinstance(policy, FuturesPortfolioRiskPolicy):
        raise FuturesPortfolioRiskError("a valid portfolio risk policy is required")
    _validate_risk_snapshot(snapshot)
    daily_pnl = _signed_decimal(daily_realized_pnl, "daily_realized_pnl")
    margin_pct = _decimal(policy.max_margin_utilization_pct, "max_margin_utilization_pct", positive=True)
    daily_pct = _decimal(policy.max_daily_loss_pct, "max_daily_loss_pct", positive=True)
    if margin_pct > 1 or daily_pct > 1:
        raise FuturesPortfolioRiskError("risk percentages must be fractions in (0, 1]")
    if isinstance(consecutive_losses, bool) or not isinstance(consecutive_losses, int) or consecutive_losses < 0:
        raise FuturesPortfolioRiskError("consecutive_losses must be a non-negative integer")
    if (
        isinstance(policy.max_consecutive_losses, bool)
        or not isinstance(policy.max_consecutive_losses, int)
        or policy.max_consecutive_losses <= 0
    ):
        raise FuturesPortfolioRiskError("max_consecutive_losses must be a positive integer")
    if (
        isinstance(policy.max_open_positions, bool)
        or not isinstance(policy.max_open_positions, int)
        or policy.max_open_positions <= 0
    ):
        raise FuturesPortfolioRiskError("max_open_positions must be a positive integer")

    daily_reference = (
        snapshot.equity
        if policy.daily_loss_reference_equity is None
        else _decimal(policy.daily_loss_reference_equity, "daily_loss_reference_equity", positive=True)
    )
    daily_limit = daily_reference * daily_pct
    margin_limit = snapshot.equity * margin_pct
    blockers: list[str] = []
    if snapshot.equity <= 0:
        blockers.append("PORTFOLIO_EQUITY_DEPLETED")
    if snapshot.margin_reserved > margin_limit:
        blockers.append("PORTFOLIO_MARGIN_LIMIT_REACHED")
    if max(Decimal(0), -daily_pnl) >= daily_limit:
        blockers.append("DAILY_LOSS_LIMIT_REACHED")
    if consecutive_losses >= policy.max_consecutive_losses:
        blockers.append("LOSS_STREAK_LIMIT_REACHED")
    if len(snapshot.positions) >= policy.max_open_positions:
        blockers.append("MAX_OPEN_POSITIONS_REACHED")
    return FuturesPortfolioRiskDecision(
        allowed=not blockers, blockers=tuple(blockers),
        daily_loss_limit=daily_limit, margin_limit=margin_limit,
        position_count=len(snapshot.positions),
    )
