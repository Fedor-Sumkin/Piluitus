"""Shared, deterministic execution-cost and PAPER PnL calculations.

The module is deliberately pure: it has no broker, storage, market-data or strategy
dependencies. Execution and risk controls use the same arithmetic so that a
position's estimated net PnL and its cost-adjusted stop risk cannot drift apart.
"""
from __future__ import annotations

import math


def calculate_paper_round_trip_pnl(
    entry_price: float,
    exit_price: float,
    share_qty: int,
    side: str,
    commission_pct_per_side: float,
    entry_commission: float = 0.0,
) -> tuple[float, float, float, float]:
    """Return gross PnL, exit fee, total fees and net PnL after both sides."""
    values = (entry_price, exit_price, commission_pct_per_side, entry_commission)
    if side not in {"BUY", "SELL"} or share_qty <= 0:
        raise ValueError("Для PAPER PnL нужны BUY/SELL и положительное количество акций.")
    if not all(math.isfinite(float(value)) for value in values):
        raise ValueError("Параметры PAPER PnL должны быть конечными числами.")
    entry, exit_, fee_pct, entry_fee = (float(value) for value in values)
    if entry <= 0.0 or exit_ <= 0.0 or fee_pct < 0.0 or entry_fee < 0.0:
        raise ValueError("Цена должна быть положительной, комиссия — неотрицательной.")
    sign = 1 if side == "BUY" else -1
    gross_pnl = (exit_ - entry) * int(share_qty) * sign
    exit_commission = exit_ * int(share_qty) * fee_pct / 100.0
    total_commission = entry_fee + exit_commission
    return gross_pnl, exit_commission, total_commission, gross_pnl - total_commission


def apply_adverse_slippage(
    price: float,
    transaction_side: str,
    slippage_bps: float,
    *,
    enabled: bool = True,
) -> float:
    """Apply adverse slippage to a previously selected executable price."""
    if not enabled:
        return price
    try:
        bps = float(slippage_bps)
        raw_price = float(price)
    except (TypeError, ValueError, OverflowError):
        return price
    if not math.isfinite(bps) or bps <= 0.0:
        return price
    if transaction_side not in {"BUY", "SELL"}:
        raise ValueError("Для проскальзывания требуется сторона BUY или SELL.")
    factor = min(100.0, max(0.0, bps)) / 10_000.0
    adjusted = raw_price * (1.0 + factor if transaction_side == "BUY" else 1.0 - factor)
    return adjusted if math.isfinite(adjusted) and adjusted > 0.0 else price


def calculate_stop_risk_with_costs(
    *,
    entry_price: float,
    stop_price: float,
    quantity: int,
    side: str,
    paper_mode: bool,
    commission_pct_per_side: float = 0.0,
    slippage_bps: float = 0.0,
    entry_commission_rub: float | None = None,
) -> float:
    """Estimate loss at stop, including both PAPER commission sides and exit slippage.

    LIVE sizing intentionally retains the historical gross stop-distance model.
    Invalid geometry or non-finite inputs fail closed with infinity.
    """
    try:
        entry = float(entry_price)
        stop = float(stop_price)
        qty = int(quantity)
    except (TypeError, ValueError, OverflowError):
        return math.inf
    direction = str(side or "").strip().upper()
    if (
        not math.isfinite(entry) or not math.isfinite(stop)
        or entry <= 0.0 or stop <= 0.0 or qty <= 0
        or direction not in {"BUY", "SELL"}
    ):
        return math.inf

    if paper_mode:
        try:
            fee_pct = min(1.0, max(0.0, float(commission_pct_per_side)))
            slip_bps = min(100.0, max(0.0, float(slippage_bps)))
        except (TypeError, ValueError, OverflowError):
            return math.inf
        if not math.isfinite(fee_pct) or not math.isfinite(slip_bps):
            return math.inf
        exit_side = "SELL" if direction == "BUY" else "BUY"
        exit_price = apply_adverse_slippage(stop, exit_side, slip_bps)
        if entry_commission_rub is None:
            entry_fee = entry * qty * fee_pct / 100.0
        else:
            try:
                entry_fee = max(0.0, float(entry_commission_rub))
            except (TypeError, ValueError, OverflowError):
                return math.inf
            if not math.isfinite(entry_fee):
                return math.inf
        try:
            gross, exit_fee, _total_fee, _net = calculate_paper_round_trip_pnl(
                entry, exit_price, qty, direction, fee_pct, entry_fee
            )
        except (TypeError, ValueError, OverflowError):
            return math.inf
        gross_loss = -gross
        total = gross_loss + entry_fee + exit_fee
        return total if math.isfinite(total) and gross_loss >= 0.0 else math.inf

    gross_loss = (entry - stop) * qty if direction == "BUY" else (stop - entry) * qty
    return gross_loss if math.isfinite(gross_loss) and gross_loss >= 0.0 else math.inf
