"""Integrated futures PAPER entry gate using durable portfolio state and live marks.

This remains a pure decision layer: it never creates orders or calls a broker.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import date
from datetime import datetime
from decimal import Decimal
from typing import Mapping

from futures.contracts import FuturesContractSpec
from futures.order_flow import OrderBookState
from futures.paper_gate import (
    FuturesPaperGatePolicy,
    FuturesPaperGateResult,
    FuturesPaperRiskState,
    evaluate_futures_paper_candidate,
)
from futures.portfolio_risk import (
    FuturesPortfolioRiskDecision,
    FuturesPortfolioRiskPolicy,
    FuturesPortfolioSnapshot,
    evaluate_portfolio_risk,
    mark_to_market_portfolio,
)
from futures.portfolio_state import FuturesPaperStateStore
from futures.scenarios import FuturesScenario
from futures.reconciliation import (
    FuturesAccountSnapshot,
    reconcile_futures_account,
)


@dataclass(frozen=True, slots=True)
class FuturesIntegratedPaperDecision:
    eligible: bool
    status: str
    reasons: tuple[str, ...]
    candidate: FuturesPaperGateResult
    portfolio: FuturesPortfolioRiskDecision
    projected_margin_reserved: Decimal
    projected_position_count: int


def evaluate_integrated_futures_paper_entry(
    *,
    contract: FuturesContractSpec,
    scenario: FuturesScenario,
    quantity: int,
    entry_price: Decimal | str | int | float,
    stop_distance_ticks: int,
    fee_round_trip_per_contract: Decimal | str | int | float,
    slippage_ticks_per_side: Decimal | str | int | float,
    portfolio_snapshot: FuturesPortfolioSnapshot,
    daily_realized_pnl: Decimal | str | int | float,
    consecutive_losses: int,
    session_open: bool,
    market_data_fresh: bool,
    today: date,
    gate_policy: FuturesPaperGatePolicy = FuturesPaperGatePolicy(),
    portfolio_policy: FuturesPortfolioRiskPolicy = FuturesPortfolioRiskPolicy(),
) -> FuturesIntegratedPaperDecision:
    """Combine candidate-level economics with account-level projected risk."""
    if not isinstance(session_open, bool) or not isinstance(market_data_fresh, bool):
        raise ValueError("session_open and market_data_fresh must be booleans")

    realized_daily_pnl = Decimal(str(daily_realized_pnl))
    if not realized_daily_pnl.is_finite() or not portfolio_snapshot.net_unrealized_pnl.is_finite():
        raise ValueError("daily and unrealized portfolio PnL must be finite")
    # Include open-position losses in the daily stop. Open gains do not enlarge
    # the loss budget; older open positions may make this check more conservative.
    daily_risk_pnl = realized_daily_pnl + min(
        Decimal(0), portfolio_snapshot.net_unrealized_pnl
    )
    portfolio_decision = evaluate_portfolio_risk(
        snapshot=portfolio_snapshot,
        daily_realized_pnl=daily_risk_pnl,
        consecutive_losses=consecutive_losses,
        policy=portfolio_policy,
    )
    existing = next(
        (position for position in portfolio_snapshot.positions if position.symbol == contract.symbol),
        None,
    )
    candidate_policy = replace(
        gate_policy,
        max_margin_utilization_pct=portfolio_policy.max_margin_utilization_pct,
    )
    risk_state = FuturesPaperRiskState(
        equity=portfolio_snapshot.equity,
        available_margin=max(Decimal(0), portfolio_snapshot.available_equity),
        daily_realized_pnl=daily_risk_pnl,
        daily_loss_limit_pct=portfolio_policy.max_daily_loss_pct,
        consecutive_losses=consecutive_losses,
        max_consecutive_losses=portfolio_policy.max_consecutive_losses,
        session_open=session_open,
        market_data_fresh=market_data_fresh,
        daily_loss_reference_equity=portfolio_policy.daily_loss_reference_equity,
    )
    candidate = evaluate_futures_paper_candidate(
        contract=contract,
        scenario=scenario,
        quantity=quantity,
        entry_price=entry_price,
        stop_distance_ticks=stop_distance_ticks,
        fee_round_trip_per_contract=fee_round_trip_per_contract,
        slippage_ticks_per_side=slippage_ticks_per_side,
        risk=risk_state,
        today=today,
        policy=candidate_policy,
    )

    reasons = list(candidate.reasons)
    reasons.extend(portfolio_decision.blockers)
    projected_margin = portfolio_snapshot.margin_reserved + (candidate.required_margin or Decimal(0))
    projected_positions = len(portfolio_snapshot.positions) + (0 if existing else 1)

    if existing is not None and existing.side != scenario.direction:
        reasons.append("OPEN_POSITION_OPPOSITE_DIRECTION")
    if portfolio_snapshot.equity <= 0:
        reasons.append("PORTFOLIO_EQUITY_DEPLETED")
    elif projected_margin > portfolio_snapshot.equity * portfolio_policy.max_margin_utilization_pct:
        reasons.append("PROJECTED_PORTFOLIO_MARGIN_LIMIT_EXCEEDED")
    if projected_positions > portfolio_policy.max_open_positions:
        reasons.append("PROJECTED_MAX_OPEN_POSITIONS_EXCEEDED")
    if portfolio_snapshot.available_equity <= 0:
        reasons.append("PORTFOLIO_AVAILABLE_EQUITY_DEPLETED")

    unique_reasons = tuple(dict.fromkeys(reasons))
    return FuturesIntegratedPaperDecision(
        eligible=not unique_reasons,
        status="PAPER_ELIGIBLE" if not unique_reasons else "BLOCKED",
        reasons=unique_reasons,
        candidate=candidate,
        portfolio=portfolio_decision,
        projected_margin_reserved=projected_margin,
        projected_position_count=projected_positions,
    )


def build_integrated_futures_paper_decision(
    *,
    store: FuturesPaperStateStore,
    contracts: Mapping[str, FuturesContractSpec],
    books: Mapping[str, OrderBookState],
    exit_fee_per_contract: Mapping[str, Decimal | str | int | float],
    starting_equity: Decimal | str | int | float,
    now_monotonic: float,
    max_book_age_sec: float = 1.5,
    session_start: datetime,
    session_end: datetime,
    account_snapshot: FuturesAccountSnapshot | None = None,
    reconciliation_now: datetime | None = None,
    **entry_args,
) -> FuturesIntegratedPaperDecision:
    """Build fresh marks and derive session risk from durable completed trades."""
    ledger_snapshot = store.read_portfolio_snapshot(
        session_start=session_start, session_end=session_end,
    )
    session_stats = ledger_snapshot.session_risk_stats
    if session_stats is None:
        raise ValueError("session risk statistics are missing from the ledger snapshot")
    snapshot = mark_to_market_portfolio(
        store=store,
        ledger_snapshot=ledger_snapshot,
        contracts=contracts,
        books=books,
        exit_fee_per_contract=exit_fee_per_contract,
        starting_equity=starting_equity,
        now_monotonic=now_monotonic,
        max_book_age_sec=max_book_age_sec,
    )
    entry_args["daily_realized_pnl"] = session_stats.realized_pnl
    entry_args["consecutive_losses"] = session_stats.consecutive_losses
    decision = evaluate_integrated_futures_paper_entry(
        portfolio_snapshot=snapshot,
        **entry_args,
    )
    if account_snapshot is None or reconciliation_now is None:
        reconciliation_reasons = ("ACCOUNT_RECONCILIATION_REQUIRED",)
        store.record_reconciliation(
            source="MISSING_SNAPSHOT",
            trusted=False,
            consistent=False,
            reasons=reconciliation_reasons,
            observed_at=None,
        )
    else:
        reconciliation = reconcile_futures_account(
            store=store, snapshot=account_snapshot, now=reconciliation_now
        )
        reconciliation_reasons = reconciliation.reasons
        store.record_reconciliation(
            source=account_snapshot.source,
            trusted=reconciliation.trusted,
            consistent=reconciliation.consistent,
            reasons=reconciliation.reasons,
            observed_at=reconciliation.observed_at,
            attempted_at=reconciliation_now,
        )
        if not reconciliation.trusted:
            reconciliation_reasons = tuple(dict.fromkeys(
                (*reconciliation_reasons, "ACCOUNT_SNAPSHOT_UNTRUSTED")
            ))
    if reconciliation_reasons:
        reasons = tuple(dict.fromkeys((*decision.reasons, *reconciliation_reasons)))
        return FuturesIntegratedPaperDecision(
            eligible=False, status="BLOCKED", reasons=reasons,
            candidate=decision.candidate, portfolio=decision.portfolio,
            projected_margin_reserved=decision.projected_margin_reserved,
            projected_position_count=decision.projected_position_count,
        )
    return decision
