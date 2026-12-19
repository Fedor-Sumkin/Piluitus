"""Conservative orchestration of Futures Research candidates into the PAPER ledger.

This is the first automated bridge between research signals and the deterministic
PAPER simulator. It has no broker/router dependency. Every missing or stale input
blocks the candidate; broker account snapshots are deliberately not consulted.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
from decimal import Decimal
from hashlib import sha256
from math import isfinite
from typing import Mapping

from futures.contracts import FuturesContractSpec
from futures.order_flow import OrderBookState
from futures.paper_coordinator import (
    FuturesIntegratedPaperDecision,
    evaluate_integrated_futures_paper_entry,
)
from futures.paper_execution import FuturesPaperExecutionReport, simulate_futures_market_order
from futures.paper_gate import FuturesPaperGatePolicy
from futures.paper_service import FuturesPaperCommitResult, FuturesPaperExecutionService
from futures.portfolio_risk import (
    FuturesPortfolioRiskPolicy,
    mark_to_market_portfolio,
)
from futures.portfolio_state import FuturesPaperStateStore
from futures.scenarios import FuturesScenario


class FuturesPaperPipelineError(ValueError):
    """Raised when a candidate cannot be processed safely."""


@dataclass(frozen=True, slots=True)
class FuturesPaperCandidate:
    candidate_id: str
    signal_time: datetime
    contract: FuturesContractSpec
    scenario: FuturesScenario
    quantity: int
    stop_distance_ticks: int
    fee_round_trip_per_contract: Decimal
    slippage_ticks_per_side: Decimal
    execution_fee_per_contract: Decimal
    adverse_selection_ticks: Decimal = Decimal("0")
    latency_ms: Decimal = Decimal("0")
    broker_commission_rate: Decimal = Decimal("0")
    observed_latency_ms: Decimal | None = None


@dataclass(frozen=True, slots=True)
class FuturesPaperPipelineResult:
    status: str
    reasons: tuple[str, ...]
    order_id: str | None
    decision: FuturesIntegratedPaperDecision | None
    report: FuturesPaperExecutionReport | None
    commit: FuturesPaperCommitResult | None


def _stable_order_id(candidate: FuturesPaperCandidate) -> str:
    material = "|".join((
        candidate.candidate_id.strip(),
        candidate.signal_time.astimezone(timezone.utc).isoformat(),
        candidate.contract.symbol,
        str(candidate.scenario.direction or ""),
    ))
    digest = sha256(material.encode("utf-8")).hexdigest()
    return f"paper-futures-{digest[:32]}"


class FuturesPaperPipeline:
    """Research -> portfolio gate -> depth simulator -> durable local PAPER ledger."""

    def __init__(
        self,
        *,
        store: FuturesPaperStateStore,
        gate_policy: FuturesPaperGatePolicy = FuturesPaperGatePolicy(),
        portfolio_policy: FuturesPortfolioRiskPolicy = FuturesPortfolioRiskPolicy(),
    ) -> None:
        if not isinstance(store, FuturesPaperStateStore):
            raise FuturesPaperPipelineError("store must be FuturesPaperStateStore")
        if not isinstance(gate_policy, FuturesPaperGatePolicy):
            raise FuturesPaperPipelineError("gate_policy must be FuturesPaperGatePolicy")
        if not isinstance(portfolio_policy, FuturesPortfolioRiskPolicy):
            raise FuturesPaperPipelineError("portfolio_policy must be FuturesPortfolioRiskPolicy")
        self.store = store
        self.gate_policy = gate_policy
        self.portfolio_policy = portfolio_policy
        self.execution = FuturesPaperExecutionService(store)

    def process_candidate(
        self,
        *,
        candidate: FuturesPaperCandidate,
        books: Mapping[str, OrderBookState],
        contracts: Mapping[str, FuturesContractSpec],
        exit_fee_per_contract: Mapping[str, Decimal | str | int | float],
        starting_equity: Decimal | str | int | float,
        session_start: datetime,
        session_end: datetime,
        today: date,
        session_open: bool,
        now_monotonic: float,
        max_book_age_sec: float = 1.5,
    ) -> FuturesPaperPipelineResult:
        """Evaluate one candidate and, only if eligible, simulate and persist it.

        Books must contain fresh CONTRACTS-unit snapshots for the candidate and
        every currently open PAPER position. Finam account holdings are never
        mixed into this local PAPER portfolio.
        """
        if not isinstance(candidate, FuturesPaperCandidate):
            raise FuturesPaperPipelineError("candidate must be FuturesPaperCandidate")
        if not isinstance(candidate.candidate_id, str) or not candidate.candidate_id.strip():
            raise FuturesPaperPipelineError("candidate_id is required")
        if not isinstance(candidate.signal_time, datetime) or candidate.signal_time.tzinfo is None:
            raise FuturesPaperPipelineError("signal_time must be a timezone-aware datetime")
        if not isinstance(candidate.contract, FuturesContractSpec):
            raise FuturesPaperPipelineError("candidate contract is invalid")
        if not isinstance(candidate.scenario, FuturesScenario):
            raise FuturesPaperPipelineError("candidate scenario is invalid")
        if not isinstance(session_start, datetime) or not isinstance(session_end, datetime):
            raise FuturesPaperPipelineError("session boundaries must be datetimes")
        if session_start.tzinfo is None or session_end.tzinfo is None:
            raise FuturesPaperPipelineError("session boundaries must be timezone-aware")
        if not isinstance(today, date) or isinstance(today, datetime):
            raise FuturesPaperPipelineError("today must be a date")
        if not isinstance(books, Mapping) or not isinstance(contracts, Mapping):
            raise FuturesPaperPipelineError("books and contracts must be mappings")
        if not isinstance(exit_fee_per_contract, Mapping):
            raise FuturesPaperPipelineError("exit_fee_per_contract must be a mapping")
        if session_end <= session_start:
            raise FuturesPaperPipelineError("session_end must be after session_start")
        if not isinstance(session_open, bool):
            raise FuturesPaperPipelineError("session_open must be boolean")
        if isinstance(now_monotonic, bool) or isinstance(max_book_age_sec, bool):
            raise FuturesPaperPipelineError("monotonic time or max_book_age_sec is invalid")
        try:
            now_monotonic = float(now_monotonic)
            max_book_age_sec = float(max_book_age_sec)
        except (TypeError, ValueError, OverflowError):
            raise FuturesPaperPipelineError("monotonic time or max_book_age_sec is invalid") from None
        if (
            not isfinite(now_monotonic) or now_monotonic < 0
            or not isfinite(max_book_age_sec) or max_book_age_sec <= 0
        ):
            raise FuturesPaperPipelineError("monotonic time or max_book_age_sec is invalid")

        order_id = _stable_order_id(candidate)
        existing_order = self.store.get_order(order_id)
        if existing_order is not None:
            if existing_order.status in self.store.TERMINAL_ORDER_STATUSES:
                return FuturesPaperPipelineResult(
                    "ALREADY_PROCESSED", ("CANDIDATE_LIFECYCLE_ALREADY_COMMITTED",),
                    order_id, None, None, None,
                )
            try:
                recovered = self.execution.recover_report(
                    spec=candidate.contract, order_id=order_id,
                )
            except ValueError as exc:
                return FuturesPaperPipelineResult(
                    "RECOVERY_BLOCKED",
                    (f"PAPER_ORDER_RECOVERY_FAILED:{type(exc).__name__}",),
                    order_id, None, None, None,
                )
            recovered_status = (
                "PAPER_FILLED" if recovered.report.status == "FILLED"
                else "PAPER_PARTIAL_CANCELLED" if recovered.report.status == "PARTIAL"
                else "PAPER_UNFILLED_CANCELLED"
            )
            return FuturesPaperPipelineResult(
                recovered_status, ("PAPER_EXECUTION_RECOVERED",),
                order_id, None, recovered.report, recovered,
            )

        # A previous process may have stopped before its report was fully committed.
        # Resolve one pending local PAPER order before evaluating any new candidate.
        pending_order = next(
            (
                order for order in self.store.list_orders()
                if order.status not in self.store.TERMINAL_ORDER_STATUSES
            ),
            None,
        )
        if pending_order is not None:
            pending_spec = (
                candidate.contract
                if candidate.contract.symbol.strip().upper() == pending_order.symbol.strip().upper()
                else contracts.get(pending_order.symbol)
            )
            if pending_spec is None:
                return FuturesPaperPipelineResult(
                    "RECOVERY_BLOCKED",
                    ("PAPER_ORDER_RECOVERY_CONTRACT_MISSING",),
                    pending_order.order_id, None, None, None,
                )
            try:
                recovered = self.execution.recover_report(
                    spec=pending_spec, order_id=pending_order.order_id,
                )
            except ValueError as exc:
                return FuturesPaperPipelineResult(
                    "RECOVERY_BLOCKED",
                    (f"PAPER_ORDER_RECOVERY_FAILED:{type(exc).__name__}",),
                    pending_order.order_id, None, None, None,
                )
            return FuturesPaperPipelineResult(
                "PAPER_RECOVERY_COMPLETED",
                ("PAPER_PENDING_ORDER_RECOVERED",),
                pending_order.order_id, None, recovered.report, recovered,
            )

        symbol = candidate.contract.symbol
        if str(candidate.scenario.symbol or "").strip().upper() != symbol.strip().upper():
            raise FuturesPaperPipelineError("candidate scenario and contract symbols differ")
        if candidate.scenario.direction not in {"BUY", "SELL"}:
            return FuturesPaperPipelineResult(
                "BLOCKED", ("SCENARIO_DIRECTION_UNAVAILABLE",), None, None, None, None
            )
        book = books.get(symbol)
        if book is None:
            return FuturesPaperPipelineResult(
                "BLOCKED", ("CANDIDATE_ORDER_BOOK_MISSING",), None, None, None, None
            )
        if not isinstance(book, OrderBookState):
            return FuturesPaperPipelineResult(
                "BLOCKED", ("CANDIDATE_BOOK_INVALID_OR_STALE",), None, None, None, None
            )
        if (
            not isinstance(book.symbol, str)
            or book.symbol.strip().upper() != symbol.strip().upper()
            or book.quantity_unit != "CONTRACTS"
        ):
            return FuturesPaperPipelineResult(
                "BLOCKED", ("CANDIDATE_BOOK_SYMBOL_OR_UNIT_INVALID",), None, None, None, None
            )
        if isinstance(book.received_monotonic, bool):
            return FuturesPaperPipelineResult(
                "BLOCKED", ("CANDIDATE_BOOK_INVALID_OR_STALE",), None, None, None, None
            )
        try:
            book_received = float(book.received_monotonic)
        except (TypeError, ValueError, OverflowError):
            book_received = float("nan")
        book_age = now_monotonic - book_received if isfinite(book_received) else float("nan")
        if (
            not book.is_snapshot or not book.valid
            or not isfinite(book_received) or book_received <= 0
            or not isfinite(book_age) or book_age < 0 or book_age > max_book_age_sec
        ):
            return FuturesPaperPipelineResult(
                "BLOCKED", ("CANDIDATE_BOOK_INVALID_OR_STALE",), None, None, None, None
            )

        entry_price = book.asks[0].price if candidate.scenario.direction == "BUY" else book.bids[0].price
        try:
            exit_fee = Decimal(str(exit_fee_per_contract[symbol]))
            fixed_round_trip_fee = Decimal(str(candidate.execution_fee_per_contract)) + exit_fee
            estimated_round_trip_fee = Decimal(str(candidate.fee_round_trip_per_contract))
            broker_rate = Decimal(str(candidate.broker_commission_rate))
            if (
                not exit_fee.is_finite() or exit_fee < 0
                or not broker_rate.is_finite() or broker_rate < 0 or broker_rate > 1
                or not estimated_round_trip_fee.is_finite()
                or estimated_round_trip_fee < fixed_round_trip_fee
                or (broker_rate == 0 and estimated_round_trip_fee != fixed_round_trip_fee)
            ):
                raise ValueError("fixed exchange fees and estimated broker turnover fee are inconsistent")
            if broker_rate and (
                candidate.contract.currency != "RUB"
                or not candidate.contract.has_verified_price_cost
                or candidate.contract.price_cost is None
            ):
                raise ValueError("verified RUB price_cost is required for broker turnover commission")
        except (KeyError, ArithmeticError, TypeError, ValueError):
            return FuturesPaperPipelineResult("BLOCKED", ("ROUND_TRIP_FEE_SCHEDULE_MISSING_OR_INCONSISTENT",), None, None, None, None)
        all_contracts = dict(contracts)
        all_contracts[symbol] = candidate.contract
        all_books = dict(books)
        all_books[symbol] = book

        try:
            ledger_snapshot = self.store.read_portfolio_snapshot(
                session_start=session_start, session_end=session_end,
            )
            stats = ledger_snapshot.session_risk_stats
            if stats is None:
                raise ValueError("session risk statistics are missing from the ledger snapshot")
            portfolio = mark_to_market_portfolio(
                store=self.store,
                ledger_snapshot=ledger_snapshot,
                contracts=all_contracts,
                books=all_books,
                exit_fee_per_contract=exit_fee_per_contract,
                starting_equity=starting_equity,
                broker_commission_rate=broker_rate,
                now_monotonic=now_monotonic,
                max_book_age_sec=max_book_age_sec,
            )
            decision = evaluate_integrated_futures_paper_entry(
                contract=candidate.contract,
                scenario=candidate.scenario,
                quantity=candidate.quantity,
                entry_price=entry_price,
                stop_distance_ticks=candidate.stop_distance_ticks,
                fee_round_trip_per_contract=candidate.fee_round_trip_per_contract,
                slippage_ticks_per_side=(
                    candidate.slippage_ticks_per_side + candidate.adverse_selection_ticks
                ),
                portfolio_snapshot=portfolio,
                daily_realized_pnl=stats.realized_pnl,
                consecutive_losses=stats.consecutive_losses,
                session_open=session_open,
                market_data_fresh=True,
                today=today,
                gate_policy=self.gate_policy,
                portfolio_policy=self.portfolio_policy,
            )
        except (ValueError, ArithmeticError, KeyError) as exc:
            return FuturesPaperPipelineResult(
                "BLOCKED", (f"RISK_EVALUATION_FAILED:{type(exc).__name__}",),
                None, None, None, None,
            )

        if not decision.eligible:
            return FuturesPaperPipelineResult(
                "BLOCKED", decision.reasons, None, decision, None, None
            )

        try:
            report = simulate_futures_market_order(
                spec=candidate.contract,
                book=book,
                side=candidate.scenario.direction,
                quantity=candidate.quantity,
                fee_per_contract=candidate.execution_fee_per_contract,
                now_monotonic=now_monotonic,
                latency_ms=(
                    candidate.observed_latency_ms
                    if candidate.observed_latency_ms is not None
                    else candidate.latency_ms
                ),
                configured_latency_ms=candidate.latency_ms,
                adverse_selection_ticks=candidate.adverse_selection_ticks,
                slippage_ticks=candidate.slippage_ticks_per_side,
                max_book_age_sec=max_book_age_sec,
                broker_commission_rate=broker_rate,
            )
            committed = self.execution.commit_report(
                spec=candidate.contract, order_id=order_id, report=report
            )
        except (ValueError, ArithmeticError) as exc:
            return FuturesPaperPipelineResult(
                "EXECUTION_REJECTED", (f"PAPER_EXECUTION_REJECTED:{type(exc).__name__}",),
                order_id, decision, None, None,
            )

        status = "PAPER_FILLED" if report.status == "FILLED" else (
            "PAPER_PARTIAL_CANCELLED" if report.status == "PARTIAL" else "PAPER_UNFILLED_CANCELLED"
        )
        return FuturesPaperPipelineResult(
            status, (report.reason,), order_id, decision, report, committed
        )
