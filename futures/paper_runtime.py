"""Fail-closed runtime adapter joining Research Shadow, contract registry and PAPER.

The adapter only uses normalized Research Shadow books and verified registered
contract specs. All economics, sizing and session/risk inputs remain explicit.
It has no broker/router dependency and is not started by the application runtime.
"""
from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from typing import Mapping

from futures.contract_registry import FuturesContractRegistry
from futures.contracts import FuturesContractSpec
from futures.order_flow import OrderBookState
from futures.paper_pipeline import FuturesPaperPipelineResult
from futures.paper_gate import FuturesPaperGatePolicy
from futures.portfolio_risk import FuturesPortfolioRiskPolicy, mark_to_market_portfolio
from futures.paper_policy import (
    FuturesPaperPolicyError,
    FuturesPaperRiskConfig,
    calculate_futures_paper_position_size,
)
from futures.research import FuturesResearchObservation, FuturesResearchShadow
from futures.research_paper_bridge import FuturesResearchPaperBridge
from futures.session_calendar import FuturesSessionCalendar


class FuturesPaperRuntime:
    """Explicitly invoked Research -> verified inputs -> PAPER pipeline adapter."""

    def __init__(
        self,
        *,
        research: FuturesResearchShadow,
        registry: FuturesContractRegistry,
        bridge: FuturesResearchPaperBridge,
        max_book_age_sec: float = 1.5,
        paper_policy_config: Mapping[str, object] | None = None,
        session_calendars: Mapping[str, object] | None = None,
    ) -> None:
        if max_book_age_sec <= 0:
            raise ValueError("max_book_age_sec must be positive")
        self.research = research
        self.registry = registry
        self.bridge = bridge
        self.max_book_age_sec = float(max_book_age_sec)
        self.session_calendar = FuturesSessionCalendar(session_calendars or {})
        if paper_policy_config is None:
            from config import get_futures_paper_config
            paper_policy_config = get_futures_paper_config()
        self.policy_error: str | None = None
        try:
            self.paper_policy = FuturesPaperRiskConfig.from_mapping(paper_policy_config)
        except FuturesPaperPolicyError as exc:
            self.paper_policy = None
            self.policy_error = str(exc)
        self.ledger_audit_issues: tuple[str, ...] = ()
        if self.paper_policy is not None and self.paper_policy.enabled:
            try:
                audit = self.bridge.pipeline.store.audit_ledger()
                if not audit.consistent:
                    self.ledger_audit_issues = audit.issues or ("LEDGER_AUDIT_FAILED",)
            except Exception as exc:
                self.ledger_audit_issues = (f"LEDGER_AUDIT_ERROR:{type(exc).__name__}",)
            policy = self.paper_policy
            self.bridge.pipeline.gate_policy = FuturesPaperGatePolicy(
                max_risk_per_trade_pct=policy.risk_per_trade_pct,
                max_margin_utilization_pct=policy.max_margin_utilization_pct,
            )
            self.bridge.pipeline.portfolio_policy = FuturesPortfolioRiskPolicy(
                max_margin_utilization_pct=policy.max_margin_utilization_pct,
                max_daily_loss_pct=policy.max_daily_loss_pct,
                max_consecutive_losses=policy.max_consecutive_losses,
                max_open_positions=policy.max_open_positions,
                daily_loss_reference_equity=policy.starting_equity,
            )

    def process_observation(
        self,
        observation: FuturesResearchObservation,
        *,
        signal_time: datetime,
        calendar_now: datetime | None = None,
        quantity: int,
        stop_distance_ticks: int,
        fee_round_trip_per_contract: Decimal | str | int | float,
        slippage_ticks_per_side: Decimal | str | int | float,
        execution_fee_per_contract: Decimal | str | int | float,
        books: Mapping[str, OrderBookState],
        contracts: Mapping[str, FuturesContractSpec],
        exit_fee_per_contract: Mapping[str, Decimal | str | int | float],
        starting_equity: Decimal | str | int | float,
        session_start: datetime | None = None,
        session_end: datetime | None = None,
        today: date | None = None,
        session_open: bool | None = None,
        now_monotonic: float,
        adverse_selection_ticks: Decimal | str | int | float = Decimal("0"),
        latency_ms: Decimal | str | int | float = Decimal("0"),
        observed_latency_ms: Decimal | str | int | float | None = None,
    ) -> FuturesPaperPipelineResult:
        """Process only if registry facts and the current normalized book agree."""
        if self.policy_error is not None:
            return FuturesPaperPipelineResult(
                "BLOCKED", ("FUTURES_PAPER_POLICY_INVALID",), None, None, None, None
            )
        if self.paper_policy is None or not self.paper_policy.enabled:
            return FuturesPaperPipelineResult(
                "BLOCKED", ("FUTURES_PAPER_DISABLED",), None, None, None, None
            )
        if self.ledger_audit_issues:
            return FuturesPaperPipelineResult(
                "BLOCKED",
                ("FUTURES_PAPER_LEDGER_INCONSISTENT", *self.ledger_audit_issues),
                None, None, None, None,
            )

        flow = getattr(observation, "order_flow", None)
        if flow is None or getattr(flow, "valid", False) is not True:
            return FuturesPaperPipelineResult(
                "BLOCKED", ("ORDER_FLOW_INVALID",), None, None, None, None
            )
        if (
            getattr(flow, "quantity_unit", None) != "CONTRACTS"
            or getattr(flow, "trade_quantity_unit", None) != "CONTRACTS"
        ):
            return FuturesPaperPipelineResult(
                "BLOCKED", ("PAPER_ORDER_FLOW_UNITS_UNVERIFIED",), None, None, None, None
            )

        symbol = str(getattr(observation, "symbol", "") or "").strip().upper()
        spec = self.registry.get(symbol)
        if spec is None:
            return FuturesPaperPipelineResult(
                "BLOCKED", ("CONTRACT_METADATA_MISSING",), None, None, None, None
            )

        if session_open is False:
            return FuturesPaperPipelineResult(
                "BLOCKED", ("TRADING_SESSION_CLOSED",), None, None, None, None
            )
        if calendar_now is None:
            return FuturesPaperPipelineResult(
                "BLOCKED", ("SESSION_CLOCK_REQUIRED",), None, None, None, None
            )
        try:
            session = self.session_calendar.resolve(symbol, calendar_now)
        except (TypeError, ValueError, OverflowError):
            session = {
                "status": "UNKNOWN", "is_open": False,
                "reason": "SESSION_CLOCK_INVALID",
            }
        if session.get("status") != "OPEN" or session.get("is_open") is not True:
            reason = (
                "TRADING_SESSION_CLOSED"
                if session.get("status") == "CLOSED"
                else str(session.get("reason") or "SESSION_CALENDAR_UNKNOWN")
            )
            return FuturesPaperPipelineResult(
                "BLOCKED", (reason,), None, None, None, None
            )
        # The verified calendar is authoritative. The app intentionally
        # leaves session_open unset and relies on this resolution; propagate
        # the confirmed OPEN state to the downstream strict PAPER gate.
        session_open = session["is_open"] is True
        try:
            session_start = datetime.fromisoformat(str(session["session_start"]))
            session_end = datetime.fromisoformat(str(session["session_end"]))
            today = date.fromisoformat(str(session["exchange_date"]))
        except (KeyError, TypeError, ValueError):
            return FuturesPaperPipelineResult(
                "BLOCKED", ("SESSION_CALENDAR_WINDOW_INVALID",), None, None, None, None
            )

        book = self.research.latest_book(symbol)
        readiness = self.registry.readiness_with_book(
            symbol,
            book,
            now_monotonic=now_monotonic,
            max_book_age_sec=self.max_book_age_sec,
            today=today,
        )
        if not readiness.ready:
            return FuturesPaperPipelineResult(
                "BLOCKED", readiness.reasons, None, None, None, None
            )

        # Market data, registry metadata and ledger state must identify the
        # same exchange-qualified contract. Never relabel a root/other-MIC book.
        paper_book = book
        effective_contracts = dict(contracts)
        effective_contracts[spec.symbol] = spec
        effective_books: dict[str, OrderBookState] = {}
        for contract_symbol, contract_spec in effective_contracts.items():
            raw_book = books.get(contract_symbol)
            if (
                raw_book is not None
                and str(contract_symbol).strip().upper() == contract_spec.symbol.strip().upper()
                and raw_book.symbol.strip().upper() == contract_spec.symbol.strip().upper()
            ):
                effective_books[contract_symbol] = raw_book
        effective_books[spec.symbol] = paper_book

        effective_exit_fees = dict(exit_fee_per_contract)
        try:
            fee_schedule = self.paper_policy.fee_for(spec.symbol, as_of_date=today)
            effective_exit_fees[spec.symbol] = fee_schedule.exit_per_contract
            policy_equity = self.paper_policy.starting_equity
            # Revalue the existing local PAPER portfolio first. Position sizing
            # must use remaining equity/margin, not the full initial allocation.
            ledger_snapshot = self.bridge.pipeline.store.read_portfolio_snapshot()
            for position in ledger_snapshot.positions:
                position_fees = self.paper_policy.fee_for(position.symbol, as_of_date=today)
                effective_exit_fees[position.symbol] = position_fees.exit_per_contract
            portfolio = mark_to_market_portfolio(
                store=self.bridge.pipeline.store,
                ledger_snapshot=ledger_snapshot,
                contracts=effective_contracts,
                books=effective_books,
                exit_fee_per_contract=effective_exit_fees,
                starting_equity=policy_equity,
                broker_commission_rate=self.paper_policy.broker_commission_rate,
                now_monotonic=now_monotonic,
                max_book_age_sec=self.max_book_age_sec,
            )
            entry_price = (
                book.asks[0].price
                if observation.scenario.direction == "BUY"
                else book.bids[0].price
            )
            sizing = calculate_futures_paper_position_size(
                config=self.paper_policy,
                contract=spec,
                direction=observation.scenario.direction,
                stop_distance_ticks=stop_distance_ticks,
                # Adverse selection is an additional per-side execution
                # cost and must constrain size before the PAPER gate.
                slippage_ticks_per_side=(
                    Decimal(str(slippage_ticks_per_side))
                    + Decimal(str(adverse_selection_ticks))
                ),
                available_margin=max(Decimal("0"), portfolio.available_equity),
                entry_price=entry_price,
                account_equity=portfolio.equity,
                as_of_date=today,
            )
        except (FuturesPaperPolicyError, AttributeError, TypeError) as exc:
            reason = "FUTURES_PAPER_SIZING_BLOCKED"
            if "fee" in str(exc).lower():
                reason = "FUTURES_PAPER_FEES_UNVERIFIED"
            elif (
                "tick value" in str(exc).lower()
                or "verified side-specific initial margin" in str(exc).lower()
            ):
                reason = "FUTURES_PAPER_CONTRACT_ECONOMICS_UNVERIFIED"
            return FuturesPaperPipelineResult(
                "BLOCKED", (reason,), None, None, None, None
            )
 
        return self.bridge.process_observation(
            observation,
            signal_time=signal_time,
            contract=spec,
            quantity=sizing.quantity,
            stop_distance_ticks=stop_distance_ticks,
            fee_round_trip_per_contract=sizing.estimated_round_trip_fee_per_contract,
            slippage_ticks_per_side=slippage_ticks_per_side,
            execution_fee_per_contract=fee_schedule.execution_per_contract,
            books=effective_books,
            contracts=effective_contracts,
            exit_fee_per_contract=effective_exit_fees,
            starting_equity=policy_equity,
            session_start=session_start,
            session_end=session_end,
            today=today,
            session_open=session_open,
            now_monotonic=now_monotonic,
            adverse_selection_ticks=adverse_selection_ticks,
            latency_ms=latency_ms,
            observed_latency_ms=observed_latency_ms,
            max_book_age_sec=self.max_book_age_sec,
            broker_commission_rate=self.paper_policy.broker_commission_rate,
        )
