"""Fail-closed runtime adapter joining Research Shadow, contract registry and PAPER.

The adapter only uses normalized Research Shadow books and verified registered
contract specs. All economics, sizing and session/risk inputs remain explicit.
It has no broker/router dependency and is not started by the application runtime.
"""
from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from dataclasses import replace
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
    ) -> None:
        if max_book_age_sec <= 0:
            raise ValueError("max_book_age_sec must be positive")
        self.research = research
        self.registry = registry
        self.bridge = bridge
        self.max_book_age_sec = float(max_book_age_sec)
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
            )

    def process_observation(
        self,
        observation: FuturesResearchObservation,
        *,
        signal_time: datetime,
        quantity: int,
        stop_distance_ticks: int,
        fee_round_trip_per_contract: Decimal | str | int | float,
        slippage_ticks_per_side: Decimal | str | int | float,
        execution_fee_per_contract: Decimal | str | int | float,
        books: Mapping[str, OrderBookState],
        contracts: Mapping[str, FuturesContractSpec],
        exit_fee_per_contract: Mapping[str, Decimal | str | int | float],
        starting_equity: Decimal | str | int | float,
        session_start: datetime,
        session_end: datetime,
        today: date,
        session_open: bool,
        now_monotonic: float,
        adverse_selection_ticks: Decimal | str | int | float = Decimal("0"),
        latency_ms: Decimal | str | int | float = Decimal("0"),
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

        symbol = str(getattr(observation, "symbol", "") or "").strip().upper()
        spec = self.registry.get(symbol)
        if spec is None:
            return FuturesPaperPipelineResult(
                "BLOCKED", ("CONTRACT_METADATA_MISSING",), None, None, None, None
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

        # Research Shadow uses the root ticker (e.g. SI-3.27), while the
        # registry/ledger use the exchange-qualified symbol (e.g. SI-3.27@RTSX).
        # Preserve the exact contract identity in the PAPER book snapshot.
        paper_book = replace(book, symbol=spec.symbol)
        effective_contracts = dict(contracts)
        effective_contracts[spec.symbol] = spec
        effective_books: dict[str, OrderBookState] = {}
        for contract_symbol, contract_spec in effective_contracts.items():
            raw_book = books.get(contract_symbol)
            if raw_book is None:
                root_symbol = contract_symbol.split("@", 1)[0].upper()
                raw_book = next(
                    (
                        value for key, value in books.items()
                        if str(key).strip().upper().split("@", 1)[0] == root_symbol
                    ),
                    None,
                )
            if raw_book is not None:
                effective_books[contract_symbol] = replace(
                    raw_book, symbol=contract_spec.symbol
                )
        effective_books[spec.symbol] = paper_book

        effective_exit_fees = dict(exit_fee_per_contract)
        try:
            fee_schedule = self.paper_policy.fee_for(spec.symbol)
            effective_exit_fees[spec.symbol] = fee_schedule.exit_per_contract
            policy_equity = self.paper_policy.starting_equity
            # Revalue the existing local PAPER portfolio first. Position sizing
            # must use remaining equity/margin, not the full initial allocation.
            paper_positions = self.bridge.pipeline.store.list_positions()
            for position in paper_positions:
                position_fees = self.paper_policy.fee_for(position.symbol)
                effective_exit_fees[position.symbol] = position_fees.exit_per_contract
            portfolio = mark_to_market_portfolio(
                store=self.bridge.pipeline.store,
                contracts=effective_contracts,
                books=effective_books,
                exit_fee_per_contract=effective_exit_fees,
                starting_equity=policy_equity,
                now_monotonic=now_monotonic,
                max_book_age_sec=self.max_book_age_sec,
            )
            sizing = calculate_futures_paper_position_size(
                config=self.paper_policy,
                contract=spec,
                direction=observation.scenario.direction,
                stop_distance_ticks=stop_distance_ticks,
                slippage_ticks_per_side=slippage_ticks_per_side,
                available_margin=max(Decimal("0"), portfolio.available_equity),
            )
        except (FuturesPaperPolicyError, AttributeError, TypeError) as exc:
            reason = "FUTURES_PAPER_SIZING_BLOCKED"
            if "fee" in str(exc).lower():
                reason = "FUTURES_PAPER_FEES_UNVERIFIED"
            elif "tick value" in str(exc).lower() or "margin" in str(exc).lower():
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
            fee_round_trip_per_contract=fee_schedule.round_trip_per_contract,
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
            max_book_age_sec=self.max_book_age_sec,
        )
