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
    ) -> None:
        if max_book_age_sec <= 0:
            raise ValueError("max_book_age_sec must be positive")
        self.research = research
        self.registry = registry
        self.bridge = bridge
        self.max_book_age_sec = float(max_book_age_sec)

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

        return self.bridge.process_observation(
            observation,
            signal_time=signal_time,
            contract=spec,
            quantity=quantity,
            stop_distance_ticks=stop_distance_ticks,
            fee_round_trip_per_contract=fee_round_trip_per_contract,
            slippage_ticks_per_side=slippage_ticks_per_side,
            execution_fee_per_contract=execution_fee_per_contract,
            books=effective_books,
            contracts=effective_contracts,
            exit_fee_per_contract=exit_fee_per_contract,
            starting_equity=starting_equity,
            session_start=session_start,
            session_end=session_end,
            today=today,
            session_open=session_open,
            now_monotonic=now_monotonic,
            adverse_selection_ticks=adverse_selection_ticks,
            latency_ms=latency_ms,
            max_book_age_sec=self.max_book_age_sec,
        )
