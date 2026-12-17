"""Strict adapter from Futures Research Shadow observations to the PAPER pipeline.

Only a fully formed SHADOW_READY observation can be converted into a PAPER
candidate. Contract economics and portfolio/session inputs remain explicit
caller-supplied facts; this module never queries a broker or invents defaults.
"""
from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal
from hashlib import sha256
from typing import Mapping

from futures.contracts import FuturesContractSpec
from futures.order_flow import OrderBookState
from futures.paper_pipeline import (
    FuturesPaperCandidate,
    FuturesPaperPipeline,
    FuturesPaperPipelineResult,
)
from futures.research import FuturesResearchObservation


class FuturesResearchPaperBridgeError(ValueError):
    """Raised when a research observation cannot safely identify a candidate."""


class FuturesResearchPaperBridge:
    """Convert confirmed Research Shadow observations into deterministic PAPER runs."""

    def __init__(self, pipeline: FuturesPaperPipeline) -> None:
        self.pipeline = pipeline

    @staticmethod
    def _candidate_id(
        *, symbol: str, setup: str, direction: str, signal_time: datetime
    ) -> str:
        material = "|".join((
            symbol.strip().upper(),
            setup.strip().upper(),
            direction.strip().upper(),
            signal_time.astimezone(timezone.utc).isoformat(),
        ))
        return "research-" + sha256(material.encode("utf-8")).hexdigest()[:32]

    def process_observation(
        self,
        observation: FuturesResearchObservation,
        *,
        signal_time: datetime,
        contract: FuturesContractSpec,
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
        observed_latency_ms: Decimal | str | int | float | None = None,
        max_book_age_sec: float = 1.5,
        broker_commission_rate: Decimal | str | int | float = Decimal("0"),
    ) -> FuturesPaperPipelineResult:
        """Run one observation through the PAPER pipeline or leave it shadow-only.

        A missing setup, stale/invalid order flow, structure absence, blockers,
        or any status other than SHADOW_READY cannot create an order.
        """
        if not isinstance(observation, FuturesResearchObservation):
            raise FuturesResearchPaperBridgeError(
                "observation must be FuturesResearchObservation"
            )
        scenario = observation.scenario
        flow = observation.order_flow
        if (
            observation.status != "SHADOW_READY"
            or scenario is None
            or scenario.status != "SHADOW_READY"
            or not scenario.setup
            or scenario.direction not in {"BUY", "SELL"}
            or scenario.blockers
            or not scenario.evidence
            or observation.structure is None
            or flow is None
            or not flow.valid
            or getattr(flow, "quantity_unit", None) != "CONTRACTS"
            or getattr(flow, "trade_quantity_unit", None) != "CONTRACTS"
        ):
            reasons = []
            if scenario is None:
                reasons.append("RESEARCH_SCENARIO_MISSING")
            else:
                reasons.extend(scenario.blockers)
                if scenario.status != "SHADOW_READY" or observation.status != "SHADOW_READY":
                    reasons.append("SCENARIO_NOT_SHADOW_READY")
                if not scenario.setup:
                    reasons.append("SETUP_UNCONFIRMED")
                if not scenario.evidence:
                    reasons.append("SCENARIO_EVIDENCE_MISSING")
            if observation.structure is None:
                reasons.append("MARKET_STRUCTURE_MISSING")
            if flow is None or not flow.valid:
                reasons.append("ORDER_FLOW_INVALID")
            elif (
                getattr(flow, "quantity_unit", None) != "CONTRACTS"
                or getattr(flow, "trade_quantity_unit", None) != "CONTRACTS"
            ):
                reasons.append("PAPER_ORDER_FLOW_UNITS_UNVERIFIED")
            return FuturesPaperPipelineResult(
                "SHADOW_ONLY",
                tuple(dict.fromkeys(reasons or ["RESEARCH_OBSERVATION_NOT_ELIGIBLE"])),
                None, None, None, None,
            )

        if signal_time.tzinfo is None or signal_time.utcoffset() is None:
            raise FuturesResearchPaperBridgeError("signal_time must be timezone-aware")
        symbol = str(observation.symbol or "").strip().upper()
        scenario_symbol = str(scenario.symbol or "").strip().upper()
        contract_symbol = contract.symbol.strip().upper()
        if not symbol or symbol != contract_symbol or scenario_symbol != contract_symbol:
            raise FuturesResearchPaperBridgeError(
                "research observation, scenario, and contract symbols must match"
            )

        candidate = FuturesPaperCandidate(
            candidate_id=self._candidate_id(
                symbol=symbol,
                setup=str(scenario.setup),
                direction=str(scenario.direction),
                signal_time=signal_time,
            ),
            signal_time=signal_time,
            contract=contract,
            scenario=scenario,
            quantity=quantity,
            stop_distance_ticks=stop_distance_ticks,
            fee_round_trip_per_contract=Decimal(str(fee_round_trip_per_contract)),
            slippage_ticks_per_side=Decimal(str(slippage_ticks_per_side)),
            execution_fee_per_contract=Decimal(str(execution_fee_per_contract)),
            adverse_selection_ticks=Decimal(str(adverse_selection_ticks)),
            latency_ms=Decimal(str(latency_ms)),
            broker_commission_rate=Decimal(str(broker_commission_rate)),
            observed_latency_ms=(
                Decimal(str(observed_latency_ms))
                if observed_latency_ms is not None else None
            ),
        )
        return self.pipeline.process_candidate(
            candidate=candidate,
            books=books,
            contracts=contracts,
            exit_fee_per_contract=exit_fee_per_contract,
            starting_equity=starting_equity,
            session_start=session_start,
            session_end=session_end,
            today=today,
            session_open=session_open,
            now_monotonic=now_monotonic,
            max_book_age_sec=max_book_age_sec,
        )
