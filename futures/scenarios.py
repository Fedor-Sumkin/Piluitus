"""Deterministic futures setup assessment from explicit structure and order-flow facts.

This module emits research scenarios only. It never sizes positions, grants risk,
or submits orders. Missing/weak evidence remains BLOCKED/OBSERVE, not guessed.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

from futures.order_flow import OrderFlowSnapshot


Direction = Literal["BUY", "SELL"]
SetupName = Literal["TREND_CONTINUATION", "PULLBACK_CONTINUATION", "FAILED_BREAKOUT"]


@dataclass(frozen=True, slots=True)
class MarketStructureContext:
    """Facts supplied by a separate bar/market-structure analyzer.

    trend_direction: BUY/SELL/NEUTRAL
    regime: TREND/RANGE/MIXED
    pullback_confirmed: price-action confirmation, not merely touching a level
    failed_breakout_direction: direction of the failed move (BUY means failed
        upside breakout and therefore a potential SELL; SELL means failed
        downside breakout and therefore a potential BUY)
    """
    regime: str
    trend_direction: str
    pullback_confirmed: bool = False
    failed_breakout_direction: str | None = None
    structure_age_sec: float = 0.0
    source: str = "unknown"


@dataclass(frozen=True, slots=True)
class ScenarioPolicy:
    max_spread_ticks: float = 2.0
    min_abs_queue_imbalance: float = 0.15
    min_abs_trade_imbalance: float = 0.20
    min_abs_ofi: float = 1.0
    min_abs_normalized_ofi: float = 0.02
    min_classified_trade_ratio: float = 0.60
    require_fresh_trades: bool = True
    max_structure_age_sec: float = 5.0


@dataclass(frozen=True, slots=True)
class FuturesScenario:
    symbol: str
    setup: SetupName | None
    direction: Direction | None
    status: str
    reason: str
    evidence: tuple[str, ...]
    blockers: tuple[str, ...]
    order_flow_source: str
    structure_source: str


def _direction(value: str | None) -> Direction | None:
    normalized = str(value or "").strip().upper()
    return normalized if normalized in {"BUY", "SELL"} else None


def _flow_support(snapshot: OrderFlowSnapshot, direction: Direction, policy: ScenarioPolicy) -> tuple[bool, list[str], list[str]]:
    evidence: list[str] = []
    blockers: list[str] = []
    sign = 1.0 if direction == "BUY" else -1.0

    if not snapshot.valid:
        blockers.append(f"INVALID_ORDER_FLOW:{snapshot.reason}")
        return False, evidence, blockers

    if snapshot.spread_ticks is None:
        blockers.append("SPREAD_TICKS_UNAVAILABLE")
    elif float(snapshot.spread_ticks) > policy.max_spread_ticks:
        blockers.append("SPREAD_TOO_WIDE")
    else:
        evidence.append("SPREAD_ACCEPTABLE")

    if snapshot.queue_imbalance is None or sign * snapshot.queue_imbalance < policy.min_abs_queue_imbalance:
        blockers.append("QUEUE_IMBALANCE_NOT_SUPPORTIVE")
    else:
        evidence.append("QUEUE_IMBALANCE_SUPPORTS_DIRECTION")

    if snapshot.quantity_unit == "RAW_FEED_UNITS":
        # Raw feed scales are not contract quantities. Normalize OFI by current
        # visible depth so a constant unknown multiplier cancels out.
        ofi_value = snapshot.normalized_order_flow_imbalance
        ofi_threshold = policy.min_abs_normalized_ofi
    else:
        ofi_value = snapshot.order_flow_imbalance
        ofi_threshold = policy.min_abs_ofi
    if ofi_value is None or sign * ofi_value < ofi_threshold:
        blockers.append("OFI_NOT_SUPPORTIVE")
    else:
        evidence.append("OFI_SUPPORTS_DIRECTION")

    if not snapshot.trade_data_available:
        blockers.append("TRADE_FLOW_UNAVAILABLE")
    elif policy.require_fresh_trades and not snapshot.trade_data_fresh:
        blockers.append("TRADE_FLOW_STALE")
    elif snapshot.classified_trade_ratio < policy.min_classified_trade_ratio:
        blockers.append("TRADE_CLASSIFICATION_COVERAGE_LOW")
    elif snapshot.trade_imbalance is None or sign * snapshot.trade_imbalance < policy.min_abs_trade_imbalance:
        blockers.append("AGGRESSOR_DELTA_NOT_SUPPORTIVE")
    else:
        evidence.append("AGGRESSOR_DELTA_SUPPORTS_DIRECTION")

    return not blockers, evidence, blockers


def assess_futures_scenario(
    snapshot: OrderFlowSnapshot,
    structure: MarketStructureContext,
    policy: ScenarioPolicy = ScenarioPolicy(),
) -> FuturesScenario:
    """Combine explicit structure and flow facts into a conservative scenario."""
    regime = str(structure.regime or "").strip().upper()
    trend = _direction(structure.trend_direction)
    failed = _direction(structure.failed_breakout_direction)
    if structure.structure_age_sec < 0 or structure.structure_age_sec > policy.max_structure_age_sec:
        return FuturesScenario(
            snapshot.symbol, None, None, "BLOCKED", "STALE_MARKET_STRUCTURE",
            (), ("STALE_MARKET_STRUCTURE",), snapshot.source, structure.source,
        )

    # failed_breakout_direction is the direction of the failed move; its
    # reversal candidate is opposite. Do not mask conflicting reversal evidence.
    if trend is not None and failed is not None:
        reversal_direction: Direction = "SELL" if failed == "BUY" else "BUY"
        if reversal_direction != trend:
            return FuturesScenario(
                snapshot.symbol, None, None, "BLOCKED",
                "CONFLICTING_STRUCTURE_SIGNALS",
                (), ("CONFLICTING_STRUCTURE_SIGNALS",),
                snapshot.source, structure.source,
            )

    candidate: tuple[SetupName, Direction] | None = None
    if regime == "TREND" and trend is not None and structure.pullback_confirmed:
        candidate = ("PULLBACK_CONTINUATION", trend)
    elif regime == "TREND" and trend is not None:
        candidate = ("TREND_CONTINUATION", trend)
    elif regime in {"RANGE", "MIXED"} and failed is not None:
        candidate = ("FAILED_BREAKOUT", "SELL" if failed == "BUY" else "BUY")

    if candidate is None:
        return FuturesScenario(
            snapshot.symbol, None, None, "OBSERVE", "NO_CONFIRMED_SETUP",
            (), ("NO_CONFIRMED_SETUP",), snapshot.source, structure.source,
        )

    setup, direction = candidate
    supported, evidence, blockers = _flow_support(snapshot, direction, policy)
    return FuturesScenario(
        symbol=snapshot.symbol,
        setup=setup,
        direction=direction,
        status="SHADOW_READY" if supported else "BLOCKED",
        reason="FLOW_AND_STRUCTURE_ALIGNED" if supported else "ORDER_FLOW_CONFIRMATION_FAILED",
        evidence=tuple(evidence),
        blockers=tuple(blockers),
        order_flow_source=snapshot.source,
        structure_source=structure.source,
    )
