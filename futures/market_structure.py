"""Deterministic OHLCV market-structure analysis for futures research.

Input bars must be completed bars from one contract/timeframe, in chronological
order. No live trading, indicator API, or order routing is used here.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from math import isfinite
from typing import Any, Iterable, Mapping

from futures.scenarios import MarketStructureContext


class MarketStructureDataError(ValueError):
    """Raised when OHLCV bars cannot be trusted."""


def _number(value: Any, field: str, *, positive: bool = False) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise MarketStructureDataError(f"{field} is not numeric") from None
    if not result.is_finite() or (result <= 0 if positive else result < 0):
        raise MarketStructureDataError(f"{field} is outside allowed range")
    return result


def _timestamp(value: Any) -> datetime:
    if isinstance(value, datetime):
        result = value
    elif isinstance(value, str) and value.strip():
        result = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    else:
        raise MarketStructureDataError("bar timestamp is missing")
    if result.tzinfo is None:
        result = result.replace(tzinfo=timezone.utc)
    return result.astimezone(timezone.utc)


@dataclass(frozen=True, slots=True)
class FuturesBar:
    symbol: str
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    event_time: datetime
    received_monotonic: float
    is_closed: bool = True

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> "FuturesBar":
        symbol = str(value.get("symbol") or value.get("ticker") or "").strip().upper()
        if not symbol:
            raise MarketStructureDataError("bar symbol is missing")
        opening = _number(value.get("open"), "open", positive=True)
        high = _number(value.get("high"), "high", positive=True)
        low = _number(value.get("low"), "low", positive=True)
        close = _number(value.get("close"), "close", positive=True)
        volume = _number(value.get("volume", 0), "volume")
        if high < max(opening, close, low) or low > min(opening, close, high):
            raise MarketStructureDataError("invalid OHLC relationship")
        received = float(value.get("received_monotonic", 0.0))
        if not isfinite(received) or received <= 0:
            raise MarketStructureDataError("bar receive monotonic timestamp is invalid")
        return cls(
            symbol, opening, high, low, close, volume,
            _timestamp(value.get("timestamp") or value.get("event_time")),
            received, bool(value.get("is_closed", True)),
        )


@dataclass(frozen=True, slots=True)
class MarketStructureResult:
    context: MarketStructureContext
    atr: Decimal | None
    trend_displacement_atr: float | None
    swing_highs: tuple[Decimal, ...]
    swing_lows: tuple[Decimal, ...]
    failed_breakout_level: Decimal | None
    reason: str


@dataclass(frozen=True, slots=True)
class MarketStructurePolicy:
    lookback_bars: int = 20
    min_bars: int = 8
    pivot_strength: int = 1
    min_trend_displacement_atr: float = 1.0
    max_bar_age_sec: float = 90.0
    atr_period: int = 14


def _pivots(bars: list[FuturesBar], strength: int) -> tuple[list[Decimal], list[Decimal]]:
    highs: list[Decimal] = []
    lows: list[Decimal] = []
    for idx in range(strength, len(bars) - strength):
        window = bars[idx - strength:idx + strength + 1]
        bar = bars[idx]
        if all(bar.high >= other.high for other in window if other is not bar) and any(
            bar.high > other.high for other in window if other is not bar
        ):
            highs.append(bar.high)
        if all(bar.low <= other.low for other in window if other is not bar) and any(
            bar.low < other.low for other in window if other is not bar
        ):
            lows.append(bar.low)
    return highs, lows


def analyze_market_structure(
    raw_bars: Iterable[FuturesBar | Mapping[str, Any]],
    *,
    now_monotonic: float,
    policy: MarketStructurePolicy = MarketStructurePolicy(),
) -> MarketStructureResult:
    bars = [x if isinstance(x, FuturesBar) else FuturesBar.from_mapping(x) for x in raw_bars]
    if not bars:
        raise MarketStructureDataError("no bars supplied")
    symbol = bars[-1].symbol
    if any(bar.symbol != symbol for bar in bars):
        raise MarketStructureDataError("bars contain multiple symbols")
    if any(not bar.is_closed for bar in bars):
        raise MarketStructureDataError("only completed bars are accepted")
    if any(bars[i].event_time >= bars[i + 1].event_time for i in range(len(bars) - 1)):
        raise MarketStructureDataError("bar timestamps must be strictly increasing")
    if any(bars[i].received_monotonic >= bars[i + 1].received_monotonic for i in range(len(bars) - 1)):
        raise MarketStructureDataError("bar receive timestamps must be strictly increasing")

    selected = bars[-max(policy.min_bars, policy.lookback_bars):]
    age = max(0.0, float(now_monotonic) - selected[-1].received_monotonic)
    if age > policy.max_bar_age_sec:
        context = MarketStructureContext(
            "MIXED", "NEUTRAL", structure_age_sec=age, source="OHLCV_SWING_STRUCTURE"
        )
        return MarketStructureResult(context, None, None, (), (), None, "STALE_BARS")
    if len(selected) < policy.min_bars:
        context = MarketStructureContext(
            "MIXED", "NEUTRAL", structure_age_sec=age, source="OHLCV_SWING_STRUCTURE"
        )
        return MarketStructureResult(context, None, None, (), (), None, "INSUFFICIENT_BARS")

    true_ranges: list[Decimal] = []
    for idx, bar in enumerate(selected):
        previous_close = selected[idx - 1].close if idx else bar.close
        true_ranges.append(max(
            bar.high - bar.low,
            abs(bar.high - previous_close),
            abs(bar.low - previous_close),
        ))
    atr_values = true_ranges[-max(2, min(policy.atr_period, len(true_ranges))):]
    atr = sum(atr_values, Decimal(0)) / Decimal(len(atr_values))
    if atr <= 0:
        raise MarketStructureDataError("ATR is zero")

    highs, lows = _pivots(selected, max(1, policy.pivot_strength))
    recent_highs, recent_lows = highs[-2:], lows[-2:]
    displacement = float((selected[-1].close - selected[0].close) / atr)
    trend = "NEUTRAL"
    if (
        len(recent_highs) == 2 and len(recent_lows) == 2
        and abs(displacement) >= policy.min_trend_displacement_atr
    ):
        if recent_highs[-1] > recent_highs[-2] and recent_lows[-1] > recent_lows[-2] and displacement > 0:
            trend = "BUY"
        elif recent_highs[-1] < recent_highs[-2] and recent_lows[-1] < recent_lows[-2] and displacement < 0:
            trend = "SELL"

    previous = selected[:-1]
    prior_high = max(bar.high for bar in previous)
    prior_low = min(bar.low for bar in previous)
    last = selected[-1]
    failed_breakout: str | None = None
    failed_level: Decimal | None = None
    if last.high > prior_high and last.close <= prior_high:
        failed_breakout, failed_level = "BUY", prior_high
    elif last.low < prior_low and last.close >= prior_low:
        failed_breakout, failed_level = "SELL", prior_low

    pullback_confirmed = False
    if len(selected) >= 2 and trend == "BUY":
        prior = selected[-2]
        pullback_confirmed = prior.close < prior.open and last.close > last.open and last.close > prior.high
    elif len(selected) >= 2 and trend == "SELL":
        prior = selected[-2]
        pullback_confirmed = prior.close > prior.open and last.close < last.open and last.close < prior.low

    regime = "TREND" if trend in {"BUY", "SELL"} else "RANGE"
    context = MarketStructureContext(
        regime=regime,
        trend_direction=trend,
        pullback_confirmed=pullback_confirmed,
        failed_breakout_direction=failed_breakout,
        structure_age_sec=age,
        source="OHLCV_SWING_STRUCTURE",
    )
    reason = (
        "FAILED_BREAKOUT_DETECTED" if failed_breakout
        else "TREND_STRUCTURE_CONFIRMED" if trend != "NEUTRAL"
        else "NO_DIRECTIONAL_SWING_STRUCTURE"
    )
    return MarketStructureResult(
        context, atr, displacement, tuple(recent_highs), tuple(recent_lows),
        failed_level, reason,
    )
