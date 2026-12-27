"""Causal 1-minute OHLC pattern features for PILUITUS.

Bars are built from observed last-price updates. No synthetic bars are inserted
for missing minutes, and the module does not aggregate QUOTES.lastSize into bar
volume because Finam may repeat the last trade size on quote updates.

The two enabled patterns are candidates, not claims of guaranteed profitability:
1. five-closed-bar range breakout with a strong close;
2. EMA(9)/EMA(21) trend pullback with a confirming close.
A signal is emitted only on the tick that closes the qualifying candle (first
observed tick of the next minute) and only if the new price has not gapped away.
"""
from __future__ import annotations

import math
import time
from datetime import datetime, timezone
from collections import deque
from dataclasses import dataclass
from typing import Any
from collections.abc import Mapping

from config import get_parameter


def _setting_int(name: str, default: int, minimum: int = 1) -> int:
    try:
        return max(minimum, int(get_parameter(name.removeprefix("PILUITUS_"), default)))
    except (TypeError, ValueError):
        return default


def _setting_float(name: str, default: float, minimum: float = 0.0) -> float:
    try:
        value = float(get_parameter(name.removeprefix("PILUITUS_"), default))
        return value if math.isfinite(value) and value >= minimum else default
    except (TypeError, ValueError):
        return default


@dataclass
class MinuteBar:
    bucket: int
    open: float
    high: float
    low: float
    close: float
    ticks: int = 1

    def update(self, price: float) -> None:
        self.high = max(self.high, price)
        self.low = min(self.low, price)
        self.close = price
        self.ticks += 1


def _event_epoch_seconds(value: object) -> float | None:
    """Parse an exchange event timestamp into epoch seconds when available.

    Supports numeric seconds/milliseconds and ISO-like timestamps. Unknown or
    invalid values return None so the caller can use its monotonic fallback.
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, Mapping):
        # Protobuf JSON Timestamp: seconds may be encoded as a decimal string.
        raw_seconds = value.get("seconds")
        raw_nanos = value.get("nanos", 0)
        if isinstance(raw_seconds, bool):
            return None
        if isinstance(raw_seconds, str):
            seconds_raw = raw_seconds
        elif isinstance(raw_seconds, (int, float)):
            seconds_raw = raw_seconds
        else:
            return None
        if raw_nanos is None:
            nanos_raw: int | float | str = 0
        elif isinstance(raw_nanos, bool):
            return None
        elif isinstance(raw_nanos, str):
            nanos_raw = raw_nanos
        elif isinstance(raw_nanos, (int, float)):
            nanos_raw = raw_nanos
        else:
            return None
        try:
            seconds = float(seconds_raw)
            nanos = float(nanos_raw)
        except (TypeError, ValueError):
            return None
        if not math.isfinite(seconds) or not math.isfinite(nanos):
            return None
        number = seconds + nanos / 1_000_000_000.0
        return number if number >= 1e8 else None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        number = float(value)
        if not math.isfinite(number) or number <= 0.0:
            return None
        # Unix timestamps in milliseconds (or microseconds) are common in feeds.
        if number >= 1e15:
            number /= 1e6
        elif number >= 1e12:
            number /= 1e3
        return number if number >= 1e8 else None
    if isinstance(value, str):
        raw = value.strip()
        if not raw:
            return None
        try:
            return _event_epoch_seconds(float(raw))
        except ValueError:
            pass
        normalized = raw.replace("Z", "+00:00")
        try:
            parsed = datetime.fromisoformat(normalized)
        except ValueError:
            return None
        if parsed.tzinfo is None:
            # Minute boundaries are timezone-offset invariant for whole-hour MOEX
            # offsets; explicitly assume UTC rather than machine-local time.
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.timestamp()
    if isinstance(value, datetime):
        parsed = value
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.timestamp()
    return None


class MinuteBarPatternEngine:
    """Build per-ticker observed 1m bars and emit sparse, measurable patterns."""

    def __init__(
        self,
        bar_seconds: int = 60,
        history_bars: int = 180,
        min_ticks_per_bar: int | None = None,
        max_signal_gap_atr: float | None = None,
    ) -> None:
        self.bar_seconds = max(10, int(bar_seconds))
        self.history_bars = max(30, int(history_bars))
        self.min_ticks_per_bar = max(
            2,
            int(min_ticks_per_bar if min_ticks_per_bar is not None else _setting_int("PILUITUS_PATTERN_MIN_TICKS_PER_BAR", 3)),
        )
        self.max_signal_gap_atr = max(
            0.05,
            float(max_signal_gap_atr if max_signal_gap_atr is not None else _setting_float("PILUITUS_PATTERN_MAX_GAP_ATR", 0.35)),
        )
        # A breakout must close meaningfully beyond the prior range, not merely
        # by a few ticks. Keep the parameter configurable for out-of-sample study.
        self.breakout_extension_atr = min(
            1.0, max(0.05, _setting_float("PILUITUS_M1_BREAKOUT_EXTENSION_ATR", 0.10))
        )
        # Avoid late-stage breakout chasing; values are ATR-normalized and
        # intentionally conservative but observable in shadow diagnostics.
        self.breakout_max_extension_atr = min(
            2.0, max(0.20, _setting_float("PILUITUS_M1_BREAKOUT_MAX_EXTENSION_ATR", 0.75))
        )
        # Retain close-confirmed patterns briefly for subsequent quote events.
        # The downstream guard still checks side, quality, executable-price gap,
        # and this same monotonic freshness window before allowing an entry.
        self.pattern_signal_max_age_sec = max(
            2.0, _setting_float("PILUITUS_PATTERN_SIGNAL_MAX_AGE_SEC", 15.0)
        )
        self._states: dict[str, dict[str, Any]] = {}

    _RECENT_PATTERN_FIELDS = (
        "bar_pattern_confirmed", "bar_pattern_direction_code",
        "bar_breakout_up", "bar_breakout_down",
        "bar_pullback_buy", "bar_pullback_sell",
        "bar_body_ratio", "bar_close_position", "bar_signal_gap_atr",
        "bar_breakout_extension_atr", "bar_breakout_actual_extension_atr",
        "bar_breakout_max_extension_atr", "bar_breakout_retest_confirmed",
        "bar_pattern_candidate", "bar_pattern_rejection_reason",
        "bar_pattern_quality_score", "bar_pattern_regime", "bar_pattern_name",
        "bar_pattern_signal_close", "bar_pattern_invalidation_price",
        "_bar_pattern_signal_at_monotonic",
    )

    def _attach_recent_pattern(
        self,
        state: dict[str, Any],
        metrics: dict[str, Any],
        now: float,
        price: float | None = None,
    ) -> dict[str, Any]:
        """Attach a fresh trigger only while it has not broken its invalidation level."""
        snapshot = state.get("_last_confirmed_pattern")
        if not isinstance(snapshot, dict):
            return metrics
        try:
            signal_at = float(snapshot.get("_bar_pattern_signal_at_monotonic", -1.0))
            age = float(now) - signal_at
        except (TypeError, ValueError, OverflowError):
            age = math.inf
        if not math.isfinite(age) or age < -0.25 or age > self.pattern_signal_max_age_sec:
            state.pop("_last_confirmed_pattern", None)
            return metrics
        if price is not None:
            try:
                current_price = float(price)
                invalidation = float(snapshot.get("bar_pattern_invalidation_price"))
            except (TypeError, ValueError, OverflowError):
                current_price, invalidation = math.nan, math.nan
            pattern_name = str(snapshot.get("bar_pattern_name") or "").upper()
            invalidated = (
                pattern_name.endswith("_BUY") and math.isfinite(invalidation)
                and math.isfinite(current_price) and current_price <= invalidation
            ) or (
                pattern_name.endswith("_SELL") and math.isfinite(invalidation)
                and math.isfinite(current_price) and current_price >= invalidation
            )
            if invalidated:
                state.pop("_last_confirmed_pattern", None)
                return metrics
        metrics.update(snapshot)
        metrics["bar_pattern_signal_age_sec"] = round(max(0.0, age), 3)
        return metrics

    @staticmethod
    def _ema(values: list[float], period: int) -> float:
        if not values:
            return 0.0
        alpha = 2.0 / (period + 1.0)
        value = values[0]
        for item in values[1:]:
            value = alpha * item + (1.0 - alpha) * value
        return float(value)

    @staticmethod
    def _atr(bars: list[MinuteBar], period: int = 14) -> float:
        if len(bars) < 2:
            return 0.0
        recent = bars[-(period + 1):]
        ranges: list[float] = []
        previous_close = recent[0].close
        for bar in recent[1:]:
            ranges.append(max(
                bar.high - bar.low,
                abs(bar.high - previous_close),
                abs(bar.low - previous_close),
            ))
            previous_close = bar.close
        return float(sum(ranges) / len(ranges)) if ranges else 0.0

    @staticmethod
    def _empty() -> dict[str, Any]:
        return {
            "bar_count": 0.0,
            "bar_pattern_confirmed": 0.0,
            "bar_pattern_direction_code": 0.0,  # +1=BUY, -1=SELL, 0=none
            "bar_breakout_up": 0.0,
            "bar_breakout_down": 0.0,
            "bar_pullback_buy": 0.0,
            "bar_pullback_sell": 0.0,
            "bar_trend_up": 0.0,
            "bar_trend_down": 0.0,
            "bar_ema9": 0.0,
            "bar_ema21": 0.0,
            "bar_ema21_slope_atr": 0.0,
            "bar_atr": 0.0,
            "bar_atr_pct": 0.0,
            "bar_atr_periods": 0.0,
            "bar_atr_age_sec": -1.0,
            # None means not yet measured; neutral-looking numeric defaults
            # must not be presented to the model as observed candle evidence.
            "bar_body_ratio": None,
            "bar_close_position": None,
            "bar_signal_gap_atr": None,
            "bar_pattern_signal_close": None,
            "bar_pattern_invalidation_price": None,
            "bar_pattern_signal_age_sec": None,
            "bar_pattern_entry_gap_atr": None,
            "bar_breakout_extension_atr": 0.0,
            "bar_breakout_actual_extension_atr": 0.0,
            "bar_breakout_max_extension_atr": 0.0,
            "bar_breakout_retest_confirmed": 0.0,
            "bar_pattern_candidate": "",
            "bar_pattern_rejection_reason": "",
            "bar_pattern_quality_score": 0.0,
            "bar_pattern_regime": "UNCLASSIFIED",
            "bar_pattern_name": "",
            "_bar_pattern_signal_at_monotonic": -1.0,
        }

    def reset_partial(self, ticker: str) -> None:
        """Discard only the in-progress M1 candle; retain completed observed bars."""
        symbol = str(ticker or "").strip().upper().split("@", 1)[0]
        if not symbol:
            return
        state = self._states.get(symbol)
        if isinstance(state, dict):
            state["current"] = None

    def reset(self, ticker: str) -> None:
        """Fully discard M1 history after a confirmed clock-domain/feed reset."""
        symbol = str(ticker or "").strip().upper().split("@", 1)[0]
        if symbol:
            self._states.pop(symbol, None)

    def _state(self, ticker: str) -> dict[str, Any]:
        state = self._states.get(ticker)
        if state is None:
            state = {
                "current": None,
                "bars": deque(maxlen=self.history_bars),
                "last_closed_bar_monotonic": 0.0,
            }
            self._states[ticker] = state
        return state

    def load_closed_bars(
        self,
        ticker: str,
        raw_bars: list[Mapping[str, Any]],
        *,
        now: float | None = None,
        now_epoch: float | None = None,
    ) -> int:
        """Merge verified historical OHLC bars, excluding the currently open M1 bar.

        Provider timestamps are bar-open times. Only bars whose full 60-second
        interval ended before the current minute are admitted. Missing minutes
        remain missing and therefore break the ATR contiguous suffix.
        """
        symbol = str(ticker or "").strip().upper().split("@")[0]
        if not symbol or not isinstance(raw_bars, list):
            return 0
        stamp = time.monotonic() if now is None else float(now)
        epoch_now = time.time() if now_epoch is None else float(now_epoch)
        if not math.isfinite(stamp) or not math.isfinite(epoch_now):
            return 0
        current_bucket = int(epoch_now // self.bar_seconds)
        state = self._state(symbol)
        prior_clock_source = state.get("clock_source")
        # Historical timestamps are epoch-based. Never merge bars previously
        # built from monotonic-relative fallback buckets into that epoch series.
        existing_bars = (
            list(state.get("bars", []))
            if prior_clock_source in {None, "exchange", "exchange_fallback"} else []
        )
        if prior_clock_source == "monotonic":
            state["current"] = None
            state["last_closed_bar_monotonic"] = 0.0
        merged: dict[int, MinuteBar] = {
            int(bar.bucket): bar for bar in existing_bars
            if isinstance(bar, MinuteBar)
        }
        existing_buckets = set(merged)
        valid_buckets: set[int] = set()
        duplicate_payload_rows = 0
        invalid_rows = 0
        invalid_timestamp_rows = 0
        current_or_future_rows = 0
        invalid_ohlc_rows = 0

        def number(value: object) -> float:
            if isinstance(value, Mapping):
                value = value.get("value", value.get("units", value.get("decimal", 0.0)))
            try:
                result = float(value)
            except (TypeError, ValueError, OverflowError):
                return 0.0
            return result if math.isfinite(result) else 0.0

        for item in raw_bars:
            if not isinstance(item, Mapping):
                invalid_rows += 1
                continue
            event_epoch = _event_epoch_seconds(item.get("timestamp") or item.get("time"))
            if event_epoch is None:
                invalid_timestamp_rows += 1
                continue
            bucket = int(event_epoch // self.bar_seconds)
            if bucket >= current_bucket:
                current_or_future_rows += 1
                continue
            open_price = number(item.get("open"))
            high = number(item.get("high"))
            low = number(item.get("low"))
            close = number(item.get("close"))
            if min(open_price, high, low, close) <= 0.0 or high < low:
                invalid_ohlc_rows += 1
                continue
            if high < max(open_price, close) or low > min(open_price, close):
                invalid_ohlc_rows += 1
                continue
            if bucket in valid_buckets:
                duplicate_payload_rows += 1
            valid_buckets.add(bucket)
            merged[bucket] = MinuteBar(
                bucket=bucket, open=open_price, high=high, low=low, close=close,
                # Historical OHLC has volume but not a trustworthy tick count;
                # never let it satisfy live-pattern sample-count requirements.
                ticks=0,
            )

        if not merged:
            state["last_history_load"] = {
                "received_rows": len(raw_bars),
                "valid_closed_unique": len(valid_buckets),
                "new_history_bars": len(valid_buckets - existing_buckets),
                "merged_closed_total": 0,
                "duplicate_payload_rows": duplicate_payload_rows,
                "invalid_rows": invalid_rows,
                "invalid_timestamp_rows": invalid_timestamp_rows,
                "current_or_future_rows": current_or_future_rows,
                "invalid_ohlc_rows": invalid_ohlc_rows,
                "atr_contiguous_ranges": 0,
                "atr_contiguous_bars": 0,
            }
            return 0
        ordered = sorted(merged.values(), key=lambda bar: bar.bucket)[-self.history_bars:]
        state["bars"] = deque(ordered, maxlen=self.history_bars)
        state.pop("_closed_summary_cache", None)
        state.pop("_last_confirmed_pattern", None)
        # A partial live candle is retained only when it belongs to the exchange
        # clock domain and is at or after the last imported closed bar.
        current = state.get("current")
        if isinstance(current, MinuteBar) and current.bucket < current_bucket:
            state["current"] = None
        state["clock_source"] = "exchange"
        last_close_epoch = (ordered[-1].bucket + 1) * self.bar_seconds
        # Anchor the exchange clock to monotonic time at the last completed bar.
        # Missing quote timestamps can then advance this same clock without
        # consulting the host wall clock or mixing incompatible time domains.
        state["last_event_time"] = float(last_close_epoch)
        state["last_event_monotonic"] = stamp
        state["last_closed_bar_monotonic"] = stamp - max(0.0, epoch_now - last_close_epoch)
        atr_snapshot = self.get_atr_snapshot_from_bars(ordered)
        state["last_history_load"] = {
            "received_rows": len(raw_bars),
            "valid_closed_unique": len(valid_buckets),
            "new_history_bars": len(valid_buckets - existing_buckets),
            "merged_closed_total": len(ordered),
            "duplicate_payload_rows": duplicate_payload_rows,
            "invalid_rows": invalid_rows,
            "invalid_timestamp_rows": invalid_timestamp_rows,
            "current_or_future_rows": current_or_future_rows,
            "invalid_ohlc_rows": invalid_ohlc_rows,
            "atr_contiguous_ranges": int(atr_snapshot.get("periods", 0.0)),
            "atr_contiguous_bars": int(atr_snapshot.get("bars", 0.0)),
        }
        return len(ordered)

    def _summarize(self, state: dict[str, Any], price: float, now: float) -> dict[str, Any]:
        result = self._empty()
        bars = state["bars"]
        bar_count = len(bars)
        result["bar_count"] = float(bar_count)
        if not bar_count:
            return result

        # Closed M1 bars are immutable after insertion. Their EMA/ATR summary
        # changes only when a bar closes or historical data is merged, not on
        # every quote tick. Cache these derived values by the last closed bar.
        last_bar = bars[-1]
        cache_key = (bar_count, int(last_bar.bucket), id(last_bar))
        cache = state.get("_closed_summary_cache")
        if not isinstance(cache, tuple) or len(cache) != 2 or cache[0] != cache_key:
            # Indicators use the same latest contiguous closed-bar suffix.
            # A short feed gap must not blend pre-gap trend/volatility into a
            # fresh signal; the suffix also prevents EMA warm-up from restarting
            # on an arbitrary 36/63-bar truncation.
            closed_bars = list(bars)
            contiguous_bars = [closed_bars[-1]]
            for prior in reversed(closed_bars[:-1]):
                if prior.bucket + 1 != contiguous_bars[-1].bucket:
                    break
                contiguous_bars.append(prior)
            contiguous_bars.reverse()
            closes = [bar.close for bar in contiguous_bars]
            ema9 = self._ema(closes, 9)
            ema21 = self._ema(closes, 21) if len(closes) >= 21 else 0.0
            atr_snapshot = self.get_atr_snapshot_from_bars(contiguous_bars)
            atr_value = float(atr_snapshot["atr"])
            prior_ema21 = self._ema(closes[:-1], 21) if len(closes) >= 22 else 0.0
            ema21_slope_atr = (
                (ema21 - prior_ema21) / atr_value
                if ema21 > 0.0 and prior_ema21 > 0.0 and atr_value > 0.0 else 0.0
            )
            cached_summary = {
                "bar_count": float(bar_count),
                "bar_ema9": ema9,
                "bar_ema21": ema21,
                "bar_ema21_slope_atr": ema21_slope_atr,
                "bar_atr": atr_value,
                "bar_atr_periods": float(atr_snapshot["periods"]),
                "bar_trend_up": float(ema9 > ema21) if bar_count >= 21 else 0.0,
                "bar_trend_down": float(ema9 < ema21) if bar_count >= 21 else 0.0,
            }
            state["_closed_summary_cache"] = (cache_key, cached_summary)
        else:
            cached_summary = cache[1]

        result.update(cached_summary)
        atr = float(cached_summary["bar_atr"])
        result["bar_atr_pct"] = (atr / price * 100.0) if price > 0 else 0.0
        last_closed_monotonic = float(state.get("last_closed_bar_monotonic", 0.0) or 0.0)
        result["bar_atr_age_sec"] = (
            max(0.0, now - last_closed_monotonic)
            if last_closed_monotonic > 0.0 else -1.0
        )
        return result

    @staticmethod
    def get_atr_snapshot_from_bars(
        bars: list[MinuteBar], period: int = 14
    ) -> dict[str, float]:
        """Return a simple-average true-range ATR over the latest contiguous M1 bars.

        No missing minute is synthesized. A gap breaks the usable suffix, so old
        volatility does not leak across a data outage. At most ``period`` true
        ranges are used; the caller decides the minimum warm-up sample count.
        """
        period = max(1, int(period))
        if len(bars) < 2:
            return {"atr": 0.0, "periods": 0.0, "bars": float(len(bars))}
        contiguous = [bars[-1]]
        for prior in reversed(bars[:-1]):
            following = contiguous[-1]
            if prior.bucket + 1 != following.bucket:
                break
            contiguous.append(prior)
            if len(contiguous) >= period + 1:
                break
        contiguous.reverse()
        periods = max(0, len(contiguous) - 1)
        atr = MinuteBarPatternEngine._atr(contiguous, period=period)
        if not math.isfinite(atr) or atr <= 0.0:
            atr = 0.0
        return {"atr": float(atr), "periods": float(min(period, periods)), "bars": float(len(contiguous))}

    def get_atr_snapshot(self, ticker: str, period: int = 14) -> dict[str, float]:
        """Public read-only ATR snapshot for the execution/risk layer."""
        symbol = str(ticker or "").strip().upper().split("@")[0]
        state = self._states.get(symbol)
        if not isinstance(state, dict):
            return {"atr": 0.0, "periods": 0.0, "bars": 0.0}
        bars = list(state.get("bars", []))
        return self.get_atr_snapshot_from_bars(bars, period=period)

    def _pattern_for_closed_bar(
        self,
        state: dict[str, Any],
        closed_bar: MinuteBar,
        entry_price: float,
        now: float,
    ) -> dict[str, Any]:
        result = self._summarize(state, entry_price, now)
        bars = list(state["bars"])
        result["bar_count"] = float(len(bars))
        if len(bars) < 6 or closed_bar.ticks < self.min_ticks_per_bar:
            return result

        # Only consecutive observed minute bars may form a pattern. Missing bars
        # are not interpolated and invalidate this setup.
        recent_six = bars[-6:]
        buckets = [bar.bucket for bar in recent_six]
        if any(buckets[i] + 1 != buckets[i + 1] for i in range(len(buckets) - 1)):
            return result
        # Historical OHLC candles intentionally carry ticks=0: their provider
        # payload does not include a trustworthy live tick count. They provide
        # range/ATR context only. The just-closed signal candle has already passed
        # the live min_ticks_per_bar check above.

        previous_five = recent_six[:-1]
        bar = recent_six[-1]
        # Use the exact same gap-aware ATR as the public risk/execution
        # snapshot. The former _atr(bars) call could include ranges from before
        # an earlier data gap and distort breakout extension and gap checks.
        atr_snapshot = self.get_atr_snapshot_from_bars(bars)
        atr = float(atr_snapshot["atr"])
        min_atr_periods = min(14, max(2, _setting_int("PILUITUS_ATR_MIN_PERIODS", 5)))
        candle_range = bar.high - bar.low
        if atr <= 0 or int(atr_snapshot["periods"]) < min_atr_periods or candle_range <= 0:
            return result

        body_ratio = abs(bar.close - bar.open) / candle_range
        close_position = (bar.close - bar.low) / candle_range
        prior_high = max(item.high for item in previous_five)
        prior_low = min(item.low for item in previous_five)
        raw_breakout_up = bar.close > prior_high + self.breakout_extension_atr * atr
        raw_breakout_down = bar.close < prior_low - self.breakout_extension_atr * atr
        breakout_extension_up = (bar.close - prior_high) / atr
        breakout_extension_down = (prior_low - bar.close) / atr
        # A long wick or weak body is not a close-confirmed breakout. Reject
        # exhausted candles that have already travelled too far beyond the range.
        breakout_candle_quality = body_ratio >= 0.60 and (
            close_position >= 0.80 if raw_breakout_up
            else close_position <= 0.20 if raw_breakout_down else False
        )
        breakout_up = bool(
            raw_breakout_up and breakout_candle_quality
            and breakout_extension_up <= self.breakout_max_extension_atr
        )
        breakout_down = bool(
            raw_breakout_down and breakout_candle_quality
            and breakout_extension_down <= self.breakout_max_extension_atr
        )

        # Reuse the gap-aware indicator values from _summarize so the
        # displayed trend and the actual pullback decision cannot disagree.
        ema9 = float(result["bar_ema9"])
        ema21 = float(result["bar_ema21"])
        pullback_buy = False
        pullback_sell = False
        if len(bars) >= 21:
            ema21_slope_atr = float(result.get("bar_ema21_slope_atr", 0.0) or 0.0)
            trend_separation_atr = abs(ema9 - ema21) / atr
            # A pullback is valid only inside a developed and still advancing
            # EMA trend. Merely having EMA9 a fraction above/below EMA21 is not
            # enough; that admitted many flat/choppy-market false positives.
            pullback_buy = (
                ema9 > ema21
                and trend_separation_atr >= 0.10
                and ema21_slope_atr >= 0.02
                and ema9 - 0.35 * atr <= bar.low <= ema9 + 0.15 * atr
                and bar.close > ema9
                and bar.close > bar.open
                and close_position >= 0.60
            )
            pullback_sell = (
                ema9 < ema21
                and trend_separation_atr >= 0.10
                and ema21_slope_atr <= -0.02
                and ema9 - 0.15 * atr <= bar.high <= ema9 + 0.35 * atr
                and bar.close < ema9
                and bar.close < bar.open
                and close_position <= 0.40
            )

        # Reject a setup if the first observed price of the new minute has already
        # run too far from the signal candle's close. This is a gap/chase guard.
        gap_atr = abs(entry_price - bar.close) / atr
        trend_distance_atr = abs(ema9 - ema21) / atr if ema21 > 0 and atr > 0 else 0.0
        ema21_slope_atr = float(result.get("bar_ema21_slope_atr", 0.0) or 0.0)
        pattern_regime = (
            "TREND_UP" if ema9 > ema21 and trend_distance_atr >= 0.10 and ema21_slope_atr >= 0.02
            else "TREND_DOWN" if ema9 < ema21 and trend_distance_atr >= 0.10 and ema21_slope_atr <= -0.02
            else "RANGE_OR_MIXED" if ema21 > 0 else "UNCLASSIFIED"
        )
        # The first quote of the next minute is the earliest independent
        # confirmation available here. A breakout that has already fallen back
        # inside the old range is rejected as a failed break, not passed to the signal engine.
        breakout_retest_confirmed = (
            entry_price > prior_high if raw_breakout_up
            else entry_price < prior_low if raw_breakout_down else False
        )
        if raw_breakout_up and not breakout_retest_confirmed:
            breakout_up = False
        if raw_breakout_down and not breakout_retest_confirmed:
            breakout_down = False
        if pattern_regime == "TREND_UP" and raw_breakout_down:
            breakout_down = False
        if pattern_regime == "TREND_DOWN" and raw_breakout_up:
            breakout_up = False
        rejection_reason = ""
        if raw_breakout_up or raw_breakout_down:
            if not breakout_candle_quality:
                rejection_reason = "BREAKOUT_CANDLE_WEAK_OR_WICK_REJECTED"
            elif max(breakout_extension_up, breakout_extension_down) > self.breakout_max_extension_atr:
                rejection_reason = "BREAKOUT_OVEREXTENDED"
            elif not breakout_retest_confirmed:
                rejection_reason = "BREAKOUT_REENTERED_RANGE"
            elif (
                (pattern_regime == "TREND_UP" and raw_breakout_down)
                or (pattern_regime == "TREND_DOWN" and raw_breakout_up)
            ):
                rejection_reason = "BREAKOUT_COUNTER_TREND"
        result.update({
            "bar_ema9": ema9,
            "bar_ema21": ema21,
            "bar_atr": atr,
            "bar_atr_periods": float(atr_snapshot["periods"]),
            "bar_atr_pct": (atr / entry_price * 100.0) if entry_price > 0 else 0.0,
            "bar_body_ratio": body_ratio,
            "bar_close_position": close_position,
            "bar_signal_gap_atr": gap_atr,
            "bar_breakout_extension_atr": self.breakout_extension_atr,
            "bar_breakout_actual_extension_atr": (
                breakout_extension_up if raw_breakout_up
                else breakout_extension_down if raw_breakout_down else 0.0
            ),
            "bar_breakout_max_extension_atr": self.breakout_max_extension_atr,
            "bar_breakout_retest_confirmed": float(breakout_retest_confirmed),
            "bar_pattern_regime": pattern_regime,
            "bar_pattern_rejection_reason": rejection_reason,
            "bar_breakout_up": float(breakout_up),
            "bar_breakout_down": float(breakout_down),
            "bar_pullback_buy": float(pullback_buy),
            "bar_pullback_sell": float(pullback_sell),
            "bar_trend_up": float(ema9 > ema21) if ema21 > 0 else 0.0,
            "bar_trend_down": float(ema9 < ema21) if ema21 > 0 else 0.0,
        })

        direction = 0
        name = ""
        # Breakout has priority over a pullback if the same close satisfies both.
        if breakout_up:
            direction, name = 1, "M1_RANGE_BREAKOUT_BUY"
        elif breakout_down:
            direction, name = -1, "M1_RANGE_BREAKOUT_SELL"
        elif pullback_buy and pattern_regime == "TREND_UP":
            direction, name = 1, "M1_EMA_PULLBACK_BUY"
        elif pullback_sell and pattern_regime == "TREND_DOWN":
            direction, name = -1, "M1_EMA_PULLBACK_SELL"
        elif pullback_buy or pullback_sell:
            result["bar_pattern_rejection_reason"] = "PULLBACK_OUTSIDE_DIRECTIONAL_TREND_REGIME"
        result["bar_pattern_candidate"] = (
            "RANGE_BREAKOUT" if raw_breakout_up or raw_breakout_down
            else "TREND_PULLBACK" if pullback_buy or pullback_sell else ""
        )

        if direction and gap_atr <= self.max_signal_gap_atr:
            directional_close = close_position if direction > 0 else 1.0 - close_position
            body_quality = min(1.0, body_ratio / 0.75)
            close_quality = min(1.0, max(0.0, (directional_close - 0.50) / 0.50))
            if "BREAKOUT" in name:
                extension = (
                    (bar.close - prior_high) / atr if direction > 0
                    else (prior_low - bar.close) / atr
                )
                trigger_quality = min(1.0, max(0.0, extension / 0.50))
            else:
                reclaim = (
                    (bar.close - ema9) / atr if direction > 0
                    else (ema9 - bar.close) / atr
                )
                trigger_quality = min(1.0, max(0.0, reclaim / 0.35))
            gap_quality = min(1.0, max(0.0, 1.0 - gap_atr / self.max_signal_gap_atr))
            quality_score = round(
                30.0 * body_quality + 25.0 * close_quality
                + 25.0 * trigger_quality + 20.0 * gap_quality, 2
            )
            result["bar_pattern_confirmed"] = 1.0
            result["bar_pattern_direction_code"] = float(direction)
            result["bar_pattern_name"] = name
            result["bar_pattern_quality_score"] = quality_score
            result["bar_pattern_signal_close"] = float(closed_bar.close)
            result["bar_pattern_invalidation_price"] = (
                float(prior_high) if "BREAKOUT" in name and direction > 0
                else float(prior_low) if "BREAKOUT" in name and direction < 0
                else float(bar.low) if direction > 0
                else float(bar.high) if direction < 0
                else None
            )
            result["_bar_pattern_signal_at_monotonic"] = float(now)
        return result

    def update(
        self, ticker: str, price: float, now: float | None = None, event_timestamp: object | None = None
    ) -> dict[str, Any]:
        """Observe a price update; return measured features and an optional fresh pattern.

        `now` is monotonic seconds so signal freshness is immune to wall-clock jumps.
        The signal is emitted only on a minute boundary that closes a valid candle.
        """
        result = self._empty()
        symbol = str(ticker or "").strip().upper().split("@")[0]
        try:
            value = float(price)
        except (TypeError, ValueError):
            return result
        if not symbol or not math.isfinite(value) or value <= 0:
            return result
        stamp = time.monotonic() if now is None else float(now)
        if not math.isfinite(stamp) or stamp < 0:
            return result
        state = self._state(symbol)
        prior_source = state.get("clock_source")
        prior_is_exchange = prior_source in {"exchange", "exchange_fallback"}
        prior_event_time = float(state.get("last_event_time", 0.0) or 0.0)
        prior_event_monotonic = float(state.get("last_event_monotonic", 0.0) or 0.0)
        event_epoch = _event_epoch_seconds(event_timestamp)
        if (
            event_epoch is not None and prior_is_exchange and prior_event_time > 0.0
            and event_epoch + 1.0 < prior_event_time
        ):
            # A delayed event timestamp must not move the per-symbol M1 clock
            # backwards. Treat this tick as timestamp-missing and continue the
            # already established exchange clock using monotonic elapsed time.
            event_epoch = None
        if event_epoch is not None:
            clock_source = "exchange"
            bucket_time = max(event_epoch, prior_event_time) if prior_is_exchange else event_epoch
        elif prior_is_exchange:
            clock_source = "exchange_fallback"
            elapsed = max(0.0, stamp - prior_event_monotonic) if prior_event_monotonic > 0.0 else 0.0
            bucket_time = prior_event_time + elapsed if prior_event_time > 0.0 else stamp
        else:
            clock_source = "monotonic"
            bucket_time = stamp
        bucket = int(bucket_time // self.bar_seconds)
        next_is_exchange = clock_source in {"exchange", "exchange_fallback"}
        if prior_source is not None and prior_is_exchange != next_is_exchange:
            # Monotonic-relative and epoch buckets are incomparable. Only this
            # true clock-domain transition invalidates completed-bar continuity.
            state["bars"].clear()
            state.pop("_closed_summary_cache", None)
            state["current"] = None
            state["last_closed_bar_monotonic"] = 0.0
            state.pop("_last_confirmed_pattern", None)
        state["clock_source"] = clock_source
        state["last_event_time"] = bucket_time
        state["last_event_monotonic"] = stamp
        current: MinuteBar | None = state.get("current")
        if current is None:
            state["current"] = MinuteBar(bucket, value, value, value, value)
            return self._attach_recent_pattern(
                state, self._summarize(state, value, stamp), stamp, value
            )
        if bucket < current.bucket:
            # Out-of-order clock/test data must not corrupt a candle, but the
            # observed price must still be checked against a cached signal's
            # invalidation level before that signal can reach candidate logic.
            return self._attach_recent_pattern(
                state, self._summarize(state, value, stamp), stamp, value
            )
        if bucket == current.bucket:
            current.update(value)
            return self._attach_recent_pattern(
                state, self._summarize(state, value, stamp), stamp, value
            )

        # Finalize the just-finished observed bar. Do not fabricate empty bars.
        closed = current
        gap_minutes = bucket - closed.bucket
        if gap_minutes >= 5:
            # Do not carry EMA/ATR regime across a long data outage or overnight.
            state["bars"].clear()
            state.pop("_closed_summary_cache", None)
            state.pop("_last_confirmed_pattern", None)
            state["last_closed_bar_monotonic"] = 0.0
            state["current"] = MinuteBar(bucket, value, value, value, value)
            return self._summarize(state, value, stamp)
        state["bars"].append(closed)
        # The prior candle ended before the current event when minute buckets
        # were skipped. Estimate its close-time on the local monotonic clock so
        # the ATR freshness guard does not treat a delayed close as a fresh bar.
        elapsed_after_bar_close = (
            max(0.0, bucket_time - bucket * self.bar_seconds)
            + max(0, gap_minutes - 1) * self.bar_seconds
        )
        state["last_closed_bar_monotonic"] = stamp - elapsed_after_bar_close
        state["current"] = MinuteBar(bucket, value, value, value, value)
        # A new completed candle supersedes the prior trigger; gaps cannot
        # inherit an older setup.
        state.pop("_last_confirmed_pattern", None)
        if gap_minutes != 1:
            return self._summarize(state, value, stamp)

        metrics = self._pattern_for_closed_bar(state, closed, value, stamp)
        if float(metrics.get("bar_pattern_confirmed", 0.0) or 0.0) >= 0.5:
            state["_last_confirmed_pattern"] = {
                key: metrics.get(key) for key in self._RECENT_PATTERN_FIELDS
            }
        return self._attach_recent_pattern(state, metrics, stamp, value)
