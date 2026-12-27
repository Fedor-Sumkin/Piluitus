from __future__ import annotations

import unittest
from unittest.mock import patch

from minute_bar_patterns import MinuteBar, MinuteBarPatternEngine


class MinuteBarBreakoutConfirmationTests(unittest.TestCase):
    def _engine(self, extension: str = "0.10") -> MinuteBarPatternEngine:
        with patch(
            "minute_bar_patterns.get_parameter",
            side_effect=lambda name, default=None: extension
            if name == "M1_BREAKOUT_EXTENSION_ATR" else default,
        ):
            return MinuteBarPatternEngine()

    def _bars(self) -> tuple[dict, MinuteBar]:
        # Five preceding closed bars define a 100.0 high and approximately 2.0 ATR.
        bars = [
            MinuteBar(bucket=i, open=99.0, high=100.0, low=98.0, close=99.5, ticks=4)
            for i in range(5)
        ]
        # A strong bullish close just 0.075 ATR beyond the range: it used to pass
        # the 0.05 ATR threshold but should fail the new 0.10 ATR confirmation.
        weak = MinuteBar(bucket=5, open=99.5, high=100.30, low=99.5, close=100.15, ticks=4)
        return {"bars": __import__("collections").deque(bars + [weak]), "last_closed_bar_monotonic": 100.0}, weak

    def test_breakout_needs_ten_percent_atr_extension_by_default(self) -> None:
        engine = self._engine()
        state, closed = self._bars()
        result = engine._pattern_for_closed_bar(state, closed, 100.15, 100.0)
        self.assertEqual(result["bar_breakout_up"], 0.0)
        self.assertEqual(result["bar_pattern_confirmed"], 0.0)
        self.assertAlmostEqual(result["bar_breakout_extension_atr"], 0.10)

    def test_stronger_breakout_is_still_detected(self) -> None:
        engine = self._engine()
        bars = [
            MinuteBar(bucket=i, open=99.0, high=100.0, low=98.0, close=99.5, ticks=4)
            for i in range(5)
        ]
        strong = MinuteBar(bucket=5, open=99.5, high=100.5, low=99.5, close=100.4, ticks=4)
        state = {"bars": __import__("collections").deque(bars + [strong]), "last_closed_bar_monotonic": 100.0}
        result = engine._pattern_for_closed_bar(state, strong, 100.4, 100.0)
        self.assertEqual(result["bar_breakout_up"], 1.0)
        self.assertEqual(result["bar_pattern_name"], "M1_RANGE_BREAKOUT_BUY")
        self.assertGreater(result["bar_pattern_quality_score"], 0.0)
        self.assertLessEqual(result["bar_pattern_quality_score"], 100.0)
        self.assertAlmostEqual(result["bar_pattern_signal_close"], strong.close)

    def test_historical_bars_with_unknown_tick_counts_can_confirm_live_breakout(self) -> None:
        engine = self._engine()
        history = [
            MinuteBar(bucket=i, open=99.0, high=100.0, low=98.0, close=99.5, ticks=0)
            for i in range(5)
        ]
        signal = MinuteBar(
            bucket=5, open=99.5, high=100.5, low=99.5, close=100.4, ticks=4
        )
        state = {
            "bars": __import__("collections").deque(history + [signal]),
            "last_closed_bar_monotonic": 100.0,
        }

        result = engine._pattern_for_closed_bar(state, signal, 100.4, 100.0)

        self.assertEqual(result["bar_pattern_confirmed"], 1.0)
        self.assertEqual(result["bar_pattern_direction_code"], 1.0)
        self.assertEqual(result["bar_pattern_name"], "M1_RANGE_BREAKOUT_BUY")

    def test_breakout_is_rejected_if_next_minute_quote_reenters_range(self) -> None:
        engine = self._engine()
        bars = [
            MinuteBar(bucket=i, open=99.0, high=100.0, low=98.0, close=99.5, ticks=4)
            for i in range(5)
        ]
        strong = MinuteBar(bucket=5, open=99.5, high=100.5, low=99.5, close=100.4, ticks=4)
        state = {"bars": __import__("collections").deque(bars + [strong]), "last_closed_bar_monotonic": 100.0}
        result = engine._pattern_for_closed_bar(state, strong, 99.95, 100.0)
        self.assertEqual(result["bar_breakout_up"], 0.0)
        self.assertEqual(result["bar_pattern_confirmed"], 0.0)
        self.assertEqual(result["bar_pattern_rejection_reason"], "BREAKOUT_REENTERED_RANGE")

    def test_breakout_rejects_long_wick_or_weak_body(self) -> None:
        engine = self._engine()
        bars = [
            MinuteBar(bucket=i, open=99.0, high=100.0, low=98.0, close=99.5, ticks=4)
            for i in range(5)
        ]
        weak = MinuteBar(bucket=5, open=99.0, high=101.0, low=98.9, close=100.3, ticks=4)
        state = {"bars": __import__("collections").deque(bars + [weak]), "last_closed_bar_monotonic": 100.0}
        result = engine._pattern_for_closed_bar(state, weak, 100.3, 100.0)
        self.assertEqual(result["bar_breakout_up"], 0.0)
        self.assertEqual(result["bar_pattern_confirmed"], 0.0)
        self.assertEqual(result["bar_pattern_rejection_reason"], "BREAKOUT_CANDLE_WEAK_OR_WICK_REJECTED")

    def test_breakout_rejects_exhausted_extension(self) -> None:
        engine = self._engine()
        bars = [
            MinuteBar(bucket=i, open=99.0, high=100.0, low=98.0, close=99.5, ticks=4)
            for i in range(5)
        ]
        exhausted = MinuteBar(bucket=5, open=99.5, high=102.0, low=99.5, close=101.8, ticks=4)
        state = {"bars": __import__("collections").deque(bars + [exhausted]), "last_closed_bar_monotonic": 100.0}
        result = engine._pattern_for_closed_bar(state, exhausted, 101.8, 100.0)
        self.assertEqual(result["bar_breakout_up"], 0.0)
        self.assertEqual(result["bar_pattern_confirmed"], 0.0)
        self.assertEqual(result["bar_pattern_rejection_reason"], "BREAKOUT_OVEREXTENDED")

    def test_pattern_atr_uses_latest_contiguous_suffix_after_earlier_gap(self) -> None:
        engine = self._engine()
        old = [
            MinuteBar(bucket=i, open=90.0, high=110.0, low=80.0, close=95.0, ticks=4)
            for i in range(10)
        ]
        recent = [
            MinuteBar(bucket=20 + i, open=99.0, high=100.0, low=98.0, close=99.5, ticks=4)
            for i in range(6)
        ]
        state = {"bars": __import__("collections").deque(old + recent), "last_closed_bar_monotonic": 100.0}
        result = engine._pattern_for_closed_bar(state, recent[-1], 99.5, 100.0)
        expected = engine.get_atr_snapshot_from_bars(old + recent)["atr"]
        self.assertAlmostEqual(result["bar_atr"], expected)
        self.assertLess(result["bar_atr"], 10.0)

    def test_summary_ema_uses_full_available_history_not_truncated_tail(self) -> None:
        engine = self._engine()
        bars = [
            MinuteBar(bucket=i, open=100.0 + i, high=101.0 + i, low=99.0 + i, close=100.0 + i, ticks=4)
            for i in range(80)
        ]
        state = {"bars": __import__("collections").deque(bars), "last_closed_bar_monotonic": 100.0}
        result = engine._summarize(state, 179.0, 100.0)
        closes = [bar.close for bar in bars]
        self.assertAlmostEqual(result["bar_ema9"], engine._ema(closes, 9))
        self.assertAlmostEqual(result["bar_ema21"], engine._ema(closes, 21))
        self.assertGreater(result["bar_ema21_slope_atr"], 0.0)

    def test_flat_market_has_no_directional_ema_slope(self) -> None:
        engine = self._engine()
        bars = [
            MinuteBar(bucket=i, open=100.0, high=101.0, low=99.0, close=100.0, ticks=4)
            for i in range(40)
        ]
        state = {"bars": __import__("collections").deque(bars), "last_closed_bar_monotonic": 100.0}
        result = engine._summarize(state, 100.0, 100.0)
        self.assertAlmostEqual(result["bar_ema21_slope_atr"], 0.0)

    def test_confirmed_pattern_remains_available_on_following_quote_ticks(self) -> None:
        engine = self._engine()
        prior = [
            MinuteBar(bucket=i, open=99.0, high=100.0, low=98.0, close=99.5, ticks=4)
            for i in range(5)
        ]
        breakout = MinuteBar(
            bucket=5, open=99.5, high=100.5, low=99.5, close=100.4, ticks=4
        )
        engine._states["SBER"] = {
            "current": breakout,
            "bars": __import__("collections").deque(prior, maxlen=engine.history_bars),
            "last_closed_bar_monotonic": 359.0,
            "clock_source": "monotonic",
            "last_event_time": 359.0,
            "last_event_monotonic": 359.0,
        }

        # First quote in the next minute closes and confirms the M1 breakout.
        first = engine.update("SBER", 100.4, now=360.0)
        self.assertEqual(first["bar_pattern_confirmed"], 1.0)
        self.assertEqual(first["bar_pattern_name"], "M1_RANGE_BREAKOUT_BUY")
        self.assertEqual(first["_bar_pattern_signal_at_monotonic"], 360.0)

        # A later quote in the same minute retains the original trigger.
        later = engine.update("SBER", 100.42, now=361.0)
        self.assertEqual(later["bar_pattern_confirmed"], 1.0)
        self.assertEqual(later["bar_pattern_name"], "M1_RANGE_BREAKOUT_BUY")
        self.assertEqual(later["_bar_pattern_signal_at_monotonic"], 360.0)
        self.assertEqual(later["bar_pattern_signal_age_sec"], 1.0)

    def test_cached_breakout_is_invalidated_when_price_reenters_prior_range(self) -> None:
        engine = self._engine()
        prior = [
            MinuteBar(bucket=i, open=99.0, high=100.0, low=98.0, close=99.5, ticks=4)
            for i in range(5)
        ]
        breakout = MinuteBar(
            bucket=5, open=99.5, high=100.5, low=99.5, close=100.4, ticks=4
        )
        engine._states["SBER"] = {
            "current": breakout,
            "bars": __import__("collections").deque(prior, maxlen=engine.history_bars),
            "last_closed_bar_monotonic": 359.0,
            "clock_source": "monotonic",
            "last_event_time": 359.0,
            "last_event_monotonic": 359.0,
        }
        confirmed = engine.update("SBER", 100.4, now=360.0)
        self.assertEqual(confirmed["bar_pattern_confirmed"], 1.0)
        self.assertEqual(confirmed["bar_pattern_invalidation_price"], 100.0)

        reentered = engine.update("SBER", 99.95, now=361.0)
        self.assertEqual(reentered["bar_pattern_confirmed"], 0.0)
        self.assertEqual(reentered["bar_pattern_name"], "")

    def test_confirmed_pattern_expires_after_configured_freshness_window(self) -> None:
        engine = self._engine()
        prior = [
            MinuteBar(bucket=i, open=99.0, high=100.0, low=98.0, close=99.5, ticks=4)
            for i in range(5)
        ]
        breakout = MinuteBar(
            bucket=5, open=99.5, high=100.5, low=99.5, close=100.4, ticks=4
        )
        engine._states["SBER"] = {
            "current": breakout,
            "bars": __import__("collections").deque(prior, maxlen=engine.history_bars),
            "last_closed_bar_monotonic": 359.0,
            "clock_source": "monotonic",
            "last_event_time": 359.0,
            "last_event_monotonic": 359.0,
        }
        confirmed = engine.update("SBER", 100.4, now=360.0)
        self.assertEqual(confirmed["bar_pattern_confirmed"], 1.0)

        expired = engine.update("SBER", 100.4, now=376.0)
        self.assertEqual(expired["bar_pattern_confirmed"], 0.0)
        self.assertEqual(expired["bar_pattern_name"], "")
        self.assertIsNone(expired["bar_pattern_signal_age_sec"])

    def test_unmeasured_candle_geometry_is_not_reported_as_neutral_numeric_data(self):
        metrics = MinuteBarPatternEngine._empty()
        self.assertIsNone(metrics["bar_body_ratio"])
        self.assertIsNone(metrics["bar_close_position"])
        self.assertIsNone(metrics["bar_signal_gap_atr"])


    def test_out_of_order_tick_still_invalidates_cached_pattern_for_both_sides(self) -> None:
        from collections import deque

        scenarios = (
            ("BUY", "M1_RANGE_BREAKOUT_BUY", 1.0, 99.95),
            ("SELL", "M1_RANGE_BREAKOUT_SELL", -1.0, 100.05),
        )
        for side, pattern_name, direction_code, stale_price in scenarios:
            with self.subTest(side=side):
                engine = self._engine()
                state = {
                    # The next event's clock bucket is 6 while the in-progress
                    # candle is already at 7: this exercises the out-of-order
                    # branch without moving the monotonic signal clock backwards.
                    "current": MinuteBar(
                        bucket=7, open=100.0, high=101.0, low=99.0, close=100.5, ticks=4
                    ),
                    "bars": deque(),
                    "last_closed_bar_monotonic": 361.0,
                    "clock_source": "monotonic",
                    "last_event_time": 421.0,
                    "last_event_monotonic": 361.0,
                    "_last_confirmed_pattern": {
                        "bar_pattern_confirmed": 1.0,
                        "bar_pattern_direction_code": direction_code,
                        "bar_pattern_name": pattern_name,
                        "bar_pattern_invalidation_price": 100.0,
                        "_bar_pattern_signal_at_monotonic": 361.0,
                    },
                }
                engine._states["SBER"] = state

                metrics = engine.update("SBER", stale_price, now=362.0)

                self.assertEqual(metrics["bar_pattern_confirmed"], 0.0)
                self.assertEqual(metrics["bar_pattern_name"], "")
                self.assertNotIn("_last_confirmed_pattern", state)

if __name__ == "__main__":
    unittest.main()
