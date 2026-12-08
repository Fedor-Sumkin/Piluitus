from __future__ import annotations

import unittest

from screener_funnel import HFTMemoryScreener


class M1PatternEventLoggingTests(unittest.TestCase):
    def test_confirmed_pattern_is_logged_only_once_per_closed_bar(self):
        screener = HFTMemoryScreener()
        event = {
            "bar_pattern_confirmed": 1.0,
            "bar_pattern_name": "M1_RANGE_BREAKOUT_BUY",
            "_bar_pattern_signal_at_monotonic": 100.0,
        }

        self.assertTrue(screener._should_log_pattern_event("SBER", event))
        self.assertFalse(screener._should_log_pattern_event("SBER", event))

        next_bar = dict(event, _bar_pattern_signal_at_monotonic=160.0)
        self.assertTrue(screener._should_log_pattern_event("SBER", next_bar))

    def test_pattern_log_deduplication_is_per_ticker(self):
        screener = HFTMemoryScreener()
        event = {
            "bar_pattern_confirmed": 1.0,
            "bar_pattern_name": "M1_EMA_PULLBACK_SELL",
            "_bar_pattern_signal_at_monotonic": 100.0,
        }

        self.assertTrue(screener._should_log_pattern_event("SBER", event))
        self.assertTrue(screener._should_log_pattern_event("GAZP", event))
        self.assertFalse(screener._should_log_pattern_event("GAZP", event))

    def test_unconfirmed_or_invalid_pattern_is_not_logged(self):
        screener = HFTMemoryScreener()
        self.assertFalse(screener._should_log_pattern_event("SBER", {}))
        self.assertFalse(
            screener._should_log_pattern_event(
                "SBER",
                {
                    "bar_pattern_confirmed": 1.0,
                    "bar_pattern_name": "M1_RANGE_BREAKOUT_BUY",
                    "_bar_pattern_signal_at_monotonic": "bad",
                },
            )
        )


if __name__ == "__main__":
    unittest.main()
