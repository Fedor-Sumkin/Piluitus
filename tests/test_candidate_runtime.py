from __future__ import annotations

import unittest
from unittest.mock import patch

from strategy.candidate_runtime import CandidateRuntime


class CandidateRuntimeTests(unittest.TestCase):
    def test_reservation_uses_m1_close_stamp_as_fingerprint(self):
        runtime = CandidateRuntime(cooldown_sec=8.0)
        first = {"bar_pattern_name": "M1_RANGE_BREAKOUT", "_bar_pattern_signal_at_monotonic": 100.0}
        next_candle = {"bar_pattern_name": "M1_RANGE_BREAKOUT", "_bar_pattern_signal_at_monotonic": 101.0}

        self.assertTrue(runtime.reserve("SBER", "BUY", first))
        runtime.release("SBER")
        self.assertTrue(runtime.reserve("SBER", "BUY", next_candle))

    def test_same_candle_is_deduplicated_after_release(self):
        runtime = CandidateRuntime(cooldown_sec=8.0)
        metrics = {"bar_pattern_name": "M1_RANGE_BREAKOUT", "_bar_pattern_signal_at_monotonic": 100.0}

        self.assertTrue(runtime.reserve("SBER", "BUY", metrics))
        runtime.release("SBER")
        self.assertFalse(runtime.reserve("SBER", "BUY", metrics))

    def test_pending_ticker_reservation_is_exclusive(self):
        runtime = CandidateRuntime()
        self.assertTrue(runtime.reserve("SBER", "BUY", {}))
        self.assertFalse(runtime.reserve("SBER", "SELL", {}))
        runtime.release("SBER")
        self.assertTrue(runtime.reserve("SBER", "SELL", {}))

    def test_clear_resets_pending_and_cooldown(self):
        runtime = CandidateRuntime()
        self.assertTrue(runtime.reserve("SBER", "BUY", {}))
        runtime.clear()
        self.assertTrue(runtime.reserve("SBER", "BUY", {}))

    def test_expiry_delegates_to_shared_market_ttl_policy(self):
        with patch("strategy.candidate_runtime.candidate_is_expired", return_value=True) as policy:
            self.assertTrue(CandidateRuntime.is_expired(100.0, now=106.0, ttl_sec=5.0))
        policy.assert_called_once_with(100.0, now=106.0, ttl_sec=5.0)


if __name__ == "__main__":
    unittest.main()
