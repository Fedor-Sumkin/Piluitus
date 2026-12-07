from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone

from futures.market_structure import (
    MarketStructureDataError,
    MarketStructurePolicy,
    analyze_market_structure,
)


class FuturesMarketStructureTests(unittest.TestCase):
    def make_bars(self, rows, *, received_start=100.0, symbol="Si-3.27"):
        start = datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc)
        result = []
        for idx, (opening, high, low, close) in enumerate(rows):
            result.append({
                "symbol": symbol,
                "open": str(opening), "high": str(high), "low": str(low),
                "close": str(close), "volume": "10",
                "timestamp": (start + timedelta(minutes=idx)).isoformat(),
                "received_monotonic": received_start + idx,
                "is_closed": True,
            })
        return result

    def test_higher_highs_and_higher_lows_detect_uptrend_and_pullback_resume(self) -> None:
        bars = self.make_bars([
            (100, 102, 99, 101),
            (102, 105, 100, 104),
            (103, 104, 101, 102),
            (104, 108, 102, 107),
            (106, 107, 104, 105),
            (107, 111, 105, 110),
            (109, 110, 107, 108),
            (109, 114, 108, 113),
        ])
        result = analyze_market_structure(bars, now_monotonic=108)
        self.assertEqual(result.context.regime, "TREND")
        self.assertEqual(result.context.trend_direction, "BUY")
        self.assertTrue(result.context.pullback_confirmed)
        self.assertEqual(result.reason, "TREND_STRUCTURE_CONFIRMED")

    def test_failed_upside_breakout_is_detected_in_range(self) -> None:
        bars = self.make_bars([
            (100, 103, 98, 101),
            (101, 104, 99, 102),
            (102, 103, 98, 100),
            (100, 105, 99, 103),
            (103, 104, 98, 101),
            (101, 104, 99, 102),
            (102, 103, 98, 100),
            (102, 106, 99, 104),
        ])
        result = analyze_market_structure(bars, now_monotonic=108)
        self.assertEqual(result.context.regime, "RANGE")
        self.assertEqual(result.context.failed_breakout_direction, "BUY")
        self.assertEqual(result.failed_breakout_level, 105)

    def test_stale_bars_return_neutral_context(self) -> None:
        bars = self.make_bars([(100, 102, 99, 101)] * 8)
        result = analyze_market_structure(
            bars, now_monotonic=200,
            policy=MarketStructurePolicy(max_bar_age_sec=10),
        )
        self.assertEqual(result.reason, "STALE_BARS")
        self.assertEqual(result.context.trend_direction, "NEUTRAL")

    def test_incomplete_bar_is_rejected(self) -> None:
        bars = self.make_bars([(100, 102, 99, 101)] * 8)
        bars[-1]["is_closed"] = False
        with self.assertRaises(MarketStructureDataError):
            analyze_market_structure(bars, now_monotonic=108)

    def test_mixed_symbols_are_rejected(self) -> None:
        bars = self.make_bars([(100, 102, 99, 101)] * 8)
        bars[-1]["symbol"] = "IMOEXF"
        with self.assertRaises(MarketStructureDataError):
            analyze_market_structure(bars, now_monotonic=108)

    def test_non_monotonic_bars_are_rejected(self) -> None:
        bars = self.make_bars([(100, 102, 99, 101)] * 8)
        bars[-1]["received_monotonic"] = bars[-2]["received_monotonic"]
        with self.assertRaises(MarketStructureDataError):
            analyze_market_structure(bars, now_monotonic=108)

    def test_invalid_ohlc_is_rejected(self) -> None:
        bars = self.make_bars([(100, 102, 99, 101)] * 8)
        bars[0]["high"] = "98"
        with self.assertRaises(MarketStructureDataError):
            analyze_market_structure(bars, now_monotonic=108)


if __name__ == "__main__":
    unittest.main()
