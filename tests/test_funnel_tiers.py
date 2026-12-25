"""Regression tests for the Universe -> Qualified -> Active -> Reserve tiers."""
from __future__ import annotations

import unittest
from unittest.mock import patch

from screener_funnel import HFTMemoryScreener


class FunnelTierTests(unittest.TestCase):
    def test_production_defaults_bound_active_and_qualified_cohorts(self) -> None:
        with patch.dict("os.environ", {}, clear=True):
            screener = HFTMemoryScreener()
        self.assertEqual(screener.top_n, 8)
        self.assertEqual(screener.qualified_limit, 20)

    def test_legacy_active_limit_is_capped_at_ten(self) -> None:
        with patch.dict("os.environ", {
            "PILUITUS_FUNNEL_TOP_N": "15",
            "PILUITUS_FUNNEL_QUALIFIED_LIMIT": "25",
        }):
            screener = HFTMemoryScreener()
        self.assertEqual(screener.top_n, 10)
        self.assertEqual(screener.qualified_limit, 20)

    def test_active_members_are_in_qualified_and_remaining_members_are_reserve(self) -> None:
        screener = HFTMemoryScreener(top_n=8)
        screener.set_universe([f"T{i:02d}" for i in range(30)])
        screener.selection_ready = True
        screener.eligible_count = 30
        screener.selected_tickers = [f"T{i:02d}" for i in range(8)]
        screener._ranking = {
            f"T{i:02d}": {"score": float(100 - i), "rank": i + 1}
            for i in range(30)
        }
        status = screener.get_status()
        self.assertEqual(status["universe_count"], 30)
        self.assertEqual(status["active_count"], 8)
        self.assertEqual(status["qualified_count"], 20)
        self.assertEqual(status["reserve_count"], 12)
        self.assertEqual(status["qualified_tickers"][:8], status["active_tickers"])
        self.assertEqual(
            set(status["active_tickers"]) | set(status["reserve_tickers"]),
            set(status["qualified_tickers"]),
        )
        self.assertEqual(status["unqualified_count"], 10)

    def test_active_cohort_is_preserved_in_qualified_during_hysteresis(self) -> None:
        screener = HFTMemoryScreener(top_n=8)
        screener.set_universe([f"T{i:02d}" for i in range(30)])
        screener.selected_tickers = [f"T{i:02d}" for i in range(8)]
        screener._ranking = {
            f"T{i:02d}": {"score": float(100 - i), "rank": i + 1}
            for i in range(30)
        }
        screener._ranking["T00"]["score"] = -1.0
        status = screener.get_status()
        self.assertIn("T00", status["qualified_tickers"])
        self.assertEqual(len(status["qualified_tickers"]), 20)
        self.assertEqual(status["active_count"], 8)

    def test_active_cohort_survives_temporary_coverage_dip(self) -> None:
        screener = HFTMemoryScreener(top_n=8)
        screener.set_universe([f"T{i:02d}" for i in range(30)])
        screener.selection_ready = False
        screener.selected_tickers = [f"T{i:02d}" for i in range(8)]
        screener._ranking = {}

        status = screener.get_status()

        self.assertEqual(status["active_tickers"], screener.selected_tickers)
        self.assertEqual(status["selected_tickers"], screener.selected_tickers)
        self.assertEqual(status["active_count"], 8)
        self.assertEqual(status["selected_count"], 8)


if __name__ == "__main__":
    unittest.main()
