from __future__ import annotations

import unittest
from datetime import datetime, timezone

import pytest

pytestmark = pytest.mark.smoke

from futures.order_flow import build_order_flow_snapshot
from futures.scenarios import (
    MarketStructureContext,
    ScenarioPolicy,
    assess_futures_scenario,
)


class FuturesScenarioTests(unittest.TestCase):
    def setUp(self) -> None:
        stamp = datetime.now(timezone.utc).isoformat()
        self.now = 200.0
        self.book = {
            "symbol": "Si-3.27",
            "timestamp": stamp,
            "received_monotonic": 199.9,
            "quantity_unit": "CONTRACTS",
            "source": "test",
            "bids": [{"price": "92000", "quantity": "20"}],
            "asks": [{"price": "92001", "quantity": "5"}],
        }
        self.previous = {
            **self.book,
            "received_monotonic": 199.8,
            "bids": [{"price": "92000", "quantity": "15"}],
            "asks": [{"price": "92001", "quantity": "10"}],
        }
        self.trades = [{
            "symbol": "Si-3.27", "price": "92001", "size": "10",
            "side": "BUY", "timestamp": stamp, "received_monotonic": 199.95,
        }]
        self.snapshot = build_order_flow_snapshot(
            self.book, self.trades, previous_book=self.previous,
            now_monotonic=self.now, price_tick="1",
        )

    def test_trend_continuation_requires_aligned_structure_and_flow(self) -> None:
        result = assess_futures_scenario(
            self.snapshot,
            MarketStructureContext("TREND", "BUY", source="bar-structure"),
        )
        self.assertEqual(result.status, "SHADOW_READY")
        self.assertEqual(result.setup, "TREND_CONTINUATION")
        self.assertEqual(result.direction, "BUY")
        self.assertFalse(result.blockers)

    def test_failed_breakout_opposing_the_trend_blocks_continuation_candidate(self) -> None:
        result = assess_futures_scenario(
            self.snapshot,
            MarketStructureContext("TREND", "BUY", failed_breakout_direction="BUY",
                                   source="bar-structure"),
        )
        self.assertEqual(result.status, "BLOCKED")
        self.assertEqual(result.reason, "CONFLICTING_STRUCTURE_SIGNALS")
        self.assertIn("CONFLICTING_STRUCTURE_SIGNALS", result.blockers)

    def test_failed_breakout_aligned_with_trend_does_not_create_false_conflict(self) -> None:
        result = assess_futures_scenario(
            self.snapshot,
            MarketStructureContext("TREND", "BUY", failed_breakout_direction="SELL",
                                   source="bar-structure"),
        )
        self.assertEqual(result.setup, "TREND_CONTINUATION")
        self.assertEqual(result.direction, "BUY")


    def test_confirmed_pullback_is_distinguished_from_trend_continuation(self) -> None:
        result = assess_futures_scenario(
            self.snapshot,
            MarketStructureContext("TREND", "BUY", pullback_confirmed=True),
        )
        self.assertEqual(result.setup, "PULLBACK_CONTINUATION")

    def test_opposing_flow_blocks_candidate(self) -> None:
        result = assess_futures_scenario(
            self.snapshot,
            MarketStructureContext("TREND", "SELL"),
        )
        self.assertEqual(result.status, "BLOCKED")
        self.assertIn("QUEUE_IMBALANCE_NOT_SUPPORTIVE", result.blockers)

    def test_failed_upside_breakout_maps_to_sell(self) -> None:
        result = assess_futures_scenario(
            self.snapshot,
            MarketStructureContext("RANGE", "NEUTRAL", failed_breakout_direction="BUY"),
        )
        self.assertEqual(result.setup, "FAILED_BREAKOUT")
        self.assertEqual(result.direction, "SELL")
        self.assertEqual(result.status, "BLOCKED")

    def test_missing_setup_is_observe_not_a_trade(self) -> None:
        result = assess_futures_scenario(
            self.snapshot,
            MarketStructureContext("MIXED", "NEUTRAL"),
        )
        self.assertEqual(result.status, "OBSERVE")
        self.assertIsNone(result.direction)

    def test_stale_structure_fails_closed(self) -> None:
        result = assess_futures_scenario(
            self.snapshot,
            MarketStructureContext("TREND", "BUY", structure_age_sec=20),
        )
        self.assertEqual(result.reason, "STALE_MARKET_STRUCTURE")
        self.assertEqual(result.status, "BLOCKED")

    def test_low_trade_coverage_blocks_shadow_ready(self) -> None:
        policy = ScenarioPolicy(min_classified_trade_ratio=1.01)
        result = assess_futures_scenario(
            self.snapshot,
            MarketStructureContext("TREND", "BUY"),
            policy,
        )
        self.assertIn("TRADE_CLASSIFICATION_COVERAGE_LOW", result.blockers)


if __name__ == "__main__":
    unittest.main()
