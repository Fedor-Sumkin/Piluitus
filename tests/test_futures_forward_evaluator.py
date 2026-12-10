from __future__ import annotations

import unittest
from types import SimpleNamespace
from datetime import datetime, timedelta, timezone

from futures.forward_evaluator import FuturesForwardEvaluator


class FuturesForwardEvaluatorTests(unittest.TestCase):
    def setUp(self):
        self.engine = FuturesForwardEvaluator({
            "Si-3.27@RTSX": {
                "price_tick": "1",
                "tick_value": "1",
                "fee_round_trip": "2",
                "slippage_ticks_per_side": "0.5",
            }
        }, horizons_seconds=(60, 180), max_records=20)
        self.start = datetime(2026, 12, 8, 10, 0, tzinfo=timezone.utc)
        self.ready = SimpleNamespace(
            status="SHADOW_READY", setup="PULLBACK_CONTINUATION", direction="BUY"
        )

    def observe(self, seconds, price, scenario=None, *, is_trade=True):
        return self.engine.observe(
            symbol="Si-3.27@RTSX", scenario=scenario, price=str(price),
            timestamp=(self.start + timedelta(seconds=seconds)).isoformat(),
            received_monotonic=100.0 + seconds,
            spread_ticks="2", is_trade=is_trade,
        )

    def test_records_forward_horizons_and_net_costs(self):
        self.assertEqual(self.observe(0, 100, self.ready), ())
        self.assertEqual(self.observe(30, 103, self.ready), ())
        outcomes = self.observe(95, 104, self.ready)
        self.assertEqual(len(outcomes), 1)
        result = outcomes[0]
        self.assertEqual(result.horizon_seconds, 60)
        self.assertEqual(result.gross_markout_ticks, 1)
        self.assertEqual(result.mfe_ticks, 1)
        self.assertEqual(result.mae_ticks, 0)
        self.assertEqual(result.entry_spread_ticks, 2)
        self.assertEqual(result.exit_spread_ticks, 2)
        self.assertEqual(result.spread_cost_ticks, 4)
        self.assertEqual(result.slippage_cost_ticks, 1)
        self.assertEqual(result.fee_cost_ticks, 2)
        self.assertEqual(result.net_markout_ticks, -6)
        self.assertEqual(self.observe(215, 105, self.ready)[0].horizon_seconds, 180)

    def test_book_confirmed_setup_enters_on_first_later_trade_print(self):
        self.engine.observe(
            symbol="Si-3.27@RTSX", scenario=self.ready, price=None,
            timestamp=self.start.isoformat(), received_monotonic=100,
            spread_ticks="2", is_trade=False,
        )
        self.assertEqual(self.engine.diagnostics()["pending_setups"], 1)
        self.assertEqual(self.engine.diagnostics()["active_samples"], 0)
        self.observe(5, 100, self.ready)
        self.assertEqual(self.engine.diagnostics()["active_samples"], 1)
        result = self.observe(65, 101, self.ready)
        self.assertEqual(result[0].horizon_seconds, 60)
        self.assertEqual(result[0].entry_price, 100)

    def test_sell_direction_and_adverse_excursion(self):
        sell = SimpleNamespace(status="SHADOW_READY", setup="FAILED_BREAKOUT", direction="SELL")
        self.observe(0, 100, sell)
        self.observe(10, 103, sell)
        self.observe(30, 105, sell)
        result = self.observe(71, 99, sell)[0]
        self.assertEqual(result.gross_markout_ticks, 4)
        self.assertEqual(result.mae_ticks, 2)

    def test_late_print_does_not_backfill_missed_horizons(self):
        self.observe(0, 100, self.ready)
        self.observe(10, 100, self.ready)
        outcomes = self.observe(210, 105, self.ready)
        self.assertEqual(outcomes, ())
        diagnostics = self.engine.diagnostics()
        self.assertEqual(diagnostics["counts"]["horizon_60_missed"], 1)
        self.assertEqual(diagnostics["counts"]["horizon_180_missed"], 1)
        self.assertEqual(diagnostics["active_samples"], 0)

    def test_missing_fee_or_tick_value_fails_closed(self):
        engine = FuturesForwardEvaluator({
            "Si-3.27@RTSX": {"price_tick": "1", "tick_value": "1"}
        })
        engine.observe(
            symbol="Si-3.27@RTSX", scenario=self.ready, price="100",
            timestamp=self.start.isoformat(), received_monotonic=1, spread_ticks="1",
        )
        self.assertEqual(engine.diagnostics()["active_samples"], 0)
        self.assertEqual(engine.diagnostics()["counts"]["missing_economics_config"], 1)

    def test_forward_economics_do_not_fall_back_across_mics(self):
        engine = FuturesForwardEvaluator({
            "Si-3.27@RTSX": {
                "price_tick": "1", "tick_value": "1",
                "fee_round_trip": "2", "slippage_ticks_per_side": "0.5",
            }
        }, horizons_seconds=(60, 180), max_records=20)
        engine.observe(
            symbol="Si-3.27@OTHER", scenario=self.ready, price="100",
            timestamp=self.start.isoformat(), received_monotonic=100,
            spread_ticks="2",
        )
        self.assertEqual(engine.diagnostics()["active_samples"], 0)
        self.assertEqual(engine.diagnostics()["counts"]["missing_economics_config"], 1)


    def test_one_sample_per_ready_episode(self):
        self.observe(0, 100, self.ready)
        self.observe(10, 101, self.ready)
        self.assertEqual(self.engine.diagnostics()["counts"]["scenario_samples_started"], 1)
        self.observe(20, 101, SimpleNamespace(status="BLOCKED", setup=None, direction=None))
        self.observe(30, 100, self.ready)
        self.observe(40, 100, self.ready)
        self.assertEqual(self.engine.diagnostics()["counts"]["scenario_samples_started"], 2)

    def test_out_of_order_event_does_not_corrupt_sample(self):
        self.observe(0, 100, self.ready)
        self.observe(30, 103, self.ready)
        self.observe(20, 99, self.ready)
        self.assertEqual(self.engine.diagnostics()["counts"]["out_of_order_mark"], 1)


if __name__ == "__main__":
    unittest.main()
