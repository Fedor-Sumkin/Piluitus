from __future__ import annotations

import asyncio
import time
import unittest
from collections import deque
from unittest.mock import patch

from screener_funnel import HFTMemoryScreener


class TradeFlowMetricsTests(unittest.TestCase):
    def test_rolling_vwap_volume_spike_and_imbalance_use_unique_trade_events(self):
        state = {"trade_events": deque([
            (940.0, 99.0, 10.0, "BUY"), (950.0, 100.0, 10.0, "BUY"), (960.0, 101.0, 10.0, "BUY"),
            (970.0, 102.0, 10.0, "SELL"), (980.0, 103.0, 10.0, "BUY"),
            (990.0, 104.0, 10.0, "BUY"), (999.0, 105.0, 50.0, "BUY"),
        ])}
        metrics = HFTMemoryScreener._trade_metrics_locked(state, 1000.0)
        self.assertEqual(metrics["trade_data_ready"], 1.0)
        self.assertGreaterEqual(metrics["trade_history_coverage_sec"], 60.0)
        self.assertGreater(metrics["volume_spike"], 1.5)
        self.assertGreater(metrics["price_change_pct"], 0.0)
        self.assertGreater(metrics["trade_flow_imbalance_30s"], 0.0)
        self.assertGreater(metrics["trade_vwap_60s"], 100.0)
        self.assertLess(metrics["trade_vwap_60s"], 105.0)

    def test_aggressor_flow_readiness_requires_known_side_coverage(self):
        state = {"trade_events": deque([
            (940.0, 99.0, 10.0, "UNKNOWN"),
            (950.0, 100.0, 10.0, "UNKNOWN"),
            (960.0, 101.0, 10.0, "UNKNOWN"),
            (970.0, 102.0, 10.0, "BUY"),
            (980.0, 103.0, 10.0, "UNKNOWN"),
            (990.0, 104.0, 10.0, "UNKNOWN"),
            (999.0, 105.0, 50.0, "BUY"),
        ])}
        metrics = HFTMemoryScreener._trade_metrics_locked(state, 1000.0)
        self.assertEqual(metrics["trade_data_ready"], 1.0)
        self.assertEqual(metrics["trade_flow_ready"], 0.0)
        self.assertEqual(metrics["trade_flow_known_trade_count_30s"], 2)
        self.assertAlmostEqual(metrics["trade_flow_known_volume_share_30s"], 0.75)

    def test_aggressor_flow_is_ready_when_known_side_samples_cover_enough_volume(self):
        state = {"trade_events": deque([
            (940.0, 99.0, 10.0, "BUY"), (950.0, 100.0, 10.0, "BUY"),
            (960.0, 101.0, 10.0, "SELL"), (970.0, 102.0, 10.0, "SELL"),
            (980.0, 103.0, 10.0, "BUY"), (990.0, 104.0, 10.0, "BUY"),
            (999.0, 105.0, 50.0, "BUY"),
        ])}
        metrics = HFTMemoryScreener._trade_metrics_locked(state, 1000.0)
        self.assertEqual(metrics["trade_data_ready"], 1.0)
        self.assertEqual(metrics["trade_flow_ready"], 1.0)
        self.assertGreaterEqual(metrics["trade_flow_known_trade_count_30s"], 3)
        self.assertGreaterEqual(metrics["trade_flow_known_volume_share_30s"], 0.50)

    def test_volume_baseline_uses_median_and_resists_single_bucket_outlier(self):
        state = {"trade_events": deque([
            (940.0, 99.0, 10.0, "BUY"),
            (950.0, 100.0, 10.0, "BUY"),
            (960.0, 101.0, 1000.0, "BUY"),
            (970.0, 102.0, 10.0, "SELL"),
            (980.0, 103.0, 10.0, "BUY"),
            (990.0, 104.0, 10.0, "BUY"),
            (999.0, 105.0, 50.0, "BUY"),
        ])}
        metrics = HFTMemoryScreener._trade_metrics_locked(state, 1000.0)
        self.assertEqual(metrics["trade_data_ready"], 1.0)
        self.assertEqual(metrics["trade_volume_baseline_5s"], 10.0)
        self.assertEqual(metrics["volume_spike"], 5.0)
        self.assertEqual(metrics["trade_baseline_bucket_count"], 6)

    def test_sparse_baseline_is_unknown_instead_of_inflating_volume_spike(self):
        state = {"trade_events": deque([
            (940.0, 99.0, 1.0, "BUY"),
            (999.0, 105.0, 100.0, "BUY"),
            (998.0, 104.9, 1.0, "SELL"),
            (997.0, 104.8, 1.0, "BUY"),
        ])}
        metrics = HFTMemoryScreener._trade_metrics_locked(state, 1000.0)
        self.assertEqual(metrics["trade_data_ready"], 0.0)
        self.assertEqual(metrics["volume_spike"], 0.0)
        self.assertLess(metrics["trade_baseline_bucket_count"], 3)

    def test_push_tick_exposes_full_trade_metrics_for_llm_and_shadow(self):
        screener = HFTMemoryScreener()
        screener.enable_trade_data_mode()
        screener.register_ticker("SBER")
        now = time.monotonic()
        screener.history["SBER"]["trade_events"] = deque([
            # Keep one event just outside the rolling 60s window so coverage
            # remains >=60s after push_tick advances the real monotonic clock.
            (now - 61.0, 99.99, 7.0, "SELL"),
            (now - 55.0, 100.00, 10.0, "BUY"),
            (now - 45.0, 100.02, 12.0, "BUY"),
            (now - 30.0, 100.01, 8.0, "SELL"),
            (now - 15.0, 100.04, 15.0, "BUY"),
            (now - 1.0, 100.06, 50.0, "BUY"),
        ])

        result = asyncio.run(screener.push_tick(
            "SBER", 100.06, 0.0, bid=100.05, ask=100.07,
            received_monotonic=now,
        ))
        metrics = result["metrics"]

        self.assertEqual(metrics["trade_data_ready"], 1.0)
        for field in (
            "trade_volume_5s",
            "trade_volume_baseline_5s",
            "volume_spike_raw",
            "trade_baseline_bucket_count",
            "trade_baseline_min_bucket_count",
            "trade_baseline_trade_count",
            "trade_count_5s",
            "trade_flow_imbalance_30s",
            "trade_price_change_30s_pct",
            "trade_realized_volatility_60s_pct",
            "trade_history_coverage_sec",
            "trade_count_60s",
        ):
            self.assertIn(field, metrics)
            self.assertIsNotNone(metrics[field])
        self.assertGreater(metrics["trade_volume_5s"], 0.0)
        self.assertGreater(metrics["trade_history_coverage_sec"], 0.0)

        # These five diagnostics must survive the screener's public metrics
        # payload; compare them with the underlying rolling trade calculation.
        calculated = screener.refresh_trade_metrics("SBER")
        for field in (
            "volume_spike_raw",
            "trade_baseline_bucket_count",
            "trade_baseline_min_bucket_count",
            "trade_baseline_trade_count",
            "trade_count_5s",
        ):
            self.assertEqual(metrics[field], calculated[field], field)
        self.assertGreater(metrics["volume_spike_raw"], 0.0)
        self.assertGreaterEqual(metrics["trade_baseline_bucket_count"], 3)
        self.assertGreaterEqual(
            metrics["trade_baseline_min_bucket_count"],
            3,
        )
        self.assertGreater(metrics["trade_baseline_trade_count"], 0)
        self.assertGreater(metrics["trade_count_5s"], 0)

    def test_trade_flow_reset_does_not_erase_quote_driven_m1_history(self):
        screener = HFTMemoryScreener()
        engine = screener.minute_bar_patterns
        # The quote/M1 and INSTRUMENT_TRADES streams are independent. Build
        # M1 candles on a deterministic synthetic monotonic clock, then submit
        # a trade using the real receive clock; resetting trades must not touch
        # the already-built quote candles.
        base = 10.0
        for minute in range(7):
            engine.update("SBER", 100.0 + minute, now=base + minute * 60.0)
        self.assertEqual(len(engine._states["SBER"]["bars"]), 6)

        screener.push_trade("SBER", 107.0, 10.0, "trade-1", "SIDE_BUY")
        self.assertEqual(len(screener.history["SBER"]["trade_events"]), 1)
        screener.reset_trade_history("SBER")
        self.assertEqual(len(screener.history["SBER"]["trade_events"]), 0)
        self.assertEqual(screener.quotes["SBER"]["trade_metrics"], {})
        self.assertEqual(len(engine._states["SBER"]["bars"]), 6)

    def test_subscription_rotation_preserves_closed_and_partial_quote_m1_bars(self):
        screener = HFTMemoryScreener()
        screener.register_ticker("SBER")
        engine = screener.minute_bar_patterns
        for minute in range(7):
            engine.update("SBER", 100.0 + minute, now=1.0 + minute * 60.0)
        self.assertEqual(engine.get_atr_snapshot("SBER")["periods"], 5.0)
        self.assertEqual(len(engine._states["SBER"]["bars"]), 6)

        screener.history["SBER"]["trade_events"].append((1000.0, 106.0, 5.0, "BUY"))
        screener.reset_trade_subscription("SBER")

        state = engine._states["SBER"]
        self.assertEqual(len(state["bars"]), 6)
        self.assertIsNotNone(state["current"])
        self.assertEqual(len(screener.history["SBER"]["trade_events"]), 0)

        # A returning ticker cannot reuse an old ATR as if its M1 feed were fresh.
        metrics = engine.update("SBER", 110.0, now=601.0)
        self.assertGreater(metrics["bar_atr_age_sec"], 120.0)
        from strategy.signal_guard import validate_atr_readiness
        ready, reason = validate_atr_readiness(metrics)
        self.assertFalse(ready)
        self.assertIn("История ATR устарела", reason)

    def test_quote_ticks_build_m1_for_all_symbols_in_trade_data_mode(self):
        screener = HFTMemoryScreener()
        screener.enable_trade_data_mode()
        async def feed_quotes():
            for minute in range(7):
                await screener.push_tick(
                    "SBER", 100.0 + minute, 999999.0,
                    event_timestamp=1_800_000_000 + minute * 60,
                )

        asyncio.run(feed_quotes())
        snapshot = screener.minute_bar_patterns.get_atr_snapshot("SBER")
        self.assertEqual(snapshot["periods"], 5.0)
        self.assertEqual(len(screener.history["SBER"]["trade_events"]), 0)
        self.assertEqual(float(screener.history["SBER"]["volumes"].sum()), 0.0)

    def test_closed_m1_ema_atr_summary_is_cached_until_the_next_bar_closes(self):
        engine = HFTMemoryScreener().minute_bar_patterns
        for minute in range(7):
            engine.update("SBER", 100.0 + minute, now=1.0 + minute * 60.0)
        state = engine._states["SBER"]

        first = engine._summarize(state, 107.0, 421.0)
        first_cache = state["_closed_summary_cache"]
        second = engine._summarize(state, 107.0, 422.0)
        self.assertIs(state["_closed_summary_cache"], first_cache)
        self.assertEqual(first["bar_atr"], second["bar_atr"])
        self.assertEqual(first["bar_ema9"], second["bar_ema9"])

        engine.update("SBER", 107.0, now=421.0)
        self.assertIsNot(state["_closed_summary_cache"], first_cache)
        self.assertEqual(state["_closed_summary_cache"][1]["bar_count"], 7.0)

    def test_atr_age_advances_with_monotonic_time_even_without_new_closed_bar(self):
        from strategy.signal_guard import validate_atr_readiness

        engine = HFTMemoryScreener().minute_bar_patterns
        for minute in range(7):
            metrics = engine.update("SBER", 100.0 + minute, now=1.0 + minute * 60.0)
        metrics = engine.update("SBER", 107.0, now=600.0)
        self.assertGreater(metrics["bar_atr_age_sec"], 120.0)
        ready, reason = validate_atr_readiness(metrics)
        self.assertFalse(ready)
        self.assertIn("История ATR устарела", reason)

    def test_push_trade_deduplicates_exchange_trade_id(self):
        screener = HFTMemoryScreener()
        now = time.monotonic()
        first = screener.push_trade("SBER", 100.0, 10.0, "trade-1", "SIDE_BUY", received_monotonic=now)
        second = screener.push_trade("SBER", 100.0, 10.0, "trade-1", "SIDE_BUY", received_monotonic=now)
        self.assertTrue(first["accepted"])
        self.assertFalse(second["accepted"])
        self.assertEqual(second["reason"], "duplicate_trade")

    def test_out_of_order_trade_does_not_poison_dedup_id_for_corrected_retry(self):
        screener = HFTMemoryScreener()
        with patch(
            "strategy.screener_funnel.time.monotonic",
            side_effect=(200.0, 200.0, 201.0),
        ), patch(
            "strategy.screener_funnel._event_timestamp_to_monotonic",
            side_effect=lambda value, received: float(value),
        ):
            first = screener.push_trade(
                "SBER", 100.0, 10.0, "trade-1", "SIDE_BUY", event_timestamp=200.0,
            )
            late = screener.push_trade(
                "SBER", 99.9, 5.0, "trade-corrected", "SIDE_SELL", event_timestamp=199.0,
            )
            corrected = screener.push_trade(
                "SBER", 100.1, 5.0, "trade-corrected", "SIDE_BUY", event_timestamp=201.0,
            )

        self.assertTrue(first["accepted"])
        self.assertFalse(late["accepted"])
        self.assertEqual(late["reason"], "out_of_order_trade")
        self.assertTrue(corrected["accepted"])
        self.assertEqual(len(screener.history["SBER"]["trade_events"]), 2)

    def test_push_trade_does_not_mutate_quote_driven_m1_clock_or_candles(self):
        screener = HFTMemoryScreener()
        engine = screener.minute_bar_patterns
        base_epoch = 1_800_000_000
        base_monotonic = time.monotonic() - 6 * 60.0
        for minute in range(7):
            engine.update(
                "SBER", 100.0 + minute,
                now=base_monotonic + minute * 60.0,
                event_timestamp=base_epoch + minute * 60,
            )
        state_before = engine._states["SBER"]
        bars_before = list(state_before["bars"])
        current_before = state_before["current"]
        clock_before = state_before["clock_source"]

        result = screener.push_trade(
            "SBER", 107.0, 10.0, "trade-clock-test", "SIDE_BUY",
            received_monotonic=time.monotonic(),
        )

        self.assertTrue(result["accepted"])
        self.assertEqual(state_before["clock_source"], clock_before)
        self.assertEqual(list(state_before["bars"]), bars_before)
        self.assertIs(state_before["current"], current_before)




class InstrumentTradePositionMonitorTests(unittest.IsolatedAsyncioTestCase):
    async def test_accepted_finam_trade_print_is_forwarded_to_open_paper_position_monitor(self):
        from unittest.mock import Mock
        import main as app_main

        original_screener = app_main.screener
        original_engine = app_main.execution_engine
        original_db = app_main.db_manager
        fake_screener = Mock()
        fake_screener.push_trade.return_value = {"accepted": True}
        fake_engine = Mock()
        fake_engine.paper_mode = True
        fake_engine._maintenance_active = False
        fake_engine.paper_positions = {"SBER": {"status": "OPEN"}}
        fake_db = object()
        try:
            app_main.screener = fake_screener
            app_main.execution_engine = fake_engine
            app_main.db_manager = fake_db
            await app_main.process_market_event({
                "event_type": "INSTRUMENT_TRADE",
                "ticker": "SBER",
                "price": 100.25,
                "size": 5.0,
                "trade_id": "paper-exit-trigger-test",
                "side": "SIDE_SELL",
                "timestamp": "2026-11-24T12:00:00+03:00",
                "received_monotonic": 123.0,
            })
        finally:
            app_main.screener = original_screener
            app_main.execution_engine = original_engine
            app_main.db_manager = original_db

        fake_engine.schedule_paper_position_monitor.assert_called_once_with(
            "SBER", 100.25, fake_db,
            event_source="LAST_TRADE",
            event_timestamp="2026-11-24T12:00:00+03:00",
        )
        fake_screener.push_trade.assert_called_once()

    async def test_accepted_trade_for_flat_ticker_does_not_schedule_position_monitor(self):
        from unittest.mock import Mock
        import main as app_main

        original_screener = app_main.screener
        original_engine = app_main.execution_engine
        original_db = app_main.db_manager
        fake_screener = Mock()
        fake_screener.push_trade.return_value = {"accepted": True}
        fake_engine = Mock()
        fake_engine.paper_mode = True
        fake_engine._maintenance_active = False
        fake_engine.paper_positions = {}
        fake_db = object()
        try:
            app_main.screener = fake_screener
            app_main.execution_engine = fake_engine
            app_main.db_manager = fake_db
            await app_main.process_market_event({
                "event_type": "INSTRUMENT_TRADE",
                "ticker": "SBER",
                "price": 100.25,
                "size": 5.0,
                "trade_id": "flat-ticker-test",
                "side": "SIDE_BUY",
                "timestamp": "2026-11-24T12:00:00+03:00",
            })
        finally:
            app_main.screener = original_screener
            app_main.execution_engine = original_engine
            app_main.db_manager = original_db

        fake_engine.schedule_paper_position_monitor.assert_not_called()


if __name__ == "__main__":
    unittest.main()
