from __future__ import annotations

import unittest
from types import SimpleNamespace
from datetime import datetime, timedelta, timezone

from futures.forward_evaluator import FuturesForwardEvaluator, _event_time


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

    def test_variable_tick_bands_use_entry_tick_and_verified_price_cost(self):
        engine = FuturesForwardEvaluator({
            "Si-3.27@RTSX": {
                "price_tick": "1",
                "price_tick_bands": [
                    {"min_price": None, "max_price": "100", "tick": "1"},
                    {"min_price": "100", "max_price": None, "tick": "0.5"},
                ],
                "price_cost": "10",
                "price_cost_source": "FINAM_GET_ASSET_PRICE_COST",
                "fee_round_trip": "5",
                "slippage_ticks_per_side": "0.5",
            }
        }, horizons_seconds=(60,), max_records=20)

        def observe(seconds, price):
            return engine.observe(
                symbol="Si-3.27@RTSX", scenario=self.ready, price=str(price),
                timestamp=(self.start + timedelta(seconds=seconds)).isoformat(),
                received_monotonic=100.0 + seconds,
                spread_ticks=None, spread="1",
            )

        self.assertEqual(observe(0, "100.5"), ())
        self.assertEqual(observe(1, "100.5"), ())
        result = observe(61, "101.5")[0]
        self.assertEqual(result.gross_markout_ticks, 2)
        self.assertEqual(result.mfe_ticks, 2)
        self.assertEqual(result.entry_spread_ticks, 2)
        self.assertEqual(result.exit_spread_ticks, 2)
        self.assertEqual(result.spread_cost_ticks, 4)
        self.assertEqual(result.slippage_cost_ticks, 1)
        self.assertEqual(result.fee_cost_ticks, 1)
        self.assertEqual(result.net_markout_ticks, -4)
        self.assertEqual(result.net_markout_value, -20)

    def test_placeholder_price_cost_sources_are_not_verified(self):
        for source in ("", "unknown", "unconfirmed", "none", "null", "n/a", " N/A "):
            with self.subTest(source=source):
                engine = FuturesForwardEvaluator({
                    "Si-3.27@RTSX": {
                        "price_tick": "1",
                        "price_tick_bands": [
                            {"min_price": "100", "max_price": None, "tick": "0.5"},
                        ],
                        "price_cost": "10",
                        "price_cost_source": source,
                        "fee_round_trip": "5",
                        "slippage_ticks_per_side": "0.5",
                    }
                }, horizons_seconds=(60,), max_records=20)
                diagnostics = engine.diagnostics()
                self.assertNotIn("SI-3.27@RTSX", diagnostics["configured_symbols"])
                self.assertIn("SI-3.27@RTSX", diagnostics["economics_config_errors"])
                self.assertEqual(diagnostics["active_samples"], 0)

    def test_verified_price_cost_source_is_case_insensitive(self):
        engine = FuturesForwardEvaluator({
            "Si-3.27@RTSX": {
                "price_tick": "1",
                "price_tick_bands": [
                    {"min_price": "100", "max_price": None, "tick": "0.5"},
                ],
                "price_cost": "10",
                "price_cost_source": " FINAM_GET_ASSET_PRICE_COST ",
                "fee_round_trip": "5",
                "slippage_ticks_per_side": "0.5",
            }
        }, horizons_seconds=(60,), max_records=20)
        self.assertIn("SI-3.27@RTSX", engine.diagnostics()["configured_symbols"])

    def test_unverified_variable_price_cost_does_not_start_forward_sample(self):
        engine = FuturesForwardEvaluator({
            "Si-3.27@RTSX": {
                "price_tick": "1",
                "price_tick_bands": [
                    {"min_price": "100", "max_price": None, "tick": "0.5"},
                ],
                "price_cost": "10",
                "price_cost_source": "unknown",
                "fee_round_trip": "5",
                "slippage_ticks_per_side": "0.5",
            }
        }, horizons_seconds=(60,), max_records=20)
        for seconds in (0, 1):
            engine.observe(
                symbol="Si-3.27@RTSX", scenario=self.ready, price="100.5",
                timestamp=(self.start + timedelta(seconds=seconds)).isoformat(),
                received_monotonic=100.0 + seconds, spread="1",
            )
        diagnostics = engine.diagnostics()
        self.assertEqual(diagnostics["active_samples"], 0)
        self.assertIn("SI-3.27@RTSX", diagnostics["economics_config_errors"])
        self.assertEqual(diagnostics["counts"].get("scenario_samples_started", 0), 0)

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

    def test_equal_exchange_timestamp_with_later_receive_order_updates_markout(self):
        def observe(seconds, price, received):
            return self.engine.observe(
                symbol="Si-3.27@RTSX", scenario=self.ready, price=str(price),
                timestamp=(self.start + timedelta(seconds=seconds)).isoformat(),
                received_monotonic=received, spread_ticks="2",
            )

        self.assertEqual(observe(0, 100, 100.0), ())
        # The next print confirms the setup and becomes the sample entry.
        self.assertEqual(observe(1, 100, 101.0), ())
        # Distinct exchange prints can share a coarse timestamp; receive
        # monotonic remains the authoritative sequence tie-breaker.
        self.assertEqual(observe(1, 105, 101.1), ())
        outcomes = observe(61, 101, 161.0)
        self.assertEqual(len(outcomes), 1)
        self.assertEqual(outcomes[0].gross_markout_ticks, 1)
        self.assertEqual(outcomes[0].mfe_ticks, 5)

    def test_older_exchange_timestamp_is_rejected_even_with_newer_receive_clock(self):
        def observe(seconds, price, received):
            return self.engine.observe(
                symbol="Si-3.27@RTSX", scenario=self.ready, price=str(price),
                timestamp=(self.start + timedelta(seconds=seconds)).isoformat(),
                received_monotonic=received, spread_ticks="2",
            )

        observe(0, 100, 100.0)
        # Confirm the setup and start the sample one second after the latch.
        observe(1, 100, 101.0)
        observe(31, 103, 131.0)
        observe(21, 110, 141.0)
        outcomes = observe(61, 101, 161.0)
        self.assertEqual(outcomes[0].mfe_ticks, 3)
        self.assertEqual(self.engine.diagnostics()["counts"]["out_of_order_mark"], 1)

    def test_event_time_accepts_numeric_strings_and_valid_protobuf(self):
        expected = self.start
        self.assertEqual(_event_time(expected.timestamp()), expected)
        self.assertEqual(_event_time(str(expected.timestamp())), expected)
        self.assertEqual(
            _event_time({"seconds": int(expected.timestamp()), "nanos": 0}),
            expected,
        )
        self.assertEqual(_event_time(expected.isoformat()), expected)

    def test_event_time_rejects_non_finite_and_out_of_range_epochs(self):
        for value in (float("nan"), float("inf"), float("-inf"), 1e100, -1e100):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    _event_time(value)

    def test_event_time_rejects_invalid_protobuf_components(self):
        for value in (
            {"seconds": "NaN", "nanos": 0},
            {"seconds": 1, "nanos": -1},
            {"seconds": 1, "nanos": 1_000_000_000},
            {"seconds": 1, "nanos": 1.5},
            {"seconds": 1e100, "nanos": 0},
        ):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    _event_time(value)

    def test_invalid_receive_clock_and_trade_flag_types_are_rejected(self):
        base = {
            "symbol": "Si-3.27@RTSX", "scenario": self.ready, "price": "100",
            "timestamp": self.start.isoformat(), "spread_ticks": "2",
        }
        for overrides in (
            {"received_monotonic": True},
            {"received_monotonic": False},
            {"received_monotonic": float("inf")},
            {"received_monotonic": 0},
            {"received_monotonic": 100, "is_trade": "false"},
            {"received_monotonic": 100, "is_trade": 1},
        ):
            with self.subTest(overrides=overrides):
                args = {**base, "received_monotonic": 100, **overrides}
                self.engine.observe(**args)
        self.assertEqual(
            self.engine.diagnostics()["counts"]["invalid_market_event"], 6,
        )
        self.assertEqual(self.engine.diagnostics()["active_samples"], 0)

    def test_invalid_extreme_timestamp_is_counted_not_propagated(self):
        for timestamp in (float("nan"), float("inf"), 1e100, {"seconds": 1, "nanos": -1}):
            self.engine.observe(
                symbol="Si-3.27@RTSX", scenario=self.ready, price="100",
                timestamp=timestamp, received_monotonic=100, spread_ticks="2",
            )
        self.assertEqual(
            self.engine.diagnostics()["counts"]["invalid_market_event"], 4,
        )
        self.assertEqual(self.engine.diagnostics()["active_samples"], 0)

    def test_out_of_order_event_does_not_corrupt_sample(self):
        self.observe(0, 100, self.ready)
        self.observe(30, 103, self.ready)
        self.observe(20, 99, self.ready)
        self.assertEqual(self.engine.diagnostics()["counts"]["out_of_order_mark"], 1)


    def test_constructor_rejects_lossy_or_ambiguous_horizons(self):
        for horizons in (
            (), [], (0,), (-1,), (True,), (60.5,), ("60",), (60, 60),
        ):
            with self.subTest(horizons=horizons):
                with self.assertRaises(ValueError):
                    FuturesForwardEvaluator({}, horizons_seconds=horizons)

    def test_constructor_sorts_valid_horizons_without_changing_values(self):
        engine = FuturesForwardEvaluator(
            {}, horizons_seconds=(180, 60), max_records=2,
        )
        self.assertEqual(engine.horizons, (60, 180))

    def test_constructor_requires_positive_integer_record_capacity(self):
        for capacity in (True, False, 0, -1, 2.5, "20", None):
            with self.subTest(capacity=capacity):
                with self.assertRaises(ValueError):
                    FuturesForwardEvaluator(
                        {}, horizons_seconds=(60, 180), max_records=capacity,
                    )
        with self.assertRaises(ValueError):
            FuturesForwardEvaluator({}, horizons_seconds=(60, 180), max_records=1)

    def test_constructor_requires_finite_nonnegative_lateness(self):
        for lateness in (True, False, -0.1, float("nan"), float("inf"), "bad", None):
            with self.subTest(lateness=lateness):
                with self.assertRaises(ValueError):
                    FuturesForwardEvaluator({}, max_horizon_lateness_sec=lateness)
        self.assertEqual(
            FuturesForwardEvaluator(
                {}, max_horizon_lateness_sec="2.5",
            ).max_horizon_lateness_sec,
            2.5,
        )

    def test_constructor_handles_malformed_economics_entries_fail_closed(self):
        with self.assertRaises(ValueError):
            FuturesForwardEvaluator([])
        engine = FuturesForwardEvaluator({
            "BROKEN@RTSX": None,
            "Si-3.27@RTSX": {
                "price_tick": "1", "tick_value": "1",
                "fee_round_trip": "2", "slippage_ticks_per_side": "0.5",
            },
        })
        diagnostics = engine.diagnostics()
        self.assertEqual(diagnostics["configured_symbols"], ["SI-3.27@RTSX"])
        self.assertEqual(
            diagnostics["economics_config_errors"]["BROKEN@RTSX"],
            "economics config must be a mapping",
        )


    def test_constructor_rejects_duplicate_normalized_economics_symbols(self):
        engine = FuturesForwardEvaluator({
            "Si-3.27": {
                "finam_symbol": "Si-3.27@RTSX",
                "price_tick": "1", "tick_value": "1",
                "fee_round_trip": "2", "slippage_ticks_per_side": "0.5",
            },
            "SI-3.27@RTSX": {
                "price_tick": "2", "tick_value": "2",
                "fee_round_trip": "4", "slippage_ticks_per_side": "1",
            },
        })
        diagnostics = engine.diagnostics()
        self.assertNotIn("SI-3.27@RTSX", diagnostics["configured_symbols"])
        self.assertEqual(
            diagnostics["economics_config_errors"]["SI-3.27@RTSX"],
            "duplicate economics symbol",
        )
        self.assertEqual(diagnostics["active_samples"], 0)


    def test_diagnostics_expose_active_samples_by_symbol_and_pending_horizon(self):
        self.observe(0, 100, self.ready)
        self.observe(1, 100, self.ready)
        diagnostics = self.engine.diagnostics()
        self.assertEqual(diagnostics["active_samples_by_symbol"], {"SI-3.27@RTSX": 1})
        self.assertEqual(diagnostics["pending_horizons_by_seconds"], {"60": 1, "180": 1})

        self.observe(61, 101, self.ready)
        diagnostics = self.engine.diagnostics()
        self.assertEqual(diagnostics["active_samples_by_symbol"], {"SI-3.27@RTSX": 1})
        self.assertEqual(diagnostics["pending_horizons_by_seconds"], {"60": 0, "180": 1})

        self.observe(181, 102, self.ready)
        diagnostics = self.engine.diagnostics()
        self.assertEqual(diagnostics["active_samples"], 0)
        self.assertEqual(diagnostics["active_samples_by_symbol"], {})
        self.assertEqual(diagnostics["pending_horizons_by_seconds"], {"60": 0, "180": 0})

if __name__ == "__main__":
    unittest.main()
