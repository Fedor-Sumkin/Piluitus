from __future__ import annotations

import unittest
from unittest.mock import patch

from config import Settings
from shadow_outcomes import ShadowForwardTracker
from strategy.shadow_outcomes import SHADOW_COMPLETED_LABEL_JOURNAL_LIMIT
from strategy.shadow_outcomes import _cost_settings


def quote_metrics(bid: float, ask: float) -> dict[str, float]:
    return {
        "bid": bid,
        "ask": ask,
        "bid_ask_available": 1.0,
        "spread_available": 1.0,
        "order_book_valid": 1.0,
        "bid_quote_age_sec": 0.1,
        "ask_quote_age_sec": 0.1,
        "bbo_max_age_sec": 2.0,
        "spread_pct": (ask - bid) / ((ask + bid) / 2.0) * 100.0,
    }


class ShadowForwardTrackerTests(unittest.TestCase):
    def test_default_paper_horizons_cover_one_three_five_and_ten_minutes(self) -> None:
        self.assertEqual(ShadowForwardTracker().completed_label_capacity, SHADOW_COMPLETED_LABEL_JOURNAL_LIMIT)
        tracker = ShadowForwardTracker()
        self.assertEqual(tracker.horizons_seconds, (60, 180, 300, 600))

    def test_tracker_rejects_fractional_and_boolean_horizons_without_truncation(self) -> None:
        for horizons in ((60.9,), (True,), (60, 180.5), (), "60"):
            with self.subTest(horizons=horizons):
                with self.assertRaises(ValueError):
                    ShadowForwardTracker(horizons_seconds=horizons)

    def test_invalid_observation_timestamp_does_not_mutate_pending_candidates(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=100.0):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 90.0, "eligible": True},
            )
        self.assertIsNotNone(candidate_id)
        before = tracker._pending["SBER"][0].copy()
        for invalid_stamp in (float("nan"), float("inf"), -1.0, True):
            with self.subTest(invalid_stamp=repr(invalid_stamp)):
                with patch("strategy.shadow_outcomes.time.monotonic", return_value=invalid_stamp):
                    self.assertEqual(
                        tracker.observe_market_tick("SBER", quote_metrics(100.2, 100.3)),
                        [],
                    )
                self.assertEqual(tracker._pending["SBER"][0], before)
        self.assertEqual(tracker.pending_count("SBER"), 1)

    def test_candidate_timestamp_validation_fails_closed_without_raising(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        invalid_values = (True, float("nan"), float("inf"), -1.0, "not-a-time", object())
        for value in invalid_values:
            with self.subTest(value=repr(value)):
                metrics = quote_metrics(100.0, 100.1)
                self.assertIsNone(
                    tracker.prepare_candidate_metrics("SBER", metrics, now_mono=value)
                )
                self.assertIsNone(
                    tracker.record_candidate(
                        "SBER", "BUY", quote_metrics(100.0, 100.1),
                        {"score": 90.0, "eligible": True}, now_mono=value,
                    )
                )
        self.assertEqual(tracker.pending_count(), 0)

    def test_invalid_system_monotonic_timestamp_is_rejected(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        metrics = quote_metrics(100.0, 100.1)
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=float("nan")):
            self.assertIsNone(tracker.prepare_candidate_metrics("SBER", metrics))
            self.assertIsNone(
                tracker.record_candidate(
                    "SBER", "BUY", quote_metrics(100.0, 100.1),
                    {"score": 90.0, "eligible": True},
                )
            )
        self.assertEqual(tracker.pending_count(), 0)

    def test_tracker_normalizes_valid_horizons_and_rejects_lossy_limits(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(180, 60, 180))
        self.assertEqual(tracker.horizons_seconds, (60, 180))
        for kwargs in (
            {"max_label_lag_sec": True},
            {"on_time_label_lag_sec": float("inf")},
            {"max_pending_per_ticker": 10.5},
            {"max_pending_per_ticker": True},
        ):
            with self.subTest(kwargs=kwargs):
                with self.assertRaises(ValueError):
                    ShadowForwardTracker(**kwargs)

    def test_shadow_cost_defaults_match_paper_execution_commission(self) -> None:
        with patch.dict("os.environ", {}, clear=True):
            commission_pct, slippage_bps = _cost_settings()
        self.assertEqual(commission_pct, Settings.PAPER_COMMISSION_PCT)
        self.assertEqual(commission_pct, 0.0354)
        self.assertEqual(slippage_bps, 0.0)

    def test_buy_labels_use_ask_entry_and_bid_exit_after_one_minute(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,), max_label_lag_sec=30)
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=[100.0, 160.0]):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 90.0, "eligible": True, "regime": "TREND_ALIGNED"},
            )
            self.assertIsNotNone(candidate_id)
            outcomes = tracker.observe_market_tick("SBER", quote_metrics(101.0, 101.1))

        self.assertEqual(len(outcomes), 1)
        row = outcomes[0]
        self.assertEqual(row["result"], "OK")
        self.assertTrue(row["entry_time_utc"].endswith("+00:00"))
        self.assertTrue(row["entry_time_msk"].endswith("+03:00"))
        self.assertEqual(row["entry_executable_price"], 100.1)
        self.assertEqual(row["exit_executable_price"], 101.0)
        self.assertGreater(row["net_executable_return_pct"], 0.0)
        self.assertEqual(tracker.pending_count(), 0)

    def test_atr_regime_history_counts_unique_closed_minutes_and_is_shared_with_paper_gate(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        metrics = quote_metrics(100.0, 100.1)
        metrics.update({
            "bar_atr_pct": 0.20,
            "bar_atr_age_sec": 0.1,
            "spread_pct": 0.02,
            "price_change_pct": 0.20,
            "price_vs_vwap_pct": 0.10,
            "bar_trend_up": 1.0,
            "bar_trend_down": 0.0,
            "trade_data_ready": 1.0,
            "trade_metrics_age_sec": 0.2,
            "trade_history_coverage_sec": 60.0,
            "trade_flow_imbalance_30s": 0.25,
        })
        # Two candidates in the same closed M1 bar are one volatility observation.
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=[60.1, 60.9]):
            tracker.record_candidate("SBER", "BUY", metrics, {"score": 90.0, "eligible": True})
            duplicate = dict(metrics)
            duplicate["bar_atr_pct"] = 0.25
            tracker.record_candidate("SBER", "BUY", duplicate, {"score": 90.0, "eligible": True})
        self.assertEqual(len(tracker._atr_history["SBER"]), 1)
        self.assertEqual(duplicate["atr_reference_samples"], 1)
        self.assertEqual(duplicate["market_regime"], "TREND")

        # The next 19 distinct minutes complete the 20-sample reference.
        stamps = [120.1 + (index * 60.0) for index in range(19)]
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=stamps):
            for stamp in stamps:
                sample = dict(metrics)
                sample["bar_atr_age_sec"] = 0.1
                tracker.record_candidate("SBER", "BUY", sample, {"score": 90.0, "eligible": True})
        self.assertEqual(len(tracker._atr_history["SBER"]), 20)

        # The 21st minute uses only the prior 20 median values to flag a volatility shock.
        shock = dict(metrics)
        shock["bar_atr_pct"] = 0.40
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=1320.1):
            tracker.record_candidate("SBER", "BUY", shock, {"score": 90.0, "eligible": True})
        self.assertEqual(shock["atr_reference_samples"], 20)
        self.assertAlmostEqual(shock["atr_reference_pct"], 0.20)
        self.assertEqual(shock["volatility_regime"], "HIGH_VOLATILITY")
        self.assertEqual(shock["market_regime"], "HIGH_VOLATILITY")

    def test_no_pattern_observations_are_deduplicated_within_one_closed_m1_bar(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        metrics = quote_metrics(100.0, 100.1)
        metrics["bar_atr_age_sec"] = 0.1
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=[100.0, 101.0]):
            first_id = tracker.record_candidate(
                "SBER", "BUY", metrics, {"score": 50.0, "eligible": False}
            )
            second_id = tracker.record_candidate(
                "SBER", "BUY", metrics, {"score": 48.0, "eligible": False}
            )
        self.assertEqual(first_id, second_id)
        self.assertEqual(tracker.pending_count("SBER"), 1)

    def test_no_pattern_observations_are_distinct_after_a_new_m1_bar(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        metrics = quote_metrics(100.0, 100.1)
        metrics["bar_atr_age_sec"] = 0.1
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=[100.0, 160.2]):
            first_id = tracker.record_candidate(
                "SBER", "BUY", metrics, {"score": 50.0, "eligible": False}
            )
            second_id = tracker.record_candidate(
                "SBER", "BUY", metrics, {"score": 49.0, "eligible": False}
            )
        self.assertNotEqual(first_id, second_id)
        self.assertEqual(tracker.pending_count("SBER"), 2)

    def test_confirmed_m1_pattern_candidates_are_not_deduplicated(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        metrics = quote_metrics(100.0, 100.1)
        metrics.update({
            "bar_atr_age_sec": 0.1,
            "bar_pattern_confirmed": 1.0,
            "bar_pattern_direction_code": 1.0,
            "bar_pattern_name": "M1_RANGE_BREAKOUT_BUY",
        })
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=[100.0, 101.0]):
            first_id = tracker.record_candidate(
                "SBER", "BUY", metrics, {"score": 90.0, "eligible": True}
            )
            second_id = tracker.record_candidate(
                "SBER", "BUY", metrics, {"score": 91.0, "eligible": True}
            )
        self.assertNotEqual(first_id, second_id)
        self.assertEqual(tracker.pending_count("SBER"), 2)

    def test_prepare_candidate_metrics_exposes_prior_regime_before_scoring(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        metrics = quote_metrics(100.0, 100.1)
        metrics.update({
            "bar_atr_pct": 0.20,
            "bar_atr_age_sec": 0.1,
            "spread_pct": 0.02,
            "price_change_pct": 0.20,
            "price_vs_vwap_pct": 0.10,
            "bar_trend_up": 1.0,
            "bar_trend_down": 0.0,
        })
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=100.0):
            prepared_at = tracker.prepare_candidate_metrics("SBER", metrics)
        self.assertEqual(prepared_at, 100.0)
        self.assertEqual(metrics["atr_reference_samples"], 0)
        self.assertIn("market_regime", metrics)
        self.assertEqual(len(tracker._atr_history["SBER"]), 1)

    def test_shadow_row_preserves_planned_net_reward_and_full_regime_context(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        metrics = quote_metrics(100.0, 100.1)
        metrics.update({
            "bar_atr_pct": 0.20,
            "bar_atr_age_sec": 0.1,
            "spread_pct": 0.02,
            "price_change_pct": 0.20,
            "price_vs_vwap_pct": 0.10,
            "bar_trend_up": 1.0,
            "bar_trend_down": 0.0,
            "trade_data_ready": 1.0,
            "trade_metrics_age_sec": 0.2,
            "trade_history_coverage_sec": 60.0,
            "trade_flow_imbalance_30s": 0.25,
            "entry_cost_to_atr_ratio": 0.30,
            "entry_minimum_favorable_move_pct": 0.12,
            "entry_target_move_pct": 0.40,
            "entry_net_reward_to_risk": 1.55,
            "entry_cost_evaluation_limit": 0.50,
        })
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=100.0):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", metrics, {"score": 90.0, "eligible": True}
            )
        row = tracker._pending["SBER"][0]
        self.assertIsNotNone(candidate_id)
        self.assertEqual(row["planned_target_move_pct"], 0.40)
        self.assertEqual(row["planned_net_reward_to_risk"], 1.55)
        self.assertEqual(row["entry_cost_to_atr_ratio"], 0.30)
        self.assertIn("directional_regime", row)
        self.assertIn("liquidity_regime", row)

    def test_mfe_mae_capture_executable_extrema_times_and_quote_coverage(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with (
            patch.dict("os.environ", {
                "PILUITUS_PAPER_COMMISSION_PCT": "0.05",
                "PILUITUS_PAPER_SLIPPAGE_BPS": "0",
            }),
            patch("strategy.shadow_outcomes.time.monotonic", side_effect=[100.0, 120.0, 140.0, 160.0]),
        ):
            tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 90.0, "eligible": True, "regime": "TREND_ALIGNED"},
            )
            tracker.observe_market_tick("SBER", quote_metrics(100.5, 100.6))
            tracker.observe_market_tick("SBER", quote_metrics(99.5, 99.6))
            outcomes = tracker.observe_market_tick("SBER", quote_metrics(100.3, 100.4))

        self.assertEqual(len(outcomes), 1)
        label = outcomes[0]
        self.assertGreater(label["mfe_executable_pct"], 0.0)
        self.assertLess(label["mae_executable_pct"], 0.0)
        self.assertGreater(label["mfe_gross_executable_pct"], label["mfe_executable_pct"])
        self.assertLess(label["mae_executable_pct"], label["mae_gross_executable_pct"])
        self.assertEqual(label["time_to_mfe_sec"], 20.0)
        self.assertEqual(label["time_to_mae_sec"], 40.0)
        self.assertEqual(label["valid_bbo_observations"], 3)
        self.assertEqual(label["first_valid_bbo_elapsed_sec"], 20.0)
        self.assertEqual(label["last_valid_bbo_elapsed_sec"], 60.0)
        self.assertEqual(label["bbo_observation_span_sec"], 40.0)
        self.assertEqual(label["excursion_observation_end_elapsed_sec"], 60.0)
        self.assertTrue(label["mfe_at_utc"])
        self.assertTrue(label["mae_at_utc"])

    def test_sell_labels_use_bid_entry_and_ask_exit(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=[10.0, 70.0]):
            tracker.record_candidate(
                "SBER", "SELL", quote_metrics(100.0, 100.1),
                {"score": 88.0, "eligible": True, "regime": "TREND_ALIGNED"},
            )
            outcomes = tracker.observe_market_tick("SBER", quote_metrics(99.8, 99.9))
        self.assertEqual(outcomes[0]["entry_executable_price"], 100.0)
        self.assertEqual(outcomes[0]["exit_executable_price"], 99.9)
        self.assertGreater(outcomes[0]["net_executable_return_pct"], 0.0)

    def test_horizon_without_fresh_bbo_is_labelled_not_filled_at_stale_price(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,), max_label_lag_sec=30)
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=[100.0, 191.0]):
            tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 80.0, "eligible": False, "regime": "TRANSITION_OR_RANGE"},
            )
            stale = quote_metrics(101.0, 101.1)
            stale["bid_quote_age_sec"] = 5.0
            outcomes = tracker.observe_market_tick("SBER", stale)
        self.assertEqual(outcomes[0]["result"], "NO_FRESH_BBO")
        self.assertNotIn("net_executable_return_pct", outcomes[0])
        self.assertEqual(outcomes[0]["valid_bbo_observations"], 0)
        self.assertEqual(outcomes[0]["no_fresh_bbo_observations"], 1)

    def test_fresh_quote_after_allowed_label_lag_is_classified_as_label_late(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,), max_label_lag_sec=30)
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=[100.0, 191.0]):
            tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 90.0, "eligible": True, "regime": "TREND_ALIGNED"},
            )
            outcomes = tracker.observe_market_tick("SBER", quote_metrics(101.0, 101.1))
        self.assertEqual(outcomes[0]["result"], "LABEL_LATE")
        self.assertEqual(outcomes[0]["label_quality"], "LABEL_LATE")
        self.assertNotIn("net_executable_return_pct", outcomes[0])
        self.assertEqual(tracker.statistics_snapshot()["eligible"]["late"], 1)

    def test_configured_costs_reduce_net_executable_return(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch.dict("os.environ", {
            "PILUITUS_PAPER_COMMISSION_PCT": "0.10",
            "PILUITUS_PAPER_SLIPPAGE_BPS": "1.0",
        }), patch("strategy.shadow_outcomes.time.monotonic", side_effect=[100.0, 160.0]):
            tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 90.0, "eligible": True, "regime": "TREND_ALIGNED"},
            )
            outcomes = tracker.observe_market_tick("SBER", quote_metrics(101.0, 101.1))
            snapshot = tracker.statistics_snapshot()
        self.assertLess(
            outcomes[0]["net_executable_return_pct"],
            outcomes[0]["gross_executable_return_pct"],
        )
        self.assertEqual(outcomes[0]["commission_pct_per_side"], 0.10)
        self.assertEqual(outcomes[0]["slippage_bps"], 1.0)
        self.assertEqual(snapshot["cost_model"]["commission_pct_per_side"], 0.10)
        self.assertEqual(snapshot["cost_model"]["slippage_bps"], 1.0)
        self.assertEqual(snapshot["cost_model"]["status"], "CONFIGURED")

    def test_zero_cost_assumptions_are_marked_incomplete(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch.dict("os.environ", {
            "PILUITUS_PAPER_COMMISSION_PCT": "0",
            "PILUITUS_PAPER_SLIPPAGE_BPS": "0",
        }):
            snapshot = tracker.statistics_snapshot()
        self.assertEqual(snapshot["cost_model"]["status"], "INCOMPLETE")
        self.assertIn("not fully calibrated", snapshot["cost_model"]["note"])

    def test_fresh_bbo_can_label_candidate_even_without_full_book_confirmation(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        metrics = quote_metrics(100.0, 100.1)
        metrics["order_book_valid"] = 0.0
        candidate_id = tracker.record_candidate(
            "SBER", "BUY", metrics,
            {"score": 0.0, "eligible": False, "regime": "UNKNOWN"},
        )
        self.assertIsNotNone(candidate_id)
        self.assertEqual(tracker.pending_count(), 1)

    def test_stale_bbo_is_not_recorded_as_a_candidate_entry(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        metrics = quote_metrics(100.0, 100.1)
        metrics["bid_quote_age_sec"] = 3.0
        candidate_id = tracker.record_candidate(
            "SBER", "BUY", metrics,
            {"score": 90.0, "eligible": True, "regime": "TREND_ALIGNED"},
        )
        self.assertIsNone(candidate_id)
        self.assertEqual(tracker.pending_count(), 0)

    def test_each_horizon_is_emitted_once_without_dropping_over_capacity_candidates(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60, 180), max_pending_per_ticker=1)
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=[0.0, 0.0, 60.0, 61.0, 180.0, 181.0]):
            first_id = tracker.record_candidate("SBER", "BUY", quote_metrics(100.0, 100.1), {"score": 90.0})
            second_id = tracker.record_candidate("SBER", "BUY", quote_metrics(100.0, 100.1), {"score": 91.0})
            self.assertNotEqual(first_id, second_id)
            self.assertEqual(tracker.pending_count("SBER"), 2)
            first = tracker.observe_market_tick("SBER", quote_metrics(100.2, 100.3))
            second = tracker.observe_market_tick("SBER", quote_metrics(100.4, 100.5))
            third = tracker.observe_market_tick("SBER", quote_metrics(100.6, 100.7))
            fourth = tracker.observe_market_tick("SBER", quote_metrics(100.8, 100.9))
        self.assertEqual(len(first), 2)
        self.assertEqual({row["candidate_id"] for row in first}, {first_id, second_id})
        self.assertEqual({row["horizon_sec"] for row in first}, {60})
        self.assertEqual(len(second), 0)
        self.assertEqual({row["horizon_sec"] for row in third}, {180})
        self.assertEqual({row["candidate_id"] for row in third}, {first_id, second_id})
        self.assertEqual(len(fourth), 0)
        self.assertEqual(tracker.pending_count(), 0)
        by_horizon = tracker.statistics_snapshot()["by_horizon"]
        self.assertEqual(by_horizon["60s"]["ok"], 2)
        self.assertEqual(by_horizon["180s"]["ok"], 2)


    def test_completed_labels_restore_cumulative_statistics_after_restart(self) -> None:
        original = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=[100.0, 160.0]):
            original.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {
                    "score": 92.0,
                    "eligible": True,
                    "regime": "TREND_ALIGNED",
                    "spread_atr_ratio": 0.12,
                    "hard_blocks": [],
                },
            )
            labels = original.observe_market_tick("SBER", quote_metrics(100.5, 100.6))
        self.assertEqual(len(labels), 1)

        restored = ShadowForwardTracker(horizons_seconds=(60,))
        count = restored.restore_completed_labels(labels)
        self.assertEqual(count, 1)
        self.assertEqual(
            restored.statistics_snapshot()["eligible"],
            original.statistics_snapshot()["eligible"],
        )
        self.assertEqual(
            restored.statistics_snapshot()["by_horizon"],
            original.statistics_snapshot()["by_horizon"],
        )
        self.assertEqual(
            restored.statistics_snapshot()["segments"],
            original.statistics_snapshot()["segments"],
        )

    def test_completed_label_restore_is_idempotent_per_candidate_and_horizon(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60, 180))
        label = {
            "candidate_id": "candidate-1",
            "ticker": "SBER",
            "side": "BUY",
            "result": "OK",
            "shadow_eligible": True,
            "horizon_sec": 60,
            "net_executable_return_pct": 0.25,
            "gross_executable_return_pct": 0.30,
        }
        self.assertEqual(tracker.restore_completed_labels([label, dict(label)]), 1)
        self.assertEqual(tracker.restore_completed_labels([dict(label)]), 0)
        second_horizon = {**label, "horizon_sec": 180}
        self.assertEqual(tracker.restore_completed_labels([second_horizon]), 1)
        stats = tracker.statistics_snapshot()["eligible"]
        self.assertEqual(stats["labels"], 2)
        self.assertEqual(stats["ok"], 2)

    def test_completed_label_deduplication_is_bounded_to_newest_journal_window(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,), completed_label_capacity=3)

        def label(candidate_id: str) -> dict[str, object]:
            return {
                "candidate_id": candidate_id,
                "ticker": "SBER",
                "side": "BUY",
                "result": "OK",
                "shadow_eligible": True,
                "horizon_sec": 60,
                "net_executable_return_pct": 0.1,
                "gross_executable_return_pct": 0.2,
            }

        # The storage journal is returned newest-first. All three retained
        # identities must remain protected against replay after restoration.
        newest_first = [label("candidate-3"), label("candidate-2"), label("candidate-1")]
        self.assertEqual(tracker.restore_completed_labels(newest_first, newest_first=True), 3)
        self.assertEqual(
            list(tracker._completed_label_order),
            [("candidate-1", 60), ("candidate-2", 60), ("candidate-3", 60)],
        )

        # Runtime outcomes arrive chronologically; the oldest journal identity
        # expires as new rows are added, keeping memory bounded without losing
        # dedupe coverage for rows that can still exist in the bounded journal.
        self.assertEqual(tracker.restore_completed_labels([label("candidate-4")]), 1)
        self.assertEqual(tracker.restore_completed_labels([label("candidate-5")]), 1)
        self.assertEqual(
            list(tracker._completed_label_order),
            [("candidate-3", 60), ("candidate-4", 60), ("candidate-5", 60)],
        )
        self.assertEqual(
            tracker.restore_completed_labels([
                label("candidate-5"), label("candidate-4"), label("candidate-3"),
            ], newest_first=True),
            0,
        )
        self.assertEqual(tracker.statistics_snapshot()["eligible"]["labels"], 5)

    def test_completed_label_capacity_rejects_non_positive_or_lossy_values(self) -> None:
        for capacity in (0, -1, 1.5, True, float("inf")):
            with self.subTest(capacity=capacity):
                with self.assertRaises(ValueError):
                    ShadowForwardTracker(completed_label_capacity=capacity)

    def test_restore_rejects_missing_fractional_and_boolean_horizons(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        base = {
            "candidate_id": "candidate-invalid-horizon",
            "ticker": "SBER",
            "side": "BUY",
            "result": "OK",
            "shadow_eligible": True,
        }
        rows = [
            dict(base),
            {**base, "horizon_sec": 60.5},
            {**base, "horizon_sec": True},
            {**base, "horizon_sec": 0},
        ]
        self.assertEqual(tracker.restore_completed_labels(rows), 0)
        self.assertEqual(tracker.statistics_snapshot()["eligible"]["labels"], 0)

    def test_completed_label_archive_filter_matches_tracker_restore_input(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        valid = {
            "candidate_id": "candidate-valid",
            "ticker": "SBER",
            "side": "BUY",
            "result": "OK",
            "shadow_eligible": True,
            "horizon_sec": 60,
            "net_executable_return_pct": 0.25,
        }
        invalid_horizon = {**valid, "candidate_id": "candidate-invalid", "horizon_sec": 60.5}
        invalid_side = {**valid, "candidate_id": "candidate-invalid-side", "side": "HOLD"}
        duplicate = {**valid, "net_executable_return_pct": 9.0}
        accepted = tracker.validated_completed_labels([
            valid, invalid_horizon, invalid_side, None, duplicate,
        ])
        self.assertEqual(accepted, [valid])
        self.assertEqual(tracker.restore_completed_labels(accepted, newest_first=True), 1)
        self.assertEqual(tracker.statistics_snapshot()["eligible"]["labels"], 1)
        self.assertEqual(
            tracker.statistics_snapshot()["eligible"]["net_sum_pct"], 0.25,
        )

    def test_restore_ignores_malformed_or_unrecognized_outcome_rows(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        restored = tracker.restore_completed_labels([
            None,
            {},
            {"candidate_id": "x", "ticker": "SBER", "result": "UNKNOWN"},
            {
                "candidate_id": "x", "ticker": "SBER", "result": "OK",
                "side": "BUY", "shadow_eligible": True, "horizon_sec": 60,
            },
        ])
        self.assertEqual(restored, 1)
        self.assertEqual(tracker.statistics_snapshot()["eligible"]["labels"], 1)

    def test_outcomes_segment_by_spread_atr_trade_count_and_directional_flow(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        metrics = quote_metrics(100.0, 100.1)
        metrics.update({
            "trade_count_60s": 32,
            "trade_flow_imbalance_30s": 0.45,
            "trade_history_coverage_sec": 60.0,
            "trade_realized_volatility_60s_pct": 0.025,
            "trade_volume_5s": 120.0,
            "trade_volume_baseline_5s": 20.0,
        })
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=[100.0, 160.0]):
            tracker.record_candidate(
                "SBER", "BUY", metrics,
                {
                    "score": 90.0,
                    "eligible": True,
                    "regime": "TREND_ALIGNED",
                    "spread_atr_ratio": 0.15,
                },
            )
            outcomes = tracker.observe_market_tick("SBER", quote_metrics(100.2, 100.3))

        self.assertEqual(len(outcomes), 1)
        label = outcomes[0]
        self.assertEqual(label["trade_count_60s"], 32)
        self.assertEqual(label["trade_flow_imbalance_30s"], 0.45)
        self.assertEqual(label["trade_history_coverage_sec"], 60.0)
        self.assertEqual(label["trade_realized_volatility_60s_pct"], 0.025)
        self.assertEqual(label["trade_volume_5s"], 120.0)
        self.assertEqual(label["trade_volume_baseline_5s"], 20.0)

        segments = tracker.statistics_snapshot()["segments"]
        self.assertEqual(segments["spread_atr_bucket=0.10-0.20"]["labels"], 1)
        self.assertEqual(segments["trade_count_bucket=20-49"]["labels"], 1)
        self.assertEqual(segments["flow_alignment=strong_aligned"]["labels"], 1)
        self.assertEqual(segments["side_flow_alignment=BUY|strong_aligned"]["labels"], 1)


    def test_signal_verdict_and_execution_use_deterministic_attribution(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=100.0):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 91.0, "eligible": True, "regime": "TREND_ALIGNED"},
            )
        self.assertIsNotNone(candidate_id)
        self.assertTrue(tracker.attach_signal_verdict(
            candidate_id,
            verdict_id="signal-123",
            engine_version="stock-signal-v1",
            decision="BUY",
            signal_status="SHADOW_PASS",
            signal_score=73.5,
            block_reasons=[],
            reason_code="LOCAL_CANDIDATE_ACCEPTED",
            execution_status="PENDING",
        ))
        self.assertTrue(tracker.update_execution_result(
            candidate_id, execution_status="OPENED",
        ))
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=160.0):
            labels = tracker.observe_market_tick("SBER", quote_metrics(100.3, 100.4))
        self.assertEqual(len(labels), 1)
        label = labels[0]
        self.assertTrue(label["signal_linked"])
        self.assertEqual(label["signal_attribution_state"], "LINKED")
        self.assertEqual(label["signal_verdict_id"], "signal-123")
        self.assertEqual(label["signal_engine_version"], "stock-signal-v1")
        self.assertEqual(label["signal_decision"], "BUY")
        self.assertEqual(label["signal_score"], 73.5)
        self.assertEqual(label["signal_execution_status"], "OPENED")
        self.assertNotIn("llm_linked", label)
        self.assertNotIn("llm_confidence", label)

    def test_signal_attribution_is_segmented_by_state_reason_and_execution(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=(100.0, 160.0)):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 91.0, "eligible": True, "regime": "TREND_ALIGNED"},
            )
            self.assertTrue(tracker.attach_signal_verdict(
                candidate_id,
                verdict_id="signal-segment-1",
                engine_version="stock-signal-v1",
                decision="BUY",
                signal_status="APPROVED",
                signal_score=73.5,
                block_reasons=(),
                reason_code="LOCAL_CANDIDATE_ACCEPTED",
                execution_status="PENDING",
            ))
            self.assertTrue(tracker.update_execution_result(
                candidate_id, execution_status="OPENED",
            ))
            labels = tracker.observe_market_tick("SBER", quote_metrics(100.3, 100.4))
        self.assertEqual(len(labels), 1)
        segments = tracker.statistics_snapshot()["segments"]
        self.assertEqual(segments["signal_linked=True"]["ok"], 1)
        self.assertEqual(segments["signal_attribution_state=LINKED"]["ok"], 1)
        self.assertEqual(segments["signal_reason_code=LOCAL_CANDIDATE_ACCEPTED"]["ok"], 1)
        self.assertEqual(segments["signal_execution_status=OPENED"]["ok"], 1)
        self.assertEqual(segments["horizon_signal_decision=60s|BUY"]["ok"], 1)
        self.assertEqual(segments["horizon_signal_status=60s|APPROVED"]["ok"], 1)
        self.assertEqual(segments["horizon_signal_execution=60s|OPENED"]["ok"], 1)

    def test_signal_verdict_duplicate_is_idempotent_and_conflict_cannot_overwrite(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=100.0):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 91.0, "eligible": True},
            )
        kwargs = {
            "verdict_id": "signal-stable",
            "engine_version": "stock-signal-v1",
            "decision": "BUY",
            "signal_status": "SHADOW_PASS",
            "signal_score": 73.5,
            "reason_code": "ACCEPTED",
            "execution_status": "PENDING",
        }
        self.assertTrue(tracker.attach_signal_verdict(candidate_id, **kwargs))
        self.assertTrue(tracker.attach_signal_verdict(
            candidate_id, **{**kwargs, "decision": "SELL", "signal_score": 99.0},
        ))
        self.assertFalse(tracker.attach_signal_verdict(
            candidate_id, **{**kwargs, "verdict_id": "different-verdict", "decision": "SELL"},
        ))
        row = tracker._pending["SBER"][0]
        self.assertEqual(row["signal_verdict_id"], "signal-stable")
        self.assertEqual(row["signal_decision"], "BUY")
        self.assertEqual(row["signal_score"], 73.5)

    def test_signal_prefilter_rejection_cannot_be_overwritten(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=(100.0, 160.0)):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 60.0, "eligible": False, "regime": "TRANSITION_OR_RANGE"},
            )
            self.assertTrue(tracker.mark_signal_not_evaluated(
                candidate_id, reason_code="ATR_NOT_READY",
            ))
            self.assertFalse(tracker.attach_signal_verdict(
                candidate_id,
                verdict_id="late-signal",
                engine_version="stock-signal-v1",
                decision="BUY",
                signal_status="SHADOW_PASS",
                signal_score=80.0,
            ))
            labels = tracker.observe_market_tick("SBER", quote_metrics(100.2, 100.3))
        self.assertEqual(len(labels), 1)
        self.assertEqual(labels[0]["signal_attribution_state"], "NOT_EVALUATED")
        self.assertEqual(labels[0]["signal_reason_code"], "ATR_NOT_READY")

    def test_llm_verdict_and_final_execution_are_linked_to_forward_labels(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=100.0):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 91.0, "eligible": True, "regime": "TREND_ALIGNED"},
            )
        self.assertIsNotNone(candidate_id)
        self.assertTrue(tracker.attach_llm_verdict(
            candidate_id,
            verdict_id="verdict-123",
            model_decision="APPROVE",
            final_decision="BUY",
            signal_status="APPROVED",
            confidence=88.5,
            reason_code="APPROVED",
            local_guard="PRE_LLM_VALIDATED",
            execution_status="PENDING",
        ))
        self.assertTrue(tracker.update_execution_result(
            candidate_id, execution_status="OPENED",
        ))

        with patch("strategy.shadow_outcomes.time.monotonic", return_value=160.0):
            labels = tracker.observe_market_tick("SBER", quote_metrics(100.3, 100.4))

        self.assertEqual(len(labels), 1)
        label = labels[0]
        self.assertTrue(label["llm_linked"])
        self.assertEqual(label["llm_verdict_id"], "verdict-123")
        self.assertEqual(label["llm_model_decision"], "APPROVE")
        self.assertEqual(label["llm_final_decision"], "BUY")
        self.assertEqual(label["llm_signal_status"], "APPROVED")
        self.assertEqual(label["llm_confidence"], 88.5)
        self.assertEqual(label["llm_execution_status"], "OPENED")
        segments = tracker.statistics_snapshot()["segments"]
        self.assertEqual(segments["llm_model_decision=APPROVE"]["labels"], 1)
        self.assertEqual(segments["llm_final_decision=BUY"]["labels"], 1)
        self.assertEqual(segments["llm_execution_status=OPENED"]["labels"], 1)

    def test_llm_scorecard_splits_decisions_and_confidence_by_horizon(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60, 180))
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=100.0):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 91.0, "eligible": True, "regime": "TREND_ALIGNED"},
            )
        self.assertTrue(tracker.attach_llm_verdict(
            candidate_id,
            verdict_id="verdict-horizon",
            model_decision="APPROVE",
            final_decision="BUY",
            signal_status="APPROVED",
            confidence=87.0,
            reason_code="TREND_CONFIRMED",
            local_guard="PRE_LLM_VALIDATED",
            execution_status="OPENED",
        ))
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=(160.0, 280.0)):
            first = tracker.observe_market_tick("SBER", quote_metrics(100.2, 100.3))
            second = tracker.observe_market_tick("SBER", quote_metrics(100.4, 100.5))

        self.assertEqual([row["horizon_sec"] for row in first], [60])
        self.assertEqual([row["horizon_sec"] for row in second], [180])
        segments = tracker.statistics_snapshot()["segments"]
        self.assertEqual(segments["horizon_llm_model_decision=60s|APPROVE"]["ok"], 1)
        self.assertEqual(segments["horizon_llm_model_decision=180s|APPROVE"]["ok"], 1)
        self.assertEqual(segments["horizon_llm_decision_confidence=60s|APPROVE|80-89"]["ok"], 1)
        self.assertEqual(segments["horizon_llm_execution=180s|OPENED"]["ok"], 1)
        self.assertEqual(segments["horizon_llm_final_decision=60s|BUY"]["ok"], 1)
        self.assertEqual(segments["horizon_llm_confidence=180s|80-89"]["ok"], 1)
        self.assertEqual(segments["horizon_llm_model_decision=60s|APPROVE"]["sample_quality"], "INSUFFICIENT_LT_30")

    def test_pre_llm_rejection_is_distinct_from_missing_verdict_link(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=(100.0, 160.0)):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 60.0, "eligible": False, "regime": "TRANSITION_OR_RANGE"},
            )
            self.assertTrue(tracker.mark_llm_not_called(
                candidate_id, reason_code="ATR_NOT_READY",
            ))
            # A later callback must not overwrite an already classified pre-LLM reject.
            self.assertFalse(tracker.attach_llm_verdict(
                candidate_id,
                verdict_id="late-verdict",
                model_decision="APPROVE",
                final_decision="BUY",
                signal_status="APPROVED",
                confidence=90.0,
                reason_code="APPROVED",
                local_guard="PRE_LLM_VALIDATED",
                execution_status="PENDING",
            ))
            labels = tracker.observe_market_tick("SBER", quote_metrics(100.2, 100.3))

        self.assertEqual(len(labels), 1)
        label = labels[0]
        self.assertFalse(label["llm_linked"])
        self.assertEqual(label["llm_attribution_state"], "NOT_CALLED")
        self.assertEqual(label["llm_not_called_reason"], "ATR_NOT_READY")
        segments = tracker.statistics_snapshot()["segments"]
        self.assertEqual(segments["llm_attribution_state=NOT_CALLED"]["ok"], 1)
        self.assertEqual(segments["llm_not_called_reason=ATR_NOT_READY"]["ok"], 1)

    def test_forward_labels_segment_pattern_regime_quality_and_rejections(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        metrics = quote_metrics(100.0, 100.1)
        metrics.update({
            "bar_pattern_confirmed": 1.0,
            "bar_pattern_name": "M1_RANGE_BREAKOUT_BUY",
            "bar_pattern_regime": "RANGE_OR_MIXED",
            "bar_pattern_candidate": "RANGE_BREAKOUT",
            "bar_pattern_quality_score": 86.0,
            "bar_pattern_rejection_reason": "",
            "bar_breakout_retest_confirmed": 1.0,
            "bar_breakout_max_extension_atr": 0.75,
            "bar_signal_gap_atr": 0.05,
            "bar_breakout_extension_atr": 0.10,
        })
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=(100.0, 160.0)):
            tracker.record_candidate(
                "SBER", "BUY", metrics,
                {"score": 90.0, "eligible": True, "regime": "M1_PATTERN_TRANSITION"},
            )
            labels = tracker.observe_market_tick("SBER", quote_metrics(100.2, 100.3))
        self.assertEqual(len(labels), 1)
        label = labels[0]
        self.assertEqual(label["m1_pattern"], "M1_RANGE_BREAKOUT_BUY")
        self.assertEqual(label["m1_pattern_regime"], "RANGE_OR_MIXED")
        self.assertEqual(label["m1_pattern_candidate"], "RANGE_BREAKOUT")
        self.assertEqual(label["m1_pattern_quality_score"], 86.0)
        self.assertEqual(label["m1_breakout_retest_confirmed"], 1.0)
        segments = tracker.statistics_snapshot()["segments"]
        self.assertEqual(segments["m1_pattern_regime=RANGE_OR_MIXED"]["labels"], 1)
        self.assertEqual(segments["m1_pattern_quality=80_100"]["labels"], 1)
        self.assertEqual(segments["side_m1_pattern=BUY|M1_RANGE_BREAKOUT_BUY"]["labels"], 1)

    def test_market_regime_and_entry_economics_are_carried_into_forward_labels(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        metrics = quote_metrics(100.0, 100.2)
        metrics.update({
            "bar_atr_pct": 0.60,
            "price_change_pct": 0.20,
            "price_vs_vwap_pct": 0.15,
            "bar_trend_up": 1.0,
            "bar_trend_down": 0.0,
            "trade_flow_imbalance_30s": 0.30,
            "trade_count_60s": 40,
            "trade_history_coverage_sec": 60.0,
            "trade_data_ready": 1.0,
            "trade_metrics_age_sec": 0.2,
        })
        with patch.dict("os.environ", {
            "PILUITUS_PAPER_COMMISSION_PCT": "0.05",
            "PILUITUS_PAPER_SLIPPAGE_BPS": "2",
        }), patch("strategy.shadow_outcomes.time.monotonic", side_effect=[100.0, 160.0]):
            tracker.record_candidate(
                "SBER", "BUY", metrics,
                {"score": 90.0, "eligible": True, "regime": "TREND_ALIGNED"},
            )
            labels = tracker.observe_market_tick("SBER", quote_metrics(100.3, 100.4))

        self.assertEqual(len(labels), 1)
        label = labels[0]
        self.assertEqual(label["market_regime"], "TREND")
        self.assertEqual(label["directional_regime"], "TREND_UP")
        self.assertEqual(label["volatility_regime"], "VOLATILITY_UNCLASSIFIED")
        self.assertGreater(label["minimum_favorable_move_pct"], 0.0)
        self.assertGreater(label["cost_to_atr_ratio"], 0.0)
        self.assertEqual(label["entry_economics"]["cost_model_status"], "CONFIGURED")
        segments = tracker.statistics_snapshot()["segments"]
        self.assertEqual(segments["market_regime=TREND"]["ok"], 1)
        self.assertEqual(segments["directional_regime=TREND_UP"]["ok"], 1)
        self.assertEqual(segments["cost_to_atr_bucket=0.25-0.50"]["ok"], 1)
        self.assertEqual(
            segments[
                "market_regime_signal_confluence=TREND|BUY|Q=unavailable|FLOW=strong_aligned|OFI=unavailable"
            ]["ok"],
            1,
        )

    def test_ofi_snapshot_is_carried_into_forward_label_and_segment(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        metrics = quote_metrics(100.0, 100.1)
        metrics.update({
            "ofi_5s": -0.20,
            "ofi_5s_available": 1.0,
            "ofi_5s_samples": 5,
            "ofi_5s_coverage_sec": 1.5,
        })
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=[100.0, 160.0]):
            tracker.record_candidate(
                "SBER", "BUY", metrics,
                {"score": 90.0, "eligible": True, "regime": "TREND_ALIGNED"},
            )
            labels = tracker.observe_market_tick("SBER", quote_metrics(100.2, 100.3))

        self.assertEqual(len(labels), 1)
        self.assertEqual(labels[0]["ofi_5s"], -0.20)
        self.assertTrue(labels[0]["ofi_5s_available"])
        self.assertEqual(labels[0]["ofi_5s_samples"], 5)
        segments = tracker.statistics_snapshot()["segments"]
        self.assertEqual(segments["ofi_alignment_5s=opposed"]["ok"], 1)
        self.assertEqual(segments["side_ofi_alignment_5s=BUY|opposed"]["ok"], 1)

    def test_llm_approved_group_reports_profit_factor_from_net_returns(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", side_effect=[100.0, 100.0]):
            winners_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 90.0, "eligible": True},
            )
            losers_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.5, 100.6),
                {"score": 90.0, "eligible": True},
            )
        for candidate_id, verdict_id in ((winners_id, "v-win"), (losers_id, "v-loss")):
            self.assertTrue(tracker.attach_llm_verdict(
                candidate_id,
                verdict_id=verdict_id,
                model_decision="APPROVE",
                final_decision="BUY",
                signal_status="APPROVED",
                confidence=90.0,
                reason_code="APPROVED",
                local_guard="PRE_LLM_VALIDATED",
                execution_status="NOT_REQUESTED",
            ))
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=160.0):
            labels = tracker.observe_market_tick("SBER", quote_metrics(100.3, 100.4))

        self.assertEqual(len(labels), 2)
        approved = tracker.statistics_snapshot()["segments"]["llm_model_decision=APPROVE"]
        self.assertEqual(approved["ok"], 2)
        self.assertGreater(approved["profit_factor"], 0.0)
        self.assertEqual(approved["positive"], 1)
        self.assertEqual(approved["negative"], 1)
        self.assertGreater(approved["average_win_pct"], 0.0)
        self.assertGreater(approved["average_loss_pct"], 0.0)
        self.assertEqual(approved["sample_quality"], "INSUFFICIENT_LT_30")


    def test_shadow_separates_near_pass_cost_and_spread_bands(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        metrics = quote_metrics(100.0, 100.1)
        metrics["bar_atr_pct"] = 0.27
        metrics["spread_pct"] = 0.10
        shadow_result = {
            "score": 82.0,
            "eligible": False,
            "regime": "TRANSITION_OR_RANGE",
            "spread_atr_ratio": 0.46,
        }
        with (
            patch.dict("os.environ", {
                "PILUITUS_PAPER_COMMISSION_PCT": "0.0354",
                "PILUITUS_PAPER_SLIPPAGE_BPS": "0",
                "PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO": "0.50",
                "PILUITUS_MAX_SPREAD_TO_ATR_RATIO": "0.50",
            }),
            patch("strategy.shadow_outcomes.time.monotonic", side_effect=(100.0, 160.0)),
        ):
            candidate_id = tracker.record_candidate("SBER", "BUY", metrics, shadow_result)
            labels = tracker.observe_market_tick("SBER", quote_metrics(100.2, 100.3))

        self.assertIsNotNone(candidate_id)
        self.assertEqual(len(labels), 1)
        label = labels[0]
        self.assertEqual(label["cost_gate_band"], "near_pass")
        self.assertEqual(label["spread_gate_band"], "near_pass")
        self.assertLessEqual(label["cost_to_atr_ratio"], label["cost_gate_limit"])
        self.assertLessEqual(label["spread_atr_ratio"], label["spread_gate_limit"])
        segments = tracker.statistics_snapshot()["segments"]
        self.assertEqual(segments["cost_gate_band=near_pass"]["ok"], 1)
        self.assertEqual(segments["spread_gate_band=near_pass"]["ok"], 1)
        self.assertEqual(segments["side_cost_gate_band=BUY|near_pass"]["ok"], 1)

    def test_shadow_marks_cost_and_spread_gate_crossings_as_near_fail(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        metrics = quote_metrics(100.0, 100.1)
        metrics["bar_atr_pct"] = 0.21
        with (
            patch.dict("os.environ", {
                "PILUITUS_PAPER_COMMISSION_PCT": "0.0354",
                "PILUITUS_PAPER_SLIPPAGE_BPS": "0",
                "PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO": "0.50",
                "PILUITUS_MAX_SPREAD_TO_ATR_RATIO": "0.50",
            }),
            patch("strategy.shadow_outcomes.time.monotonic", side_effect=(100.0, 160.0)),
        ):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", metrics,
                {"score": 70.0, "eligible": False, "regime": "TRANSITION_OR_RANGE",
                 "spread_atr_ratio": 0.58},
            )
            labels = tracker.observe_market_tick("SBER", quote_metrics(100.2, 100.3))

        self.assertIsNotNone(candidate_id)
        self.assertEqual(len(labels), 1)
        self.assertEqual(labels[0]["cost_gate_band"], "near_fail")
        self.assertEqual(labels[0]["spread_gate_band"], "near_fail")

    def test_signal_attribution_fails_closed_on_invalid_or_opposite_decision(self) -> None:
        for decision, expected_reason in (
            ("BUY_NOW", "INVALID_SIGNAL_DECISION"),
            ("SELL", "SIGNAL_DIRECTION_CONFLICT"),
        ):
            tracker = ShadowForwardTracker(horizons_seconds=(60,))
            with patch("strategy.shadow_outcomes.time.monotonic", return_value=100.0):
                candidate_id = tracker.record_candidate(
                    "SBER", "BUY", quote_metrics(100.0, 100.1),
                    {"score": 90.0, "eligible": True},
                )
            self.assertTrue(tracker.attach_signal_verdict(
                candidate_id, verdict_id=f"bad-{decision}", engine_version="v1",
                decision=decision, signal_status="SHADOW_PASS", signal_score=90.0,
            ))
            row = tracker._pending["SBER"][0]
            self.assertEqual(row["signal_decision"], "HOLD")
            self.assertEqual(row["signal_status"], "SHADOW_BLOCKED")
            self.assertEqual(row["signal_reason_code"], expected_reason)
            self.assertIn(expected_reason, row["signal_block_reasons"])

    def test_signal_attribution_is_idempotent_and_cannot_be_overwritten(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=100.0):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 90.0, "eligible": True},
            )
        kwargs = dict(
            candidate_id=candidate_id, verdict_id="first", engine_version="v1",
            decision="BUY", signal_status="SHADOW_PASS", signal_score=90.0,
        )
        self.assertTrue(tracker.attach_signal_verdict(**kwargs))
        self.assertTrue(tracker.attach_signal_verdict(**kwargs))
        self.assertFalse(tracker.attach_signal_verdict(
            **{**kwargs, "verdict_id": "second", "decision": "HOLD"},
        ))
        row = tracker._pending["SBER"][0]
        self.assertEqual(row["signal_verdict_id"], "first")
        self.assertEqual(row["signal_decision"], "BUY")

    def test_signal_attribution_rejects_missing_verdict_id_and_malformed_reasons(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=100.0):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 90.0, "eligible": True},
            )
        self.assertFalse(tracker.attach_signal_verdict(
            candidate_id, verdict_id=None, engine_version="v1", decision="BUY",
            signal_status="SHADOW_PASS", signal_score=90.0,
        ))
        self.assertTrue(tracker.attach_signal_verdict(
            candidate_id, verdict_id="valid", engine_version="v1", decision="BUY",
            signal_status="SHADOW_PASS", signal_score=90.0, block_reasons="not-a-list",
        ))
        self.assertEqual(tracker._pending["SBER"][0]["signal_block_reasons"], [])


    def test_execution_result_rejects_unknown_status_without_mutation(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=100.0):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 91.0, "eligible": True},
            )
        self.assertTrue(tracker.attach_signal_verdict(
            candidate_id, verdict_id="status-1", engine_version="v1",
            decision="BUY", signal_status="SHADOW_PASS", signal_score=91.0,
            execution_status="PENDING",
        ))
        self.assertFalse(tracker.update_execution_result(
            candidate_id, execution_status="UNKNOWN",
        ))
        self.assertEqual(
            tracker._pending["SBER"][0]["signal_execution_status"], "PENDING",
        )

    def test_execution_result_rejects_stale_pending_after_terminal_status(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=100.0):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 91.0, "eligible": True},
            )
        self.assertTrue(tracker.attach_signal_verdict(
            candidate_id, verdict_id="status-2", engine_version="v1",
            decision="BUY", signal_status="SHADOW_PASS", signal_score=91.0,
            execution_status="PENDING",
        ))
        self.assertTrue(tracker.update_execution_result(
            candidate_id, execution_status="OPENED",
        ))
        self.assertFalse(tracker.update_execution_result(
            candidate_id, execution_status="PENDING",
        ))
        self.assertFalse(tracker.update_execution_result(
            candidate_id, execution_status="FAILED",
        ))
        self.assertEqual(
            tracker._pending["SBER"][0]["signal_execution_status"], "OPENED",
        )

    def test_accepted_execution_can_be_confirmed_as_opened(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=100.0):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 91.0, "eligible": True},
            )
        self.assertTrue(tracker.attach_signal_verdict(
            candidate_id, verdict_id="status-3", engine_version="v1",
            decision="BUY", signal_status="SHADOW_PASS", signal_score=91.0,
            execution_status="ACCEPTED",
        ))
        self.assertTrue(tracker.update_execution_result(
            candidate_id, execution_status="OPENED",
        ))
        self.assertEqual(
            tracker._pending["SBER"][0]["signal_execution_status"], "OPENED",
        )

    def test_execution_result_rejects_mismatched_signal_verdict_identity(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=100.0):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 91.0, "eligible": True},
            )
        self.assertTrue(tracker.attach_signal_verdict(
            candidate_id, verdict_id="expected-verdict", engine_version="v1",
            decision="BUY", signal_status="SHADOW_PASS", signal_score=91.0,
            execution_status="PENDING",
        ))
        self.assertFalse(tracker.update_execution_result(
            candidate_id, execution_status="OPENED",
            expected_verdict_id="different-verdict",
        ))
        self.assertEqual(
            tracker._pending["SBER"][0]["signal_execution_status"], "PENDING",
        )
        self.assertTrue(tracker.update_execution_result(
            candidate_id, execution_status="OPENED",
            expected_verdict_id="expected-verdict",
        ))

    def test_execution_result_duplicate_is_idempotent(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=100.0):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 91.0, "eligible": True},
            )
        self.assertTrue(tracker.attach_signal_verdict(
            candidate_id, verdict_id="status-4", engine_version="v1",
            decision="BUY", signal_status="SHADOW_PASS", signal_score=91.0,
            execution_status="PENDING",
        ))
        self.assertTrue(tracker.update_execution_result(
            candidate_id, execution_status="OPENED",
        ))
        self.assertTrue(tracker.update_execution_result(
            candidate_id, execution_status="OPENED",
        ))

    def test_signal_attribution_rejects_unknown_initial_execution_status(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=100.0):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 91.0, "eligible": True},
            )
        self.assertFalse(tracker.attach_signal_verdict(
            candidate_id, verdict_id="invalid-status", engine_version="v1",
            decision="BUY", signal_status="SHADOW_PASS", signal_score=91.0,
            execution_status="UNKNOWN",
        ))
        row = tracker._pending["SBER"][0]
        self.assertFalse(row["signal_linked"])
        self.assertIsNone(row["signal_verdict_id"])
        self.assertEqual(row["signal_decision"], "UNAVAILABLE")
        self.assertEqual(row["signal_execution_status"], "NOT_REQUESTED")



    def test_execution_update_rejects_mismatched_ticker(self) -> None:
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        with patch("strategy.shadow_outcomes.time.monotonic", return_value=100.0):
            candidate_id = tracker.record_candidate(
                "SBER", "BUY", quote_metrics(100.0, 100.1),
                {"score": 91.0, "eligible": True},
            )
        self.assertTrue(tracker.attach_signal_verdict(
            candidate_id, verdict_id="ticker-bound", engine_version="v1",
            decision="BUY", signal_status="APPROVED", signal_score=91.0,
            execution_status="PENDING",
        ))
        self.assertFalse(tracker.update_execution_result(
            candidate_id, execution_status="OPENED",
            expected_verdict_id="ticker-bound", expected_ticker="GAZP",
        ))
        self.assertEqual(
            tracker._pending["SBER"][0]["signal_execution_status"], "PENDING",
        )
        self.assertTrue(tracker.update_execution_result(
            candidate_id, execution_status="OPENED",
            expected_verdict_id="ticker-bound", expected_ticker="SBER",
        ))


if __name__ == "__main__":
    unittest.main()
