from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone

from strategy.entry_calibration import (
    build_strategy_edge_calibration,
    evaluate_strategy_edge_calibration,
    strategy_edge_calibration_gate_enabled,
)


class StrategyEdgeCalibrationTests(unittest.TestCase):
    def test_paper_edge_gate_is_shadow_only_by_default(self):
        self.assertFalse(strategy_edge_calibration_gate_enabled(paper_mode=True))
        self.assertFalse(
            strategy_edge_calibration_gate_enabled(
                paper_mode=True, configured_value="false"
            )
        )

    def test_paper_edge_gate_requires_explicit_opt_in(self):
        self.assertTrue(
            strategy_edge_calibration_gate_enabled(
                paper_mode=True, configured_value="true"
            )
        )
        self.assertTrue(
            strategy_edge_calibration_gate_enabled(
                paper_mode=True, configured_value="1"
            )
        )

    def test_paper_edge_gate_cannot_be_enabled_outside_paper_mode(self):
        self.assertFalse(
            strategy_edge_calibration_gate_enabled(
                paper_mode=False, configured_value="true"
            )
        )

    @staticmethod
    def labels(candidate_count: int = 100, *, validation_loss: bool = False):
        start = datetime(2026, 1, 1, 9, 0, tzinfo=timezone.utc)
        rows = []
        for index in range(candidate_count):
            entry = (start + timedelta(seconds=index * 700)).isoformat()
            for horizon in (60, 180, 300, 600):
                value = 0.08 + (index % 5) * 0.005
                if validation_loss and index >= candidate_count - max(30, int(candidate_count * 0.30)):
                    value = -0.10 - (index % 4) * 0.01
                rows.append({
                    "candidate_id": f"candidate-{index}",
                    "ticker": "SBER" if index % 2 else "GAZP",
                    "side": "BUY",
                    "market_regime": "TREND",
                    "strategy_variant": "TREND_CONTINUATION",
                    "strategy_variant_id": "BUY|TREND_CONTINUATION",
                    "strategy_edge_model_version": 2,
                    "strategy_eligible": True,
                    "shadow_eligible": True,
                    "entry_time_utc": entry,
                    "horizon_sec": horizon,
                    "result": "OK",
                    "label_quality": "ON_TIME",
                    "net_executable_return_pct": value,
                })
        return rows

    def test_positive_edge_requires_train_and_later_holdout_at_both_entry_horizons(self):
        report = build_strategy_edge_calibration(self.labels())
        key = "BUY|TREND|TREND_CONTINUATION"
        self.assertTrue(report["available"])
        cohort = report["cohorts"][key]
        self.assertTrue(cohort["eligible"], cohort)
        self.assertGreaterEqual(cohort["train_candidates"], 30)
        self.assertGreaterEqual(cohort["validation_candidates"], 30)
        self.assertTrue(cohort["horizons"]["180s"]["qualified"])
        self.assertTrue(cohort["horizons"]["300s"]["qualified"])
        self.assertGreater(cohort["horizons"]["180s"]["validation"]["expectancy_lower_95_pct"], 0.0)

    def test_negative_later_holdout_fails_even_when_training_history_is_positive(self):
        report = build_strategy_edge_calibration(self.labels(validation_loss=True))
        cohort = report["cohorts"]["BUY|TREND|TREND_CONTINUATION"]
        self.assertFalse(cohort["eligible"])
        self.assertFalse(cohort["horizons"]["180s"]["validation"]["qualified"])
        self.assertLess(cohort["horizons"]["180s"]["validation"]["expectancy_net_pct"], 0.0)

    def test_insufficient_train_or_holdout_sample_fails_closed(self):
        report = build_strategy_edge_calibration(self.labels(candidate_count=50))
        cohort = report["cohorts"]["BUY|TREND|TREND_CONTINUATION"]
        self.assertFalse(cohort["eligible"])
        self.assertEqual(cohort["reason"], "INSUFFICIENT_CANDIDATES_FOR_SEPARATE_TRAIN_AND_HOLDOUT")

    def test_side_and_market_regime_are_not_mixed(self):
        rows = self.labels()
        for row in rows:
            row["side"] = "SELL"
            row["strategy_variant_id"] = "SELL|TREND_CONTINUATION"
        result = evaluate_strategy_edge_calibration(
            rows,
            side="BUY",
            market_regime="TREND",
            strategy_variant="TREND_CONTINUATION",
        )
        self.assertFalse(result["eligible"])
        self.assertEqual(result["reason"], "NO_VERSIONED_OUT_OF_SAMPLE_HISTORY")

    def test_legacy_or_future_label_rows_cannot_qualify(self):
        rows = self.labels()
        rows = [{**row, "strategy_edge_model_version": 1} for row in rows]
        report = build_strategy_edge_calibration(rows)
        self.assertFalse(report["available"])
        self.assertGreater(report["excluded_legacy_or_old_model_rows"], 0)


if __name__ == "__main__":
    unittest.main()
