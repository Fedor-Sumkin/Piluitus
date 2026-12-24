from __future__ import annotations

import unittest

from strategy.decision_diagnostics import (
    build_llm_feature_snapshot,
    classify_hold_reason_bucket,
)


class DecisionDiagnosticsTests(unittest.TestCase):
    def test_pre_and_post_llm_snapshots_keep_their_own_metric_values(self):
        pre = build_llm_feature_snapshot({
            "volume_spike": 92.8,
            "trade_data_ready": 1,
            "bar_pattern_name": "M1_RANGE_BREAKOUT_BUY",
            "bar_atr": 1.25,
            "m1_evidence_state": "ALIGNED",
            "direction_evidence_state": "ALIGNED",
        })
        post = build_llm_feature_snapshot({
            "volume_spike": 0.07,
            "trade_data_ready": 1,
            "bar_pattern_name": "M1_RANGE_BREAKOUT_BUY",
            "bar_atr": 1.25,
            "direction_evidence_state": "ALIGNED",
        })
        self.assertEqual(pre["volume_spike"], 92.8)
        self.assertEqual(post["volume_spike"], 0.07)
        self.assertEqual(pre["m1_pattern"], "M1_RANGE_BREAKOUT_BUY")
        self.assertEqual(pre["m1_evidence_state"], "ALIGNED")
        self.assertEqual(post["m1_atr"], 1.25)

    def test_llm_snapshot_keeps_queue_ofi_and_entry_cost_metrics(self):
        snapshot = build_llm_feature_snapshot({
            "queue_imbalance_5s": 0.35,
            "queue_imbalance_5s_available": 1.0,
            "queue_imbalance_5s_coverage_sec": 4.0,
            "ofi_5s": 0.18,
            "ofi_5s_available": 1.0,
            "ofi_5s_age_sec": 0.2,
            "order_book_valid": 1.0,
            "order_book_age_sec": 0.3,
            "entry_cost_to_atr_ratio": 0.31,
            "entry_cost_to_atr_limit": 0.50,
            "entry_minimum_favorable_move_pct": 0.12,
            "entry_cost_model_status": "INCOMPLETE_OR_ZERO_ASSUMPTION",
        })
        self.assertEqual(snapshot["queue_imbalance_5s"], 0.35)
        self.assertEqual(snapshot["ofi_5s"], 0.18)
        self.assertEqual(snapshot["order_book_valid"], 1.0)
        self.assertEqual(snapshot["entry_cost_to_atr_ratio"], 0.31)
        self.assertEqual(snapshot["entry_cost_model_status"], "INCOMPLETE_OR_ZERO_ASSUMPTION")

    def test_aggressor_flow_quality_is_preserved_in_llm_snapshot(self):
        snapshot = build_llm_feature_snapshot({
            "trade_flow_ready": 1.0,
            "trade_flow_known_trade_count_30s": 8,
            "trade_flow_unknown_trade_count_30s": 2,
            "trade_flow_known_volume_share_30s": 0.85,
            "trade_flow_known_volume_30s": 850.0,
            "trade_flow_total_volume_30s": 1000.0,
            "trade_flow_min_known_trades_30s": 3,
            "trade_flow_min_known_volume_share": 0.50,
        })
        self.assertEqual(snapshot["trade_flow_ready"], 1.0)
        self.assertEqual(snapshot["trade_flow_known_trade_count_30s"], 8)
        self.assertEqual(snapshot["trade_flow_known_volume_share_30s"], 0.85)
        self.assertEqual(snapshot["trade_flow_min_known_trades_30s"], 3)
        self.assertEqual(snapshot["trade_flow_min_known_volume_share"], 0.50)

    def test_invalid_metrics_are_json_safe(self):
        snapshot = build_llm_feature_snapshot({
            "volume_spike": float("nan"),
            "trade_data_ready": True,
        })
        self.assertIsNone(snapshot["volume_spike"])
        self.assertIsNone(snapshot["trade_data_ready"])
        self.assertEqual(snapshot["direction_evidence_state"], "UNAVAILABLE")

    def test_hold_reason_buckets_cover_known_families(self):
        cases = {
            "HOLD_M1_CONTRADICTION": "m1",
            "HOLD_INSUFFICIENT_SUPPORT": "support",
            "HOLD_RISK_REWARD": "risk_reward",
            "HOLD_WEAK_DIRECTION": "direction",
            "HOLD_WEAK_VOLUME": "volume",
            "HOLD_WIDE_SPREAD": "spread",
            "HOLD_STALE_BBO": "stale",
            "NOT_PROVIDED": "other",
        }
        for reason, expected in cases.items():
            with self.subTest(reason=reason):
                self.assertEqual(classify_hold_reason_bucket(reason), expected)


if __name__ == "__main__":
    unittest.main()


from strategy.decision_diagnostics import classify_signal_block_reason


class SignalBlockReasonTests(unittest.TestCase):
    def test_deterministic_reasons_map_to_model_independent_buckets(self):
        cases = {
            "m1_pattern_not_confirmed": "signal_quality",
            "queue_trade_flow_conflict": "microstructure",
            "planned_move_does_not_cover_full_round_trip_cost": "economics",
            "trend_direction_not_aligned": "direction_regime",
            "volume_impulse_unconfirmed": "volume",
            "bbo_stale": "freshness",
            "risk_limit_exceeded": "risk",
            "unknown_reason": "other",
        }
        for reason, expected in cases.items():
            with self.subTest(reason=reason):
                self.assertEqual(classify_signal_block_reason(reason), expected)
