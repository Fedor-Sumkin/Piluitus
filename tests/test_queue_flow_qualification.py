from __future__ import annotations

import math
import unittest

from strategy.queue_flow_qualification import (
    evaluate_queue_flow_confirmation,
    has_queue_trade_flow_conflict,
)


def inputs(**overrides):
    metrics = {
        "bbo_max_age_sec": 2.0,
        "queue_imbalance_5s_available": 1.0,
        "queue_imbalance_available": 1.0,
        "order_book_valid": 1.0,
        "queue_imbalance_5s_age_sec": 0.2,
        "queue_imbalance_5s": 0.30,
        "queue_imbalance_5s_coverage_sec": 4.0,
        "trade_data_ready": 1.0,
        "trade_metrics_age_sec": 1.0,
        "trade_flow_imbalance_30s": 0.30,
    }
    metrics.update(overrides)
    readiness = {
        "queue_available": True, "queue_age": 0.2,
        "queue_imbalance": metrics["queue_imbalance_5s"],
        "queue_coverage": metrics["queue_imbalance_5s_coverage_sec"],
        "flow_ready": metrics["trade_data_ready"] >= 0.5 and metrics["trade_metrics_age_sec"] <= 5.0,
        "flow_imbalance": metrics["trade_flow_imbalance_30s"],
        "max_age": 2.0,
    }
    return metrics, readiness


class QueueFlowQualificationTests(unittest.TestCase):
    def test_strong_supporting_queue_and_flow_receive_full_components(self):
        metrics, readiness = inputs()
        result = evaluate_queue_flow_confirmation("BUY", metrics, readiness)
        self.assertEqual(result["queue_component"], 12.0)
        self.assertEqual(result["flow_component"], 8.0)
        self.assertEqual(result["hard_blocks"], [])

    def test_queue_and_flow_component_boundaries(self):
        cases = (
            (0.25, 0.25, 12.0, 8.0),
            (0.10, 0.10, 9.0, 6.0),
            (0.01, 0.01, 6.0, 4.0),
            (0.00, 0.00, 3.0, 2.0),
            (-0.11, -0.11, -3.0, 0.0),
        )
        for queue, flow, expected_queue, expected_flow in cases:
            with self.subTest(queue=queue, flow=flow):
                metrics, readiness = inputs(
                    queue_imbalance_5s=queue,
                    trade_flow_imbalance_30s=flow,
                )
                readiness["queue_imbalance"] = queue
                readiness["flow_imbalance"] = flow
                result = evaluate_queue_flow_confirmation("BUY", metrics, readiness)
                self.assertEqual(result["queue_component"], expected_queue)
                self.assertEqual(result["flow_component"], expected_flow)

    def test_unavailable_queue_blocks_scoring_but_not_conflict(self):
        metrics, readiness = inputs(queue_imbalance_5s_available=0.0)
        readiness["queue_available"] = False
        result = evaluate_queue_flow_confirmation("BUY", metrics, readiness)
        self.assertEqual(result["queue_component"], 0.0)
        self.assertEqual(result["flow_component"], 0.0)
        self.assertEqual(result["hard_blocks"], [])
        self.assertFalse(has_queue_trade_flow_conflict("BUY", metrics))

    def test_stale_flow_is_a_hard_block_when_queue_is_ready(self):
        metrics, readiness = inputs(trade_data_ready=0.0)
        readiness["flow_ready"] = False
        result = evaluate_queue_flow_confirmation("BUY", metrics, readiness)
        self.assertEqual(result["flow_component"], 0.0)
        self.assertIn("trade_flow_unavailable_or_stale", result["hard_blocks"])

    def test_conflict_detection_is_directional_and_requires_fresh_data(self):
        metrics, _ = inputs(trade_flow_imbalance_30s=-0.30)
        self.assertTrue(has_queue_trade_flow_conflict("BUY", metrics))
        self.assertFalse(has_queue_trade_flow_conflict("SELL", metrics))
        metrics["queue_imbalance_5s"] = -0.30
        metrics["trade_flow_imbalance_30s"] = 0.30
        self.assertTrue(has_queue_trade_flow_conflict("SELL", metrics))
        self.assertFalse(has_queue_trade_flow_conflict("BUY", metrics))
        metrics["queue_imbalance_5s_age_sec"] = 6.0
        self.assertFalse(has_queue_trade_flow_conflict("SELL", metrics))

    def test_conflict_requires_full_five_second_queue_coverage_contract(self):
        metrics, _ = inputs(queue_imbalance_5s_coverage_sec=0.99, trade_flow_imbalance_30s=-0.30)
        self.assertFalse(has_queue_trade_flow_conflict("BUY", metrics))
        metrics["queue_imbalance_5s_coverage_sec"] = 1.0
        self.assertTrue(has_queue_trade_flow_conflict("BUY", metrics))

    def test_invalid_flow_measurement_does_not_create_conflict(self):
        metrics, _ = inputs(trade_flow_imbalance_30s=math.nan)
        self.assertFalse(has_queue_trade_flow_conflict("BUY", metrics))


if __name__ == "__main__":
    unittest.main()
