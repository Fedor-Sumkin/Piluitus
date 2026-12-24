from __future__ import annotations

import unittest
from unittest.mock import patch

from strategy.signal_engine import SIGNAL_ENGINE_VERSION, evaluate_stock_signal


class StockSignalEngineTests(unittest.TestCase):
    def test_signal_is_always_shadow_only_and_never_execution_authorized(self):
        result = evaluate_stock_signal("BUY", {})
        self.assertEqual(result["signal_engine"], SIGNAL_ENGINE_VERSION)
        self.assertEqual(result["authorization"], "SHADOW_ONLY")
        self.assertFalse(result["execution_authorized"])
        self.assertIn(result["signal"], {"BUY", "HOLD"})

    def test_non_directional_candidate_returns_hold(self):
        result = evaluate_stock_signal("NONE", {})
        self.assertEqual(result["signal"], "HOLD")
        self.assertEqual(result["signal_decision"], "HOLD")
        self.assertEqual(result["signal_status"], "SHADOW_BLOCKED")
        self.assertEqual(result["signal_reason_code"], "NO_DIRECTIONAL_CANDIDATE")

    def test_score_is_exported_as_diagnostic_not_confidence(self):
        result = evaluate_stock_signal("BUY", {})
        self.assertIsInstance(result["signal_score"], float)
        self.assertGreaterEqual(result["signal_score"], 0.0)
        self.assertNotIn("confidence", result)
        self.assertNotIn("confidence_score", result)

    def test_block_reasons_are_available_as_stable_attribution(self):
        result = evaluate_stock_signal("SELL", {})
        self.assertIsInstance(result["signal_block_reasons"], list)
        self.assertEqual(result["signal_reason_code"], (
            result["signal_block_reasons"][0]
            if result["signal_block_reasons"] else "NO_DIRECTIONAL_CANDIDATE"
        ))

    def test_non_finite_and_non_numeric_scores_fail_closed(self):
        for value in (None, "invalid", float("nan"), float("inf"), float("-inf")):
            with self.subTest(value=value):
                with patch(
                    "strategy.signal_engine.evaluate_scalping_candidate",
                    return_value={"strategy_eligible": True, "strategy_score": value},
                ):
                    result = evaluate_stock_signal("BUY", {})
                self.assertEqual(result["signal_score"], 0.0)
                self.assertEqual(result["signal"], "BUY")
                self.assertEqual(result["authorization"], "SHADOW_ONLY")
                self.assertFalse(result["execution_authorized"])


if __name__ == "__main__":
    unittest.main()
