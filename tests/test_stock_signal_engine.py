from __future__ import annotations

import unittest

from strategy.signal_engine import SIGNAL_ENGINE_VERSION, evaluate_stock_signal


class StockSignalEngineTests(unittest.TestCase):
    def test_missing_market_evidence_fails_closed_and_never_authorizes_execution(self):
        result = evaluate_stock_signal("BUY", None)
        self.assertEqual(result["signal_engine"], SIGNAL_ENGINE_VERSION)
        self.assertEqual(result["signal"], "HOLD")
        self.assertEqual(result["signal_status"], "SHADOW_BLOCKED")
        self.assertEqual(result["authorization"], "SHADOW_ONLY")
        self.assertFalse(result["execution_authorized"])
        self.assertTrue(result["hard_blocks"])

    def test_invalid_direction_fails_closed(self):
        result = evaluate_stock_signal("SIDEWAYS", {})
        self.assertEqual(result["signal"], "HOLD")
        self.assertFalse(result["execution_authorized"])
        self.assertIn("invalid_direction", result["hard_blocks"])

    def test_signal_is_explicitly_research_only_even_when_metrics_are_supplied(self):
        result = evaluate_stock_signal("BUY", {})
        self.assertEqual(result["authorization"], "SHADOW_ONLY")
        self.assertFalse(result["execution_authorized"])
        self.assertIn(result["signal_status"], {"SHADOW_PASS", "SHADOW_BLOCKED"})


if __name__ == "__main__":
    unittest.main()
