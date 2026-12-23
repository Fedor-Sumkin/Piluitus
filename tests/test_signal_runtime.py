from __future__ import annotations

import unittest
from unittest.mock import patch

from strategy.signal_runtime import build_signal_runtime_result


class SignalRuntimeAdapterTests(unittest.TestCase):
    def test_builds_non_executable_shadow_analysis(self):
        evaluation = {
            "signal_engine": "stock-signal-v1",
            "signal_decision": "BUY",
            "signal_status": "SHADOW_PASS",
            "signal_score": 82.5,
            "signal_block_reasons": [],
            "signal_reason_code": "SIGNAL_ELIGIBLE",
            "authorization": "SHADOW_ONLY",
            "execution_authorized": False,
        }
        with patch(
            "strategy.signal_runtime.evaluate_stock_signal",
            return_value=evaluation,
        ) as engine:
            result = build_signal_runtime_result("BUY", {"bid": 10.0})

        engine.assert_called_once_with("BUY", {"bid": 10.0})
        self.assertEqual(result["decision"], "BUY")
        self.assertEqual(result["reason_code"], "SIGNAL_ELIGIBLE")
        self.assertEqual(result["score"], 82.5)
        self.assertEqual(result["analysis"]["signal_status"], "SHADOW_PASS")
        self.assertEqual(result["analysis"]["authorization"], "SHADOW_ONLY")
        self.assertFalse(result["analysis"]["execution_authorized"])
        self.assertNotIn("confidence", result["analysis"])
        self.assertNotIn("confidence_score", result["analysis"])

    def test_missing_or_invalid_decision_fails_closed_to_hold(self):
        for decision in ("", "OPEN", "APPROVE", None):
            with self.subTest(decision=decision):
                with patch(
                    "strategy.signal_runtime.evaluate_stock_signal",
                    return_value={
                        "signal_decision": decision,
                        "signal_reason_code": "",
                        "signal_block_reasons": None,
                    },
                ):
                    result = build_signal_runtime_result("BUY", {})
                self.assertEqual(result["decision"], "HOLD")
                self.assertEqual(result["reason_code"], "SIGNAL_NOT_EVALUATED")
                self.assertEqual(result["block_reasons"], [])
                self.assertFalse(result["analysis"]["execution_authorized"])

    def test_non_directional_candidate_remains_hold(self):
        with patch(
            "strategy.signal_runtime.evaluate_stock_signal",
            return_value={
                "signal_decision": "HOLD",
                "signal_reason_code": "NO_DIRECTIONAL_CANDIDATE",
                "signal_block_reasons": [],
            },
        ):
            result = build_signal_runtime_result("NONE", None)
        self.assertEqual(result["decision"], "HOLD")
        self.assertEqual(result["reason_code"], "NO_DIRECTIONAL_CANDIDATE")
        self.assertEqual(result["analysis"]["authorization"], "SHADOW_ONLY")


if __name__ == "__main__":
    unittest.main()
