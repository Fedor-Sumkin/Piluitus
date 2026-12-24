from __future__ import annotations

import math
import unittest
from unittest.mock import patch

from strategy.signal_runtime import build_signal_runtime_result


class SignalRuntimeAdapterTests(unittest.TestCase):
    def _passing_evaluation(self):
        return {
            "signal_engine": "stock-signal-v1",
            "signal_decision": "BUY",
            "signal_status": "SHADOW_PASS",
            "signal_score": 82.5,
            "signal_block_reasons": [],
            "strategy_hard_blocks": [],
            "hard_blocks": [],
            "strategy_eligible": True,
            "signal_reason_code": "SIGNAL_ELIGIBLE",
            "authorization": "SHADOW_ONLY",
            "execution_authorized": False,
        }

    def test_builds_non_executable_shadow_analysis(self):
        with patch(
            "strategy.signal_runtime.evaluate_stock_signal",
            return_value=self._passing_evaluation(),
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
                self.assertEqual(result["reason_code"], "INVALID_SIGNAL_DECISION")
                self.assertIn("INVALID_SIGNAL_DECISION", result["block_reasons"])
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
        self.assertEqual(result["analysis"]["signal_status"], "SHADOW_BLOCKED")

    def test_directional_result_requires_complete_shadow_contract(self):
        mutations = (
            ("signal_status", "SHADOW_BLOCKED", "SIGNAL_RUNTIME_STATUS_CONFLICT"),
            ("strategy_eligible", False, "SIGNAL_RUNTIME_ELIGIBILITY_CONFLICT"),
            ("authorization", "LIVE", "SIGNAL_RUNTIME_AUTHORIZATION_CONFLICT"),
            ("execution_authorized", True, "SIGNAL_RUNTIME_EXECUTION_CONFLICT"),
        )
        for field, value, reason in mutations:
            with self.subTest(field=field):
                evaluation = self._passing_evaluation()
                evaluation[field] = value
                with patch(
                    "strategy.signal_runtime.evaluate_stock_signal",
                    return_value=evaluation,
                ):
                    result = build_signal_runtime_result("BUY", {})
                self.assertEqual(result["decision"], "HOLD")
                self.assertIn(reason, result["block_reasons"])
                self.assertEqual(result["analysis"]["signal_status"], "SHADOW_BLOCKED")
                self.assertFalse(result["analysis"]["execution_authorized"])

    def test_malformed_block_fields_are_normalized_and_merged(self):
        evaluation = self._passing_evaluation()
        evaluation["signal_block_reasons"] = "STALE_BOOK"
        evaluation["strategy_hard_blocks"] = ["STALE_BOOK", "RISK_GUARD"]
        evaluation["hard_blocks"] = "ENTRY_GUARD"
        with patch(
            "strategy.signal_runtime.evaluate_stock_signal",
            return_value=evaluation,
        ):
            result = build_signal_runtime_result("BUY", {})
        self.assertEqual(
            result["block_reasons"],
            [
                "STALE_BOOK",
                "RISK_GUARD",
                "ENTRY_GUARD",
                "SIGNAL_RUNTIME_RESULT_CONTRACT_CONFLICT",
            ],
        )
        self.assertEqual(result["decision"], "HOLD")

    def test_nonfinite_score_fails_closed(self):
        for value in (None, "bad", math.nan, math.inf, -math.inf):
            with self.subTest(value=value):
                evaluation = self._passing_evaluation()
                evaluation["signal_score"] = value
                with patch(
                    "strategy.signal_runtime.evaluate_stock_signal",
                    return_value=evaluation,
                ):
                    result = build_signal_runtime_result("BUY", {})
                self.assertEqual(result["decision"], "HOLD")
                self.assertEqual(result["score"], 0.0)
                self.assertIn("INVALID_SIGNAL_SCORE", result["block_reasons"])

    def test_non_mapping_result_and_evaluator_exception_fail_closed(self):
        for outcome in (None, RuntimeError("internal detail")):
            with self.subTest(outcome=type(outcome).__name__):
                with patch(
                    "strategy.signal_runtime.evaluate_stock_signal",
                    side_effect=outcome if isinstance(outcome, Exception) else None,
                    return_value=None if outcome is None else unittest.mock.DEFAULT,
                ):
                    result = build_signal_runtime_result("SELL", {})
                self.assertEqual(result["decision"], "HOLD")
                self.assertEqual(result["analysis"]["signal_status"], "SHADOW_BLOCKED")
                self.assertFalse(result["analysis"]["execution_authorized"])

    def test_source_evaluation_is_not_mutated(self):
        evaluation = self._passing_evaluation()
        original = dict(evaluation)
        with patch(
            "strategy.signal_runtime.evaluate_stock_signal",
            return_value=evaluation,
        ):
            build_signal_runtime_result("BUY", {})
        self.assertEqual(evaluation, original)


if __name__ == "__main__":
    unittest.main()
