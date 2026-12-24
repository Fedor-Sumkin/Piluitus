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
                self.assertEqual(result["signal"], "HOLD")
                self.assertEqual(result["signal_status"], "SHADOW_BLOCKED")
                self.assertIn("INVALID_SIGNAL_SCORE", result["signal_block_reasons"])
                self.assertEqual(result["authorization"], "SHADOW_ONLY")
                self.assertFalse(result["execution_authorized"])

    def test_score_below_declared_floor_cannot_be_exported_as_eligible(self):
        with patch(
            "strategy.signal_engine.evaluate_scalping_candidate",
            return_value={
                "strategy_eligible": True,
                "strategy_score": 79.0,
                "strategy_score_min": 80.0,
            },
        ):
            result = evaluate_stock_signal("BUY", {})
        self.assertEqual(result["signal"], "HOLD")
        self.assertIn("strategy_score_below_minimum", result["signal_block_reasons"])

    def test_non_boolean_eligibility_does_not_authorize_direction(self):
        with patch(
            "strategy.signal_engine.evaluate_scalping_candidate",
            return_value={
                "strategy_eligible": "true",
                "strategy_score": 100.0,
                "strategy_score_min": 80.0,
            },
        ):
            result = evaluate_stock_signal("BUY", {})
        self.assertEqual(result["signal"], "HOLD")
        self.assertFalse(result["execution_authorized"])

    def test_string_block_is_one_reason_not_character_sequence(self):
        with patch(
            "strategy.signal_engine.evaluate_scalping_candidate",
            return_value={
                "strategy_eligible": False,
                "strategy_score": 10.0,
                "strategy_score_min": 80.0,
                "strategy_hard_blocks": "STALE_QUOTES",
            },
        ):
            result = evaluate_stock_signal("BUY", {})
        self.assertEqual(result["signal_block_reasons"], ["STALE_QUOTES"])

    def test_invalid_evaluator_result_fails_closed_with_stable_contract(self):
        with patch(
            "strategy.signal_engine.evaluate_scalping_candidate",
            return_value=None,
        ):
            result = evaluate_stock_signal("BUY", {})
        self.assertEqual(result["signal"], "HOLD")
        self.assertIn("INVALID_SIGNAL_EVALUATION_RESULT", result["signal_block_reasons"])
        self.assertEqual(result["authorization"], "SHADOW_ONLY")
        self.assertFalse(result["execution_authorized"])
        self.assertIn("strategy_score_min", result)

    def test_evaluator_exception_fails_closed(self):
        with patch(
            "strategy.signal_engine.evaluate_scalping_candidate",
            side_effect=RuntimeError("internal detail"),
        ):
            result = evaluate_stock_signal("SELL", {})
        self.assertEqual(result["signal"], "HOLD")
        self.assertIn("SIGNAL_EVALUATION_ERROR", result["signal_block_reasons"])
        self.assertFalse(result["execution_authorized"])

    def test_all_hard_block_sources_are_merged_and_prevent_eligibility(self):
        with patch(
            "strategy.signal_engine.evaluate_scalping_candidate",
            return_value={
                "strategy_eligible": True,
                "strategy_score": 100.0,
                "strategy_score_min": 80.0,
                "strategy_hard_blocks": ["STALE_BOOK"],
                "hard_blocks": ["RISK_GUARD", "STALE_BOOK"],
            },
        ):
            result = evaluate_stock_signal("BUY", {})
        self.assertEqual(result["signal"], "HOLD")
        self.assertFalse(result["strategy_eligible"])
        self.assertEqual(
            result["signal_block_reasons"],
            ["STALE_BOOK", "RISK_GUARD", "SIGNAL_RESULT_CONTRACT_CONFLICT"],
        )

    def test_legacy_hard_block_cannot_be_hidden_by_empty_strategy_block_list(self):
        with patch(
            "strategy.signal_engine.evaluate_scalping_candidate",
            return_value={
                "strategy_eligible": True,
                "strategy_score": 100.0,
                "strategy_score_min": 80.0,
                "strategy_hard_blocks": [],
                "hard_blocks": ["ENTRY_GUARD"],
            },
        ):
            result = evaluate_stock_signal("BUY", {})
        self.assertEqual(result["signal"], "HOLD")
        self.assertIn("ENTRY_GUARD", result["strategy_hard_blocks"])

    def test_successful_evaluation_keeps_both_block_lists_empty(self):
        with patch(
            "strategy.signal_engine.evaluate_scalping_candidate",
            return_value={
                "strategy_eligible": True,
                "strategy_score": 100.0,
                "strategy_score_min": 80.0,
                "strategy_hard_blocks": [],
                "hard_blocks": [],
            },
        ):
            result = evaluate_stock_signal("SELL", {})
        self.assertEqual(result["signal"], "SELL")
        self.assertTrue(result["strategy_eligible"])
        self.assertEqual(result["strategy_hard_blocks"], [])
        self.assertEqual(result["signal_block_reasons"], [])
        self.assertFalse(result["execution_authorized"])


if __name__ == "__main__":
    unittest.main()
