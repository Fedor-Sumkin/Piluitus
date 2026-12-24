from __future__ import annotations

import unittest
from unittest.mock import patch

from strategy.candidate_pipeline import validate_candidate_entry


class CandidatePipelineTests(unittest.TestCase):
    def test_non_directional_decision_is_not_applicable(self):
        result = validate_candidate_entry(
            "HOLD", "BUY", {}, paper_mode=True, require_strategy_quality=True
        )
        self.assertEqual(result, {
            "valid": True, "reason": "", "status": "NOT_APPLICABLE"
        })

    def test_opposite_direction_is_blocked_before_evidence_validation(self):
        with patch("strategy.candidate_pipeline.validate_entry_evidence") as guard:
            result = validate_candidate_entry(
                "SELL", "BUY", {}, paper_mode=True, require_strategy_quality=True
            )
        self.assertFalse(result["valid"])
        self.assertEqual(result["status"], "DIRECTION_MISMATCH")
        guard.assert_not_called()

    def test_queue_flow_conflict_blocks_before_entry_guard(self):
        conflict = lambda side, metrics: "fresh queue and trade flow conflict"
        with patch("strategy.candidate_pipeline.validate_entry_evidence") as guard:
            result = validate_candidate_entry(
                "BUY", "BUY", {"x": 1}, paper_mode=True,
                require_strategy_quality=False,
                queue_flow_conflict_reason=conflict,
            )
        self.assertFalse(result["valid"])
        self.assertEqual(result["status"], "QUEUE_FLOW_CONFLICT")
        self.assertEqual(result["reason"], "fresh queue and trade flow conflict")
        guard.assert_not_called()

    def test_queue_flow_checker_exception_fails_closed(self):
        def broken_checker(side, metrics):
            raise RuntimeError("internal detail")

        with patch("strategy.candidate_pipeline.validate_entry_evidence") as guard:
            result = validate_candidate_entry(
                "BUY", "BUY", {}, paper_mode=True,
                require_strategy_quality=True,
                queue_flow_conflict_reason=broken_checker,
            )
        self.assertEqual(result, {
            "valid": False,
            "reason": "QUEUE_FLOW_CHECK_ERROR",
            "status": "QUEUE_FLOW_CHECK_ERROR",
        })
        guard.assert_not_called()

    def test_malformed_queue_flow_result_fails_closed(self):
        for malformed in (False, 0, [], {}):
            with self.subTest(malformed=malformed):
                result = validate_candidate_entry(
                    "BUY", "BUY", {}, paper_mode=True,
                    require_strategy_quality=True,
                    queue_flow_conflict_reason=lambda side, metrics: malformed,
                )
                self.assertFalse(result["valid"])
                self.assertEqual(result["status"], "QUEUE_FLOW_CHECK_INVALID_RESULT")

    def test_existing_entry_guard_receives_unchanged_gate_settings(self):
        with patch(
            "strategy.candidate_pipeline.validate_entry_evidence",
            return_value=(False, "measured evidence rejected"),
        ) as guard:
            result = validate_candidate_entry(
                "BUY", "BUY", {"bid": 10.0}, paper_mode=True,
                require_strategy_quality=False,
            )
        guard.assert_called_once_with(
            "BUY", {"bid": 10.0}, paper_mode=True,
            require_strategy_quality=False,
        )
        self.assertFalse(result["valid"])
        self.assertEqual(result["status"], "EVIDENCE_BLOCKED")
        self.assertEqual(result["reason"], "measured evidence rejected")

    def test_entry_guard_exception_fails_closed(self):
        with patch(
            "strategy.candidate_pipeline.validate_entry_evidence",
            side_effect=RuntimeError("internal detail"),
        ):
            result = validate_candidate_entry(
                "BUY", "BUY", {}, paper_mode=False,
                require_strategy_quality=True,
            )
        self.assertEqual(result, {
            "valid": False,
            "reason": "ENTRY_EVIDENCE_CHECK_ERROR",
            "status": "ENTRY_EVIDENCE_CHECK_ERROR",
        })

    def test_malformed_entry_guard_result_fails_closed(self):
        for malformed in (
            None, False, (1, ""), (True, None), (True, "", "extra")
        ):
            with self.subTest(malformed=malformed):
                with patch(
                    "strategy.candidate_pipeline.validate_entry_evidence",
                    return_value=malformed,
                ):
                    result = validate_candidate_entry(
                        "BUY", "BUY", {}, paper_mode=True,
                        require_strategy_quality=True,
                    )
                self.assertFalse(result["valid"])
                self.assertEqual(
                    result["status"], "ENTRY_EVIDENCE_CHECK_INVALID_RESULT"
                )

    def test_valid_entry_guard_pass_may_have_empty_reason(self):
        with patch(
            "strategy.candidate_pipeline.validate_entry_evidence",
            return_value=(True, ""),
        ):
            result = validate_candidate_entry(
                "BUY", "BUY", {}, paper_mode=True,
                require_strategy_quality=True,
            )
        self.assertEqual(result, {"valid": True, "reason": "", "status": "PASS"})

    def test_missing_evidence_fails_closed_through_existing_guard(self):
        with patch(
            "strategy.candidate_pipeline.validate_entry_evidence",
            return_value=(False, "missing evidence"),
        ):
            result = validate_candidate_entry(
                "BUY", "BUY", None, paper_mode=False,
                require_strategy_quality=True,
            )
        self.assertFalse(result["valid"])
        self.assertEqual(result["reason"], "missing evidence")


if __name__ == "__main__":
    unittest.main()
