import math
import unittest

from strategy.rules_engine import as_finite_float, conditions_match, matching_rules


class DeterministicRulesEngineTests(unittest.TestCase):
    def test_numeric_operators(self):
        evidence = {"x": 10}
        for operator, value, expected in (
            ("gt", 9, True), ("gte", 10, True), ("lt", 11, True),
            ("lte", 10, True), ("eq", 10, True), ("gt", 10, False),
        ):
            with self.subTest(operator=operator, value=value):
                self.assertEqual(
                    conditions_match([{"metric": "x", "op": operator, "value": value}], evidence),
                    expected,
                )

    def test_invalid_or_missing_evidence_fails_closed(self):
        for value in (None, True, "bad", math.inf, math.nan, [], {}):
            with self.subTest(value=value):
                self.assertIsNone(as_finite_float(value))
                self.assertFalse(
                    conditions_match([{"metric": "x", "op": "gte", "value": 1}], {"x": value})
                )
        self.assertFalse(conditions_match([], {"x": 2}))
        self.assertFalse(conditions_match([{"metric": "missing", "op": "gt", "value": 0}], {}))
        self.assertFalse(conditions_match([{"metric": "x", "op": "approx", "value": 1}], {"x": 1}))

    def test_all_conditions_must_match(self):
        conditions = [
            {"metric": "price_change_pct", "op": "gt", "value": 0},
            {"metric": "volume_spike", "op": "gte", "value": 1.5},
        ]
        self.assertTrue(conditions_match(conditions, {"price_change_pct": 0.1, "volume_spike": 2}))
        self.assertFalse(conditions_match(conditions, {"price_change_pct": 0.1, "volume_spike": 1}))

    def test_matching_rules_requires_enabled_unique_structured_rules(self):
        rules = [
            {"category": "ScalpingRules", "rule_id": "BUY_1", "enabled": True,
             "conditions": [{"metric": "x", "op": "gte", "value": 1}]},
            {"category": "ScalpingRules", "rule_id": "BUY_1", "enabled": True,
             "conditions": [{"metric": "x", "op": "gte", "value": 1}]},
            {"category": "ScalpingRules", "rule_id": "BUY_2", "enabled": False,
             "conditions": [{"metric": "x", "op": "gte", "value": 1}]},
            {"category": "Reference", "rule_id": "REF", "enabled": True,
             "conditions": [{"metric": "x", "op": "gte", "value": 1}]},
        ]
        self.assertEqual([r["rule_id"] for r in matching_rules(rules, {"x": 1})], ["BUY_1"])


if __name__ == "__main__":
    unittest.main()
