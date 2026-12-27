from __future__ import annotations

import json
import math
import unittest
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RULES_PATH = PROJECT_ROOT / "data" / "knowledge" / "ai_market_knowledge.json"  # Archived reference; never loaded by runtime.
SUPPORTED_OPERATORS = {"eq", "gt", "gte", "lt", "lte"}


class KnowledgeRulesetTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rules = json.loads(RULES_PATH.read_text(encoding="utf-8"))
        cls.by_id = {item["rule_id"]: item for item in cls.rules}

    def test_archived_reference_ruleset_contains_only_enabled_rules(self):
        self.assertTrue(self.rules)
        self.assertTrue(all(item.get("enabled") is True for item in self.rules))
        self.assertEqual(len(self.rules), 11)
        self.assertEqual(len(self.by_id), len(self.rules))

    def test_directional_rules_have_measurable_conditions(self):
        for rule_id, side in (
            ("BUY_TRADE_FLOW_MOMENTUM", "BUY"),
            ("SELL_TRADE_FLOW_MOMENTUM", "SELL"),
            ("BUY_M1_TREND_CONTINUATION", "BUY"),
            ("SELL_M1_TREND_CONTINUATION", "SELL"),
        ):
            rule = self.by_id[rule_id]
            self.assertEqual(rule["direction"], side)
            self.assertTrue(str(rule.get("rules") or "").strip())
            self.assertTrue(rule.get("conditions"))

    def test_every_condition_uses_supported_operator_and_finite_threshold(self):
        for rule in self.rules:
            conditions = rule.get("conditions")
            if rule.get("direction") == "RISK":
                continue
            self.assertIsInstance(conditions, list, rule["rule_id"])
            self.assertTrue(conditions, rule["rule_id"])
            for condition in conditions:
                self.assertTrue(str(condition.get("metric") or "").strip())
                self.assertIn(condition.get("op"), SUPPORTED_OPERATORS)
                value = condition.get("value")
                self.assertIsInstance(value, (int, float))
                self.assertTrue(math.isfinite(float(value)))


if __name__ == "__main__":
    unittest.main()
