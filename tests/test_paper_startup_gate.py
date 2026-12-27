from __future__ import annotations

import unittest
from types import SimpleNamespace

from strategy.paper_startup_gate import apply_paper_startup_integrity_gate


class PaperStartupIntegrityGateTests(unittest.TestCase):
    def test_clean_startup_does_not_create_maintenance_lock(self):
        engine = SimpleNamespace(_maintenance_active=False, _maintenance_reason="")
        result = apply_paper_startup_integrity_gate(engine, [])
        self.assertEqual(result, {"ready": True, "reasons": []})
        self.assertFalse(engine._maintenance_active)
        self.assertEqual(engine._maintenance_reason, "")

    def test_integrity_failure_latches_maintenance_lock(self):
        engine = SimpleNamespace(_maintenance_active=False, _maintenance_reason="")
        result = apply_paper_startup_integrity_gate(
            engine,
            ["Не удалось прочитать полный PAPER-журнал."],
        )
        self.assertFalse(result["ready"])
        self.assertEqual(len(result["reasons"]), 1)
        self.assertTrue(engine._maintenance_active)
        self.assertIn("PAPER-журнал", engine._maintenance_reason)

    def test_duplicate_failure_reasons_are_reported_once(self):
        engine = SimpleNamespace(_maintenance_active=False, _maintenance_reason="")
        result = apply_paper_startup_integrity_gate(
            engine,
            ["archive invalid", "archive invalid", "", None],
        )
        self.assertEqual(result["reasons"], ["archive invalid"])
        self.assertFalse(result["ready"])

    def test_existing_maintenance_lock_is_never_cleared(self):
        engine = SimpleNamespace(
            _maintenance_active=True,
            _maintenance_reason="Manual review required",
        )
        result = apply_paper_startup_integrity_gate(engine, [])
        self.assertFalse(result["ready"])
        self.assertTrue(engine._maintenance_active)
        self.assertIn("Manual review required", result["reasons"][0])
        self.assertIn("Manual review required", engine._maintenance_reason)

    def test_multiple_failures_are_preserved_in_diagnostic_reason(self):
        engine = SimpleNamespace(_maintenance_active=False, _maintenance_reason="")
        result = apply_paper_startup_integrity_gate(
            engine,
            ["database unavailable", "archive requires review"],
        )
        self.assertEqual(
            result["reasons"],
            ["database unavailable", "archive requires review"],
        )
        self.assertIn("database unavailable", engine._maintenance_reason)
        self.assertIn("archive requires review", engine._maintenance_reason)


if __name__ == "__main__":
    unittest.main()
