import os
import unittest
from unittest.mock import patch

from config import Settings, _resolve_trade_deposit
from execution_layer import BaseExecutionEngine


class TradeDepositConfigTests(unittest.TestCase):
    def test_paper_stock_commission_uses_configured_finam_turnover_tariff(self):
        self.assertAlmostEqual(Settings.PAPER_COMMISSION_PCT, 0.01)

    def test_canonical_and_legacy_values_must_match_when_both_are_set(self):
        with self.assertRaisesRegex(ValueError, "Конфликт стартового капитала"):
            _resolve_trade_deposit("40000", "50000")

    def test_canonical_value_is_used(self):
        self.assertEqual(_resolve_trade_deposit("40000", None), (40000.0, "TRADE_DEPOSIT"))

    def test_legacy_value_remains_supported(self):
        self.assertEqual(
            _resolve_trade_deposit(None, "40000"),
            (40000.0, "TRADING_DEPOSIT (legacy)"),
        )

    def test_malformed_canonical_capital_reports_environment_variable(self):
        with self.assertRaisesRegex(ValueError, "TRADE_DEPOSIT=.+без букв"):
            _resolve_trade_deposit("40000ы", None)

    def test_malformed_legacy_capital_reports_environment_variable(self):
        with self.assertRaisesRegex(ValueError, "TRADING_DEPOSIT=.+без букв"):
            _resolve_trade_deposit(None, "40000руб")

    def test_non_positive_or_non_finite_start_capital_is_rejected(self):
        for invalid in ("0", "-100", "nan", "inf", "-inf"):
            with self.subTest(invalid=invalid):
                with self.assertRaisesRegex(ValueError, "стартовый капитал"):
                    _resolve_trade_deposit(invalid, None)

    def test_default_capital_is_40000(self):
        self.assertEqual(_resolve_trade_deposit(None, None), (40000.0, "default"))
        self.assertEqual(_resolve_trade_deposit("", ""), (40000.0, "default"))

    def test_invalid_execution_capital_falls_back_to_canonical_40000(self):
        with patch("execution.execution_layer.Settings.TRADE_DEPOSIT", 40000.0):
            for invalid in ("not-a-number", float("nan"), float("inf")):
                with self.subTest(invalid=invalid):
                    engine = BaseExecutionEngine(initial_capital=invalid)
                    self.assertEqual(engine.initial_capital, 40000.0)

    def test_risk_manager_default_deposit_is_40000(self):
        from risk_manager import RiskManager

        manager = RiskManager()
        self.assertEqual(manager.initial_deposit, 40000.0)
        self.assertEqual(manager.current_equity, 40000.0)
        self.assertEqual(manager.free_margin, 40000.0)

    def test_execution_fallback_uses_canonical_setting_not_legacy_environment(self):
        with patch("execution.execution_layer.Settings.TRADE_DEPOSIT", 40000.0):
            with patch.dict(os.environ, {"TRADING_DEPOSIT": "40000"}):
                engine = BaseExecutionEngine()
        self.assertEqual(engine.initial_capital, 40000.0)


if __name__ == "__main__":
    unittest.main()
