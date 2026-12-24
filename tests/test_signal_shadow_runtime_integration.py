from __future__ import annotations

import ast
from pathlib import Path
import unittest


class SignalShadowRuntimeIntegrationTests(unittest.TestCase):
    def test_main_shadow_logger_imports_its_deterministic_evaluator(self):
        source = Path(__file__).resolve().parents[1] / "main.py"
        tree = ast.parse(source.read_text(encoding="utf-8"))

        imported_names = {
            alias.asname or alias.name
            for node in tree.body
            if isinstance(node, ast.ImportFrom)
            and node.module == "strategy.signal_engine"
            for alias in node.names
        }
        shadow_logger = next(
            node for node in tree.body
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
            and node.name == "_log_scalping_shadow"
        )
        referenced_names = {
            node.id for node in ast.walk(shadow_logger)
            if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load)
        }

        self.assertIn("evaluate_stock_signal", referenced_names)
        self.assertIn(
            "evaluate_stock_signal",
            imported_names,
            "The shadow logger must bind the deterministic evaluator explicitly.",
        )


if __name__ == "__main__":
    unittest.main()
