from pathlib import Path
import ast
import subprocess
import sys
import textwrap
import unittest


ROOT = Path(__file__).resolve().parents[1]


def _run_isolated_python(script: str) -> subprocess.CompletedProcess[str]:
    """Run import-smoke checks without sharing Windows console control events.

    On Windows, a console child can share the pytest runner's console.
    A console control event raised while importing the application can then
    interrupt pytest during subprocess pipe collection. CREATE_NO_WINDOW gives
    this test-only child no shared console; captured stdout/stderr remain usable.
    """
    creationflags = (
        subprocess.CREATE_NO_WINDOW if sys.platform == "win32" else 0
    )
    return subprocess.run(
        [sys.executable, "-c", script],
        cwd=ROOT,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        timeout=60,
        creationflags=creationflags,
    )


class NoOllamaDependencyTests(unittest.TestCase):
    def test_ollama_is_not_a_runtime_dependency(self):
        requirements = (ROOT / "requirements.txt").read_text(encoding="utf-8").lower()
        self.assertNotIn("ollama", requirements)
        self.assertNotIn("vllm", requirements)

    def test_llm_document_distiller_is_removed(self):
        self.assertFalse((ROOT / "tools" / "knowledge" / "rag_ai_distiller.py").exists())

    def test_trading_runtime_uses_deterministic_signal_engine_without_model_client(self):
        main_source = (ROOT / "main.py").read_text(encoding="utf-8")
        config_source = (ROOT / "config.py").read_text(encoding="utf-8")
        self.assertIn("from strategy.signal_runtime import build_signal_runtime_result", main_source)
        self.assertIn("from strategy.signal_engine import evaluate_stock_signal", main_source)
        self.assertIn("from monitoring.dashboard_verdicts import", main_source)
        self.assertNotIn("MarketNewsParser", main_source)
        self.assertNotIn("market.news_parser", main_source)
        self.assertNotIn("from ai.", main_source)
        self.assertNotIn("AIEngine", main_source)
        self.assertNotIn("VLLM", main_source.upper())
        self.assertNotIn("VLLM", config_source.upper())
        self.assertNotIn("ollama", main_source.lower())
        self.assertNotIn("vllm", main_source.lower())
        env_example = (ROOT / ".env.example").read_text(encoding="utf-8")
        self.assertNotIn("VLLM", env_example.upper())

    def test_telegram_status_does_not_claim_a_local_model_is_running(self):
        source = (ROOT / "interface" / "tg_bot.py").read_text(encoding="utf-8")
        status_start = source.index("async def get_service_statuses")
        status_end = source.index("# --- СТАРТОВАЯ КОМАНДА ---", status_start)
        status_source = source[status_start:status_end]
        self.assertIn('"signal_engine":', status_source)
        self.assertIn("детерминированный", status_source)
        self.assertNotIn("DeepSeek-R1", source)
        self.assertNotIn("vLLM", status_source)
        self.assertIn("async def send_signal_to_tg", source)
        self.assertIn("send_ai_signal_to_tg = send_signal_to_tg", source)
        self.assertNotIn("status['ai_engine']", source)


    def test_production_modules_do_not_import_external_model_runtimes(self):
        forbidden = {"vllm", "ollama"}
        source_roots = [
            ROOT,
            ROOT / "ai",
            ROOT / "exchange",
            ROOT / "execution",
            ROOT / "interface",
            ROOT / "monitoring",
            ROOT / "portfolio",
            ROOT / "risk",
            ROOT / "storage",
            ROOT / "strategy",
            ROOT / "tools",
        ]
        python_files = set()
        for source_root in source_roots:
            if source_root == ROOT:
                python_files.update(
                    path for path in source_root.glob("*.py")
                    if path.is_file()
                )
            elif source_root.exists():
                python_files.update(source_root.rglob("*.py"))

        for path in sorted(python_files):
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                imported = []
                if isinstance(node, ast.Import):
                    imported.extend(alias.name for alias in node.names)
                elif isinstance(node, ast.ImportFrom) and node.module:
                    imported.append(node.module)
                elif isinstance(node, ast.Call):
                    function = node.func
                    is_dynamic_import = (
                        isinstance(function, ast.Name) and function.id == "__import__"
                    ) or (
                        isinstance(function, ast.Attribute)
                        and function.attr == "import_module"
                    )
                    if is_dynamic_import and node.args and isinstance(node.args[0], ast.Constant):
                        if isinstance(node.args[0].value, str):
                            imported.append(node.args[0].value)

                for module_name in imported:
                    self.assertNotIn(
                        module_name.split(".", 1)[0].lower(),
                        forbidden,
                        f"{path.relative_to(ROOT)} imports external model runtime {module_name}",
                    )

    def test_main_imports_without_vllm_or_ollama_or_model_server(self):
        script = textwrap.dedent(
            """
            import importlib.abc
            import sys

            FORBIDDEN = {"vllm", "ollama"}

            class ModelRuntimeImportBlocker(importlib.abc.MetaPathFinder):
                def find_spec(self, fullname, path=None, target=None):
                    if fullname.partition(".")[0].lower() in FORBIDDEN:
                        raise AssertionError(
                            f"Trading runtime attempted to import {fullname}"
                        )
                    return None

            sys.meta_path.insert(0, ModelRuntimeImportBlocker())

            import main
            from strategy.signal_runtime import build_signal_runtime_result
            from strategy.signal_engine import evaluate_stock_signal

            assert main.app is not None
            assert callable(build_signal_runtime_result)
            assert callable(evaluate_stock_signal)
            assert not any(
                module.partition(".")[0].lower() in FORBIDDEN
                for module in sys.modules
            )
            """
        )
        result = _run_isolated_python(script)
        self.assertEqual(
            result.returncode,
            0,
            msg=f"Runtime import failed without model server:\\n{result.stdout}\\n{result.stderr}",
        )

    def test_removed_news_parser_has_no_runtime_or_legacy_import_paths(self):
        main_source = (ROOT / "main.py").read_text(encoding="utf-8")
        self.assertNotIn("MarketNewsParser", main_source)
        self.assertNotIn("market.news_parser", main_source)
        self.assertFalse((ROOT / "market" / "news_parser.py").exists())
        self.assertFalse((ROOT / "ai" / "news_parser.py").exists())
        self.assertFalse((ROOT / "news_parser.py").exists())

    def test_runtime_uses_domain_modules_and_legacy_dashboard_paths_are_aliases(self):
        script = textwrap.dedent(
            """
            import importlib

            canonical_dashboard = importlib.import_module("monitoring.dashboard_verdicts")
            legacy_dashboard = importlib.import_module("ai.dashboard_verdicts")
            root_dashboard = importlib.import_module("dashboard_verdicts")
            assert canonical_dashboard is legacy_dashboard is root_dashboard

            import main
            assert main.build_verdict_explanation is canonical_dashboard.build_verdict_explanation
            """
        )
        result = _run_isolated_python(script)
        self.assertEqual(
            result.returncode,
            0,
            msg=f"Runtime namespace compatibility failed:\\n{result.stdout}\\n{result.stderr}",
        )

    def test_dashboard_explanations_use_signal_engine_terminology(self):
        from monitoring.dashboard_verdicts import build_verdict_explanation

        tactic, critic = build_verdict_explanation("HOLD", "BUY", {})
        self.assertIn("Signal Engine", tactic)
        self.assertNotIn("ИИ", tactic)
        self.assertNotIn("Модель", critic)


if __name__ == "__main__":
    unittest.main()
