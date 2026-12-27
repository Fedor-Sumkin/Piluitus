from pathlib import Path
import ast
import importlib
import unittest


ROOT = Path(__file__).resolve().parents[1]



class NoOllamaDependencyTests(unittest.TestCase):
    def test_ollama_is_not_a_runtime_dependency(self):
        requirements = (ROOT / "requirements.txt").read_text(encoding="utf-8").lower()
        self.assertNotIn("ollama", requirements)
        self.assertNotIn("vllm", requirements)

    def test_retired_document_distiller_is_not_present(self):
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

    def test_main_import_smoke_is_run_as_a_dedicated_ci_step(self):
        workflow = (ROOT / ".github" / "workflows" / "tests.yml").read_text(encoding="utf-8")
        self.assertIn("python tests/runtime_import_smoke.py", workflow)

    def test_telegram_status_and_storage_do_not_require_news_or_rag(self):
        telegram_source = (ROOT / "interface" / "tg_bot.py").read_text(encoding="utf-8")
        storage_source = (ROOT / "storage" / "db_manager.py").read_text(encoding="utf-8")

        self.assertNotIn("MarketNewsParser", telegram_source)
        self.assertNotIn("news_parser", telegram_source)
        self.assertNotIn("load_rag_rules", telegram_source)
        self.assertNotIn("save_rag_rules", storage_source)
        self.assertNotIn("load_rag_rules", storage_source)

    def test_candidate_prechecks_are_not_tied_to_a_model_runtime(self):
        guard_source = (ROOT / "strategy" / "signal_guard.py").read_text(encoding="utf-8")
        settings_source = (ROOT / "settings.toml").read_text(encoding="utf-8")
        main_source = (ROOT / "main.py").read_text(encoding="utf-8")

        self.assertIn("pre_signal_evaluation", guard_source)
        self.assertNotIn("pre_llm_evaluation", guard_source)
        self.assertNotIn("PRE_LLM", settings_source)
        self.assertNotIn("pre_llm_evaluation", main_source)
        self.assertIn("PRE_SIGNAL_ANALYSIS_MAX_COST_TO_ATR_RATIO", settings_source)
        self.assertIn("PRE_SIGNAL_ANALYSIS_MAX_SPREAD_TO_ATR_RATIO", settings_source)


    def test_terminal_status_has_no_vllm_latency_dependency(self):
        source = (ROOT / "monitoring" / "terminal_status.py").read_text(encoding="utf-8")
        self.assertNotIn("vLLM", source)
        self.assertNotIn("update_latency", source)
        self.assertNotIn("[vLLM RAW LATENCY]", source)


    def test_removed_news_parser_has_no_runtime_or_legacy_import_paths(self):
        main_source = (ROOT / "main.py").read_text(encoding="utf-8")
        self.assertNotIn("MarketNewsParser", main_source)
        self.assertNotIn("market.news_parser", main_source)
        self.assertFalse((ROOT / "market" / "news_parser.py").exists())
        self.assertFalse((ROOT / "ai" / "news_parser.py").exists())
        self.assertFalse((ROOT / "news_parser.py").exists())

    def test_runtime_uses_domain_modules_and_legacy_dashboard_paths_are_aliases(self):
        canonical_dashboard = importlib.import_module("monitoring.dashboard_verdicts")
        legacy_dashboard = importlib.import_module("ai.dashboard_verdicts")
        root_dashboard = importlib.import_module("dashboard_verdicts")
        self.assertIs(canonical_dashboard, legacy_dashboard)
        self.assertIs(canonical_dashboard, root_dashboard)
        self.assertTrue(callable(canonical_dashboard.build_verdict_explanation))

    def test_dashboard_explanations_use_signal_engine_terminology(self):
        from monitoring.dashboard_verdicts import build_verdict_explanation

        tactic, critic = build_verdict_explanation("HOLD", "BUY", {})
        self.assertIn("Signal Engine", tactic)
        self.assertNotIn("ИИ", tactic)
        self.assertNotIn("Модель", critic)


if __name__ == "__main__":
    unittest.main()
