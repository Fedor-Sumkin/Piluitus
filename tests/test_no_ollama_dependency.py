from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]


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
        self.assertNotIn("AIEngine", main_source)
        self.assertNotIn("VLLM", main_source.upper())
        self.assertNotIn("VLLM", config_source.upper())
        self.assertNotIn("ollama", main_source.lower())
        self.assertNotIn("vllm", main_source.lower())

    def test_telegram_status_does_not_claim_a_local_model_is_running(self):
        source = (ROOT / "interface" / "tg_bot.py").read_text(encoding="utf-8")
        status_start = source.index("async def get_service_statuses")
        status_end = source.index("# --- СТАРТОВАЯ КОМАНДА ---", status_start)
        status_source = source[status_start:status_end]
        self.assertIn('"signal_engine":', status_source)
        self.assertIn("детерминированный", status_source)
        self.assertNotIn("DeepSeek-R1", status_source)
        self.assertNotIn("vLLM", status_source)
        self.assertNotIn("status['ai_engine']", source)


if __name__ == "__main__":
    unittest.main()
