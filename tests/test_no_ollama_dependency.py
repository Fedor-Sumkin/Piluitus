from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]


class NoOllamaDependencyTests(unittest.TestCase):
    def test_ollama_is_not_a_runtime_dependency(self):
        requirements = (ROOT / "requirements.txt").read_text(encoding="utf-8").lower()
        self.assertNotIn("ollama", requirements)

    def test_llm_document_distiller_is_removed(self):
        self.assertFalse((ROOT / "tools" / "knowledge" / "rag_ai_distiller.py").exists())


if __name__ == "__main__":
    unittest.main()
