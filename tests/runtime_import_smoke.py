"""Standalone CI smoke check for importing the trading application.

Run this as its own workflow process, not as a nested subprocess launched from
pytest. The latter is unreliable on Windows hosted runners for console/pipe
process handling.
"""
from __future__ import annotations

import importlib.abc
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

FORBIDDEN_MODEL_RUNTIMES = {"vllm", "ollama"}


class ModelRuntimeImportBlocker(importlib.abc.MetaPathFinder):
    """Fail immediately if importing the stock runtime reaches a removed model runtime."""

    def find_spec(self, fullname, path=None, target=None):
        root_name = fullname.partition(".")[0].lower()
        if root_name in FORBIDDEN_MODEL_RUNTIMES:
            raise AssertionError(
                f"Trading runtime attempted to import removed dependency: {fullname}"
            )
        return None


def main() -> None:
    blocker = ModelRuntimeImportBlocker()
    sys.meta_path.insert(0, blocker)
    try:
        import main as application
        from strategy.signal_runtime import build_signal_runtime_result
        from strategy.signal_engine import evaluate_stock_signal

        assert application.app is not None
        assert callable(application.app)
        assert callable(build_signal_runtime_result)
        assert callable(evaluate_stock_signal)
        assert not any(
            module.partition(".")[0].lower() in FORBIDDEN_MODEL_RUNTIMES
            for module in sys.modules
        )
    finally:
        sys.meta_path.remove(blocker)

    print("PILUITUS application import smoke check passed (no vLLM/Ollama runtime).")


if __name__ == "__main__":
    main()
