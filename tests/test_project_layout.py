"""Smoke checks for the Futures-only application layout."""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_futures_entrypoints_and_single_page_console() -> None:
    main_source = (PROJECT_ROOT / "main.py").read_text(encoding="utf-8")
    assert "from futures_main import app" in main_source
    assert "screener" not in main_source.lower()
    assert "telegram" not in main_source.lower()
    assert (PROJECT_ROOT / "futures_main.py").is_file()
    assert (PROJECT_ROOT / "interface" / "templates" / "futures_console.html").is_file()
    templates = PROJECT_ROOT / "interface" / "templates"
    assert not (templates / "index.html").exists()
    assert not (templates / "maintenance.html").exists()
    assert not (templates / "futures.html").exists()


def test_legacy_equity_trading_and_ai_packages_are_absent() -> None:
    for package in ("strategy", "execution", "risk", "portfolio", "ai"):
        assert not (PROJECT_ROOT / package).exists()
    for module in (
        "candidate_recovery.py", "execution_layer.py", "pnl_exporter.py",
        "portfolio_metrics.py", "risk_limits.py", "risk_manager.py",
        "scalping_strategy.py", "screener.py", "screener_funnel.py",
        "shadow_outcomes.py", "signal_guard.py", "minute_bar_patterns.py",
        "ai_engine.py", "vllm_client.py", "knowledge_parser.py",
        "rag_prompt_utils.py", "news_parser.py",
    ):
        assert not (PROJECT_ROOT / module).exists()


def test_legacy_data_pipelines_are_absent_but_reference_sources_are_preserved() -> None:
    assert not (PROJECT_ROOT / "data" / "historical_ticks").exists()
    assert not (PROJECT_ROOT / "tools" / "data").exists()
    assert not (PROJECT_ROOT / "tools" / "knowledge").exists()
    assert not (PROJECT_ROOT / "tools" / "maintenance").exists()
    assert (PROJECT_ROOT / "data" / "knowledge" / "sources").is_dir()


def test_patch_implementations_and_legacy_launchers_exist() -> None:
    assert (PROJECT_ROOT / "tools" / "patches" / "install_local_patch.py").is_file()
    assert (PROJECT_ROOT / "tools" / "patches" / "rollback_local_patch.py").is_file()
    assert (PROJECT_ROOT / "install_local_patch.py").is_file()
    assert (PROJECT_ROOT / "rollback_local_patch.py").is_file()


def test_patch_launchers_show_help_from_outside_project(tmp_path: Path) -> None:
    launchers = (
        PROJECT_ROOT / "install_local_patch.py",
        PROJECT_ROOT / "rollback_local_patch.py",
        PROJECT_ROOT / "tools" / "patches" / "install_local_patch.py",
        PROJECT_ROOT / "tools" / "patches" / "rollback_local_patch.py",
    )
    for launcher in launchers:
        result = subprocess.run(
            [sys.executable, str(launcher), "--help"],
            cwd=tmp_path,
            capture_output=True,
            text=True,
            encoding="utf-8",
            timeout=20,
            check=False,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        assert "usage:" in result.stdout.lower()


def test_gitignore_covers_virtualenv_bytecode_and_runtime_logs() -> None:
    ignore = (PROJECT_ROOT / ".gitignore").read_text(encoding="utf-8")
    for pattern in (
        ".venv/", "**/__pycache__/", "*.py[cod]", "trading_logs/",
        "live_market_logs/", "*.log", "test-logs/piluitus_session_*.txt",
    ):
        assert pattern in ignore


def test_fallback_aof_path_is_anchored_to_project_root() -> None:
    db_source = (PROJECT_ROOT / "storage" / "db_manager.py").read_text(encoding="utf-8")
    assert 'AOF_FILE = str(PROJECT_ROOT / "piluitus_fallback_aof.jsonl")' in db_source
    assert "def __init__(self, aof_path: str = AOF_FILE)" in db_source


def test_new_knowledge_sources_keep_legacy_ignore_behavior() -> None:
    ignore = (PROJECT_ROOT / ".gitignore").read_text(encoding="utf-8")
    assert "/data/knowledge/sources/" in ignore


def test_futures_configuration_has_no_equity_or_vllm_runtime_surface():
    import json
    settings = json.loads((PROJECT_ROOT / "config" / "settings.json").read_text(encoding="utf-8"))
    assert settings["FUTURES_PAPER"]["enabled"] is True
    assert settings["FUTURES_MARKET_DATA"]["auto_start_paper"] is True
    assert settings["FUTURES_MARKET_DATA"]["auto_start_min_strategy_contracts"] == 1
    assert not any(key.startswith(("PILUITUS_AI_", "PILUITUS_PAPER_", "PILUITUS_M1_", "VLLM_")) for key in settings)
    source = (PROJECT_ROOT / "config.py").read_text(encoding="utf-8")
    for legacy_name in ("TICKERS_TO_TRADE", "LOT_SIZES", "RSS_FEEDS", "VLLM_ENDPOINT", "TRADE_DEPOSIT"):
        assert legacy_name not in source

def test_futures_runtime_does_not_import_dormant_telegram_or_legacy_redis_storage():
    code = (
        "import sys; "
        "import app.runtime; "
        "assert 'interface.tg_bot' not in sys.modules; "
        "assert 'interface.telegram_runtime' not in sys.modules; "
        "assert 'storage.db_manager' not in sys.modules; "
        "assert 'exchange.finam_market_stream' not in sys.modules"
    )
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_stock_strategy_and_seeded_equity_runtime_artifacts_are_absent():
    assert not (PROJECT_ROOT / "SCALPING_STRATEGY_V1.md").exists()
    assert not (PROJECT_ROOT / "piluitus_fallback_aof.jsonl").exists()
    assert not (PROJECT_ROOT / "trading_journal.json").exists()


def test_legacy_runtime_artifacts_are_git_ignored():
    ignore = (PROJECT_ROOT / ".gitignore").read_text(encoding="utf-8")
    assert "/piluitus_fallback_aof.jsonl" in ignore
    assert "/trading_journal.json" in ignore

