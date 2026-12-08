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


def test_legacy_equity_trading_packages_are_absent() -> None:
    for package in ("strategy", "execution", "risk", "portfolio"):
        assert not (PROJECT_ROOT / package).exists()
    for module in (
        "candidate_recovery.py", "execution_layer.py", "pnl_exporter.py",
        "portfolio_metrics.py", "risk_limits.py", "risk_manager.py",
        "scalping_strategy.py", "screener.py", "screener_funnel.py",
        "shadow_outcomes.py", "signal_guard.py", "minute_bar_patterns.py",
    ):
        assert not (PROJECT_ROOT / module).exists()


def test_equity_historical_ticks_are_not_part_of_futures_branch() -> None:
    assert not (PROJECT_ROOT / "data" / "historical_ticks").exists()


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


def test_legacy_clean_rag_command_is_disabled_without_touching_runtime_knowledge(tmp_path: Path) -> None:
    knowledge_path = PROJECT_ROOT / "data" / "knowledge" / "ai_market_knowledge.json"
    before = knowledge_path.read_bytes()
    result = subprocess.run(
        [sys.executable, str(PROJECT_ROOT / "clean_rag.py")],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=20,
        check=False,
    )
    assert result.returncode == 2
    assert "DISABLED:" in result.stdout
    assert knowledge_path.read_bytes() == before


def test_fallback_aof_path_is_anchored_to_project_root() -> None:
    db_source = (PROJECT_ROOT / "storage" / "db_manager.py").read_text(encoding="utf-8")
    assert 'AOF_FILE = str(PROJECT_ROOT / "piluitus_fallback_aof.jsonl")' in db_source
    assert "def __init__(self, aof_path: str = AOF_FILE)" in db_source


def test_new_knowledge_sources_keep_legacy_ignore_behavior() -> None:
    ignore = (PROJECT_ROOT / ".gitignore").read_text(encoding="utf-8")
    assert "/data/knowledge/sources/" in ignore
