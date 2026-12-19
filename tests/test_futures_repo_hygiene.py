"""Repository hygiene checks for runtime-only Futures artifacts."""
from __future__ import annotations

import subprocess
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_runtime_logs_and_databases_are_not_tracked() -> None:
    """Runtime output belongs in ignored local folders, never in Git history."""
    try:
        result = subprocess.run(
            ["git", "ls-files", "-z"],
            cwd=PROJECT_ROOT,
            capture_output=True,
            check=False,
            timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired):
        pytest.skip("Git metadata is unavailable in this source archive")

    if result.returncode:
        pytest.skip("Git metadata is unavailable in this source archive")

    tracked = [
        item.decode("utf-8", errors="replace")
        for item in result.stdout.split(bytes([0]))
        if item
    ]
    forbidden = []
    for path in tracked:
        normalized = path.replace("\\", "/")
        name = normalized.rsplit("/", 1)[-1].lower()
        if normalized.startswith(("logs/", "test-logs/")) and name != ".gitkeep":
            forbidden.append(path)
        elif name.endswith((".log", ".jsonl", ".sqlite", ".sqlite3", ".sqlite-wal", ".sqlite-shm", ".sqlite-journal", ".sqlite3-wal", ".sqlite3-shm", ".sqlite3-journal", ".db", ".db-wal", ".db-shm", ".db-journal")):
            forbidden.append(path)

    assert not forbidden, (
        "Runtime logs/databases must not be committed; keep only .gitkeep "
        f"placeholders in runtime log folders. Tracked artifacts: {forbidden}"
    )
