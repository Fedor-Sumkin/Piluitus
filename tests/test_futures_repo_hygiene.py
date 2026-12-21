"""Repository hygiene checks for runtime-only Futures artifacts."""
from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
_CURATED_TEST_LOG_FILES = (
    re.compile(r"^(?:futures(?:_part\d+)?\.log|diagnostics(?:_part\d+)?\.jsonl)$"),
    re.compile(r"^research(?:_\d{6})?\.sqlite3$"),
    re.compile(r"^volume_diagnostics\.sqlite3$"),
)


def _is_curated_temporary_diagnostic(path: str) -> bool:
    """Only the explicit temporary diagnostic allowlist may live in test-logs."""
    normalized = str(path).replace("\\", "/")
    if not normalized.startswith("test-logs/"):
        return False
    relative = normalized.removeprefix("test-logs/")
    if "/" in relative:
        return False
    return any(pattern.fullmatch(relative) for pattern in _CURATED_TEST_LOG_FILES)


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("test-logs/futures.log", True),
        ("test-logs/diagnostics.jsonl", True),
        ("test-logs/futures_part02.log", True),
        ("test-logs/diagnostics_part12.jsonl", True),
        ("test-logs/research_000001.sqlite3", True),
        ("test-logs/research.sqlite3", True),
        ("test-logs/volume_diagnostics.sqlite3", True),
        ("test-logs/paper_state.sqlite3", False),
        ("test-logs/unrelated.sqlite3", False),
        ("test-logs/nested/futures.log", False),
        ("logs/futures/futures.log", False),
        ("data/futures/paper_state.sqlite3", False),
        ("test-logs/archive.zip", False),
    ],
)
def test_curated_diagnostic_allowlist_is_narrow(path: str, expected: bool) -> None:
    assert _is_curated_temporary_diagnostic(path) is expected


def test_runtime_logs_and_databases_are_not_tracked_outside_curated_test_logs() -> None:
    """Only allowlisted temporary diagnostics may be tracked under test-logs/."""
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
        if normalized.startswith("logs/") and name != ".gitkeep":
            forbidden.append(path)
        elif normalized.startswith("test-logs/") and name != ".gitkeep":
            if not _is_curated_temporary_diagnostic(normalized):
                forbidden.append(path)
        elif name.endswith((
            ".log", ".jsonl", ".sqlite", ".sqlite3", ".sqlite-wal",
            ".sqlite-shm", ".sqlite-journal", ".sqlite3-wal",
            ".sqlite3-shm", ".sqlite3-journal", ".db", ".db-wal",
            ".db-shm", ".db-journal",
        )):
            forbidden.append(path)

    assert not forbidden, (
        "Runtime logs/databases must remain local except for the exact "
        "temporary diagnostic allowlist under test-logs/. "
        f"Unexpected tracked artifacts: {forbidden}"
    )
