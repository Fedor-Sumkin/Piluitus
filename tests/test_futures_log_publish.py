from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from monitoring.futures_log_publish import (
    FuturesLogPublishError,
    _expected_origin,
    build_futures_log_files,
    publish_futures_logs_to_git,
)


def _create_database(path: Path, table_name: str, value: str, *, wal: bool = False):
    connection = sqlite3.connect(path)
    if wal:
        connection.execute("PRAGMA journal_mode=WAL")
    connection.execute(f"CREATE TABLE {table_name}(value TEXT NOT NULL)")
    connection.execute(f"INSERT INTO {table_name}(value) VALUES (?)", (value,))
    connection.commit()
    return connection


def test_publish_files_include_redacted_logs_and_sqlite_snapshots(tmp_path, monkeypatch):
    log_dir = tmp_path / "logs" / "futures"
    log_dir.mkdir(parents=True)
    (log_dir / "futures.log").write_text(
        "connected access_token=finam-secret-value account_id=account-private-42\n"
        "Authorization: Bearer abcdefghijklmnop\n",
        encoding="utf-8",
    )
    (log_dir / "diagnostics.jsonl").write_text(
        '{"message":"FINAM_TOKEN=finam-secret-value","accountId":"account-private-42","path":"/home/codespace/project"}\n',
        encoding="utf-8",
    )
    research_path = log_dir / "research_000001.sqlite3"
    volume_path = log_dir / "volume_diagnostics.sqlite3"
    research_connection = _create_database(
        research_path, "research_events", "research-row", wal=True
    )
    volume_connection = _create_database(
        volume_path, "volume_rows", "volume-row", wal=True
    )
    _create_database(log_dir / "paper_state.sqlite3", "paper_state", "must-not-upload").close()
    _create_database(log_dir / "unrelated.sqlite3", "unrelated", "must-not-upload").close()
    monkeypatch.setenv("FINAM_TOKEN", "finam-secret-value")
    monkeypatch.setenv("GITHUB_TOKEN", "github-secret-token")

    result = build_futures_log_files(tmp_path)

    assert set(result["files"]) == {
        "futures.log",
        "diagnostics.jsonl",
        "research_000001.sqlite3",
        "volume_diagnostics.sqlite3",
    }
    assert result["files_count"] == 4
    assert result["total_bytes"] > 0

    text_logs = "\n".join(
        (tmp_path / "test-logs" / name).read_text(encoding="utf-8")
        for name in ("futures.log", "diagnostics.jsonl")
    )
    assert "finam-secret-value" not in text_logs
    assert "account-private-42" not in text_logs
    assert "abcdefghijklmnop" not in text_logs
    assert "/home/codespace/project" not in text_logs

    for filename, table, expected in (
        ("research_000001.sqlite3", "research_events", "research-row"),
        ("volume_diagnostics.sqlite3", "volume_rows", "volume-row"),
    ):
        snapshot = sqlite3.connect(tmp_path / "test-logs" / filename)
        try:
            assert snapshot.execute(f"SELECT value FROM {table}").fetchone()[0] == expected
            assert snapshot.execute("PRAGMA quick_check").fetchone()[0] == "ok"
        finally:
            snapshot.close()

    assert not (tmp_path / "test-logs" / "paper_state.sqlite3").exists()
    assert not (tmp_path / "test-logs" / "unrelated.sqlite3").exists()
    research_connection.close()
    volume_connection.close()


def test_publish_files_rejects_missing_diagnostic_sources(tmp_path):
    with pytest.raises(FuturesLogPublishError, match="NO_FUTURES_DIAGNOSTIC_FILES"):
        build_futures_log_files(tmp_path)


@pytest.mark.parametrize(
    "remote",
    [
        "https://github.com/Fedor-Sumkin/Piluitus.git",
        "https://github.com/Fedor-Sumkin/Piluitus",
        "git@github.com:Fedor-Sumkin/Piluitus.git",
        "ssh://git@github.com/Fedor-Sumkin/Piluitus.git",
    ],
)
def test_expected_origin_accepts_only_the_piluitus_github_repository(remote):
    assert _expected_origin(remote)


def test_expected_origin_rejects_other_repositories_and_hosts():
    assert not _expected_origin("https://github.com/other/repo.git")
    assert not _expected_origin("https://example.com/Fedor-Sumkin/Piluitus.git")


def test_git_log_publish_refuses_non_futures_branch_before_snapshot_creation(tmp_path, monkeypatch):
    import monitoring.futures_log_publish as module

    calls = []

    def fake_git(root, *arguments, timeout=30):
        calls.append(arguments)
        if arguments == ("rev-parse", "--show-toplevel"):
            return str(tmp_path)
        if arguments == ("branch", "--show-current"):
            return "main"
        raise AssertionError(f"unexpected git command: {arguments}")

    monkeypatch.setattr(module, "_git", fake_git)
    with pytest.raises(FuturesLogPublishError, match="GIT_BRANCH_NOT_FUTURES"):
        publish_futures_logs_to_git(tmp_path)
    assert (
        "fetch",
        "--quiet",
        "origin",
        "refs/heads/futures:refs/remotes/origin/futures",
    ) not in calls
    assert not (tmp_path / "test-logs").exists()


def test_log_snapshot_holds_operational_handler_lock_during_read(tmp_path, monkeypatch):
    import logging

    import monitoring.futures_log_publish as module

    log_dir = tmp_path / "logs" / "futures"
    log_dir.mkdir(parents=True)
    log_file = log_dir / "futures.log"
    log_file.write_bytes(b"latest complete line\n")

    class LockAwareHandler(logging.Handler):
        def __init__(self):
            super().__init__()
            self._piluitus_futures_handler = True
            self.baseFilename = str(log_file)
            self.lock_held = False
            self.flush_called = False

        def acquire(self):
            super().acquire()
            self.lock_held = True

        def release(self):
            self.lock_held = False
            super().release()

        def flush(self):
            assert self.lock_held
            self.flush_called = True

    handler = LockAwareHandler()
    root = logging.getLogger()
    root.addHandler(handler)
    original_read_bytes = Path.read_bytes

    def checked_read_bytes(path):
        if path == log_file:
            assert handler.lock_held
        return original_read_bytes(path)

    monkeypatch.setattr(Path, "read_bytes", checked_read_bytes)
    try:
        snapshots = module._snapshot_log_payloads(log_dir)
    finally:
        root.removeHandler(handler)

    assert handler.flush_called
    assert handler.lock_held is False
    assert len(snapshots) == 1
    assert snapshots[0][1] == b"latest complete line\n"



def test_unrelated_unstaged_changes_do_not_block_log_publish(tmp_path, monkeypatch):
    import monitoring.futures_log_publish as module

    calls = []

    def fake_git(root, *arguments, timeout=30):
        calls.append(arguments)
        if arguments == ("diff", "--cached", "--name-only"):
            return ""
        if arguments == (
            "status", "--porcelain", "--untracked-files=normal", "--", "test-logs"
        ):
            return ""
        raise AssertionError(f"unexpected git command: {arguments}")

    monkeypatch.setattr(module, "_git", fake_git)

    # Deletions or edits elsewhere in the working tree are intentionally ignored.
    module._validate_publish_worktree(tmp_path)

    assert ("diff", "--cached", "--name-only") in calls
    assert (
        "status", "--porcelain", "--untracked-files=normal", "--", "test-logs"
    ) in calls


def test_log_publish_refuses_pre_staged_user_changes(tmp_path, monkeypatch):
    import monitoring.futures_log_publish as module

    def fake_git(root, *arguments, timeout=30):
        if arguments == ("diff", "--cached", "--name-only"):
            return "README.md"
        raise AssertionError(f"unexpected git command: {arguments}")

    monkeypatch.setattr(module, "_git", fake_git)
    with pytest.raises(FuturesLogPublishError, match="GIT_INDEX_DIRTY"):
        module._validate_publish_worktree(tmp_path)


def test_log_publish_refuses_local_changes_inside_test_logs(tmp_path, monkeypatch):
    import monitoring.futures_log_publish as module

    def fake_git(root, *arguments, timeout=30):
        if arguments == ("diff", "--cached", "--name-only"):
            return ""
        if arguments == (
            "status", "--porcelain", "--untracked-files=normal", "--", "test-logs"
        ):
            return " D test-logs/operator-file.log"
        raise AssertionError(f"unexpected git command: {arguments}")

    monkeypatch.setattr(module, "_git", fake_git)
    with pytest.raises(FuturesLogPublishError, match="GIT_DIAGNOSTIC_DIRECTORY_DIRTY"):
        module._validate_publish_worktree(tmp_path)
