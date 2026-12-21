from __future__ import annotations

import json
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import pytest

from monitoring.futures_log_publish import (
    FuturesLogPublishError,
    _expected_origin,
    build_futures_log_archive,
    publish_futures_logs_to_git,
)


def test_archive_contains_only_allowlisted_redacted_futures_logs(tmp_path, monkeypatch):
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
    (log_dir / "research.sqlite3").write_bytes(b"not a log")
    (tmp_path / "config").mkdir()
    (tmp_path / "config" / "settings.json").write_text(
        '{"private_key":"must-not-upload"}',
        encoding="utf-8",
    )
    monkeypatch.setenv("FINAM_TOKEN", "finam-secret-value")
    monkeypatch.setenv("GITHUB_TOKEN", "github-secret-token")

    result = build_futures_log_archive(
        tmp_path,
        created_at=datetime(2026, 12, 22, 10, 0, tzinfo=timezone.utc),
    )

    assert result["files_count"] == 2
    assert result["archive"] == "futures_diagnostics_20261222T100000000000Z.zip"
    with zipfile.ZipFile(result["path"]) as archive:
        names = set(archive.namelist())
        assert "manifest.json" in names
        assert "logs/futures/futures.log" in names
        assert "logs/futures/diagnostics.jsonl" in names
        assert not any("sqlite" in name.lower() for name in names)
        assert not any("settings" in name.lower() for name in names)
        contents = "\n".join(
            archive.read(name).decode("utf-8")
            for name in names if name.endswith((".log", ".jsonl"))
        )
        assert "finam-secret-value" not in contents
        assert "account-private-42" not in contents
        assert "abcdefghijklmnop" not in contents
        assert "/home/codespace/project" not in contents
        manifest = json.loads(archive.read("manifest.json"))
        assert manifest["branch"] == "futures"
        assert len(manifest["files"]) == 2


def test_archive_rejects_missing_log_directory(tmp_path):
    with pytest.raises(FuturesLogPublishError, match="FUTURES_LOG_DIRECTORY_MISSING"):
        build_futures_log_archive(tmp_path)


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


def test_git_log_publish_refuses_non_futures_branch_before_archive_creation(tmp_path, monkeypatch):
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
    log_file.write_text("latest complete line\n", encoding="utf-8")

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

