"""Read-only watchdog contract tests."""
from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path

from guardian.models import ProcessObservation, ProcessState
from guardian.state_store import GuardianStateStore
from guardian.watchdog import run_watch_cycle


def _write_snapshot(path: Path, pid: int, *, age_seconds: int = 0) -> None:
    from datetime import timedelta
    written = datetime.now(timezone.utc) - timedelta(seconds=age_seconds)
    path.write_text(json.dumps({
        "schema_version": 1,
        "written_at_utc": written.isoformat(),
        "process": {"pid": pid},
        "trading": {"mode": "PAPER"},
    }), encoding="utf-8")


def test_watchdog_records_healthy_process_without_control(tmp_path: Path) -> None:
    telemetry = tmp_path / "telemetry.json"
    _write_snapshot(telemetry, os.getpid())
    store = GuardianStateStore(tmp_path / "guardian.sqlite3")

    result = run_watch_cycle(telemetry, store)
    assert result["state"] == "observing"
    assert result["pid"] == os.getpid()
    assert store.list_events()[0]["event_type"] == "watchdog.healthy"


def test_watchdog_fails_closed_for_stale_heartbeat(tmp_path: Path) -> None:
    telemetry = tmp_path / "telemetry.json"
    _write_snapshot(telemetry, os.getpid(), age_seconds=60)
    store = GuardianStateStore(tmp_path / "guardian.sqlite3")

    result = run_watch_cycle(telemetry, store)
    assert result["state"] == "safe_halt"
    assert result["reason"] == "telemetry_unavailable"
    assert store.list_events()[0]["event_type"] == "watchdog.incident"


def test_watchdog_fails_closed_for_missing_process(tmp_path: Path, monkeypatch) -> None:
    telemetry = tmp_path / "telemetry.json"
    _write_snapshot(telemetry, 12345)
    store = GuardianStateStore(tmp_path / "guardian.sqlite3")
    monkeypatch.setattr(
        "guardian.watchdog.observe_process",
        lambda pid: ProcessObservation(pid, ProcessState.STOPPED, "test", "process does not exist"),
    )

    result = run_watch_cycle(telemetry, store)
    assert result["state"] == "safe_halt"
    assert result["reason"] == "process_not_running"


def test_watchdog_deduplicates_unchanged_status(tmp_path: Path) -> None:
    telemetry = tmp_path / "telemetry.json"
    _write_snapshot(telemetry, os.getpid())
    store = GuardianStateStore(tmp_path / "guardian.sqlite3")

    run_watch_cycle(telemetry, store)
    run_watch_cycle(telemetry, store)
    assert len(store.list_events()) == 1
