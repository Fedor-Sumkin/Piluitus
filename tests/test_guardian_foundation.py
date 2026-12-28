"""Cross-platform read-only process observer tests."""
from __future__ import annotations

import os

import pytest

from guardian.models import ProcessState
from guardian.process import observe_process


def test_process_observer_reports_current_process_without_mutation() -> None:
    observation = observe_process(os.getpid())
    assert observation.state == ProcessState.RUNNING
    assert observation.pid == os.getpid()


def test_process_observer_validates_pid() -> None:
    for invalid in (0, -1, True, "123"):
        with pytest.raises(ValueError):
            observe_process(invalid)  # type: ignore[arg-type]


def test_process_observer_reports_missing_process(monkeypatch) -> None:
    def missing(_pid: int, _signal: int) -> None:
        raise ProcessLookupError("missing")

    monkeypatch.setattr("guardian.process.sys.platform", "linux")
    monkeypatch.setattr("guardian.process.os.kill", missing)
    observation = observe_process(12345)
    assert observation.state == ProcessState.STOPPED


def test_process_observer_does_not_crash_on_low_level_probe_error(monkeypatch) -> None:
    def invalid_probe(_pid: int, _signal: int) -> None:
        raise SystemError("[WinError 87] The parameter is incorrect")

    monkeypatch.setattr("guardian.process.sys.platform", "linux")
    monkeypatch.setattr("guardian.process.os.kill", invalid_probe)
    observation = observe_process(12345)
    assert observation.state == ProcessState.UNKNOWN
    assert "SystemError" in (observation.detail or "")


def test_windows_observer_uses_read_only_helper(monkeypatch) -> None:
    from guardian.models import ProcessObservation
    import guardian.process as process

    expected = ProcessObservation(12345, ProcessState.RUNNING, "test")
    monkeypatch.setattr(process.sys, "platform", "win32")
    monkeypatch.setattr(process, "_observe_windows_process", lambda pid, stamp: expected)
    assert process.observe_process(12345) == expected
