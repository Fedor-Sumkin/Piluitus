from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from monitoring.futures_resources import FuturesResourceMonitor


pytestmark = pytest.mark.smoke


class FakeProcess:
    pid = 4321

    def __init__(self):
        self.cpu = 60.0
        self.rss = 20 * 1024 * 1024
        self.read_bytes = 1000
        self.write_bytes = 2000

    def cpu_percent(self, interval=None):
        return self.cpu

    def memory_info(self):
        return SimpleNamespace(rss=self.rss, vms=self.rss * 2)

    def io_counters(self):
        return SimpleNamespace(read_bytes=self.read_bytes, write_bytes=self.write_bytes)

    def num_threads(self):
        return 6

    def num_handles(self):
        return 12


def test_resource_monitor_separates_process_from_host_and_tracks_session_peaks(monkeypatch):
    process = FakeProcess()
    monkeypatch.setattr("monitoring.futures_resources.psutil.cpu_count", lambda logical=True: 4)
    monkeypatch.setattr("monitoring.futures_resources.psutil.cpu_percent", lambda interval=None: 17.0)
    monkeypatch.setattr(
        "monitoring.futures_resources.psutil.virtual_memory",
        lambda: SimpleNamespace(total=16 * 1024**3, available=10 * 1024**3, percent=37.5),
    )
    monkeypatch.setattr(
        "monitoring.futures_resources.psutil.disk_usage",
        lambda path: SimpleNamespace(
            total=200 * 1024**3, used=80 * 1024**3,
            free=120 * 1024**3, percent=40.0,
        ),
    )
    monitor = FuturesResourceMonitor(
        sample_interval_sec=1.0, window_sec=60.0, process=process
    )

    first = monitor.sample()
    assert first["available"] is True
    assert first["process"]["pid"] == 4321
    assert first["process"]["cpu_capacity_percent"] == 15.0
    assert first["process"]["rss_bytes"] == 20 * 1024**2
    assert first["process"]["thread_count"] == 6
    assert first["process"]["handle_count"] == 12
    assert first["process"]["handle_kind"] == "handles"
    assert first["host"]["cpu_percent"] == 17.0
    assert first["host"]["memory_available_bytes"] == 10 * 1024**3
    assert first["host"]["disk_free_bytes"] == 120 * 1024**3

    process.cpu = 120.0
    process.rss = 30 * 1024 * 1024
    process.read_bytes += 500
    process.write_bytes += 750
    second = monitor.sample()

    assert second["window"]["sample_count"] == 2
    assert second["window"]["cpu_capacity_avg_percent"] == 22.5
    assert second["window"]["cpu_capacity_p95_percent"] == 30.0
    assert second["window"]["session_peak_cpu_capacity_percent"] == 30.0
    assert second["window"]["session_peak_rss_bytes"] == 30 * 1024**2
    assert second["process"]["read_bytes_total"] == process.read_bytes
    assert second["process"]["write_bytes_total"] == process.write_bytes
    json.dumps(second)


def test_resource_monitor_reports_process_failure_without_raising(monkeypatch):
    class BrokenProcess(FakeProcess):
        def memory_info(self):
            raise PermissionError("not available")

    monkeypatch.setattr("monitoring.futures_resources.psutil.cpu_count", lambda logical=True: 2)
    monkeypatch.setattr("monitoring.futures_resources.psutil.cpu_percent", lambda interval=None: 10.0)
    monitor = FuturesResourceMonitor(process=BrokenProcess())

    result = monitor.sample()
    assert result["available"] is False
    assert result["last_error"] == "PermissionError"
    assert result["process"]["peak_rss_bytes"] == 0
