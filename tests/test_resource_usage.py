import monitoring.resource_usage as resource_usage
from monitoring.resource_usage import ProcessResourceMonitor


def test_process_resource_snapshot_includes_agent_and_host_metrics():
    monitor = ProcessResourceMonitor(sample_interval_sec=1)
    snapshot = monitor.snapshot(force=True)

    assert snapshot["available"] is True
    assert snapshot["status"] in {"AVAILABLE", "PARTIAL"}
    process = snapshot["process"]
    system = snapshot["system"]
    assert process["pid"] > 0
    assert process["cpu_percent"] >= 0
    assert process["cpu_cores_percent"] >= 0
    assert process["memory_rss_bytes"] > 0
    assert process["memory_percent"] >= 0
    assert process["thread_count"] >= 1
    assert system["cpu_count"] >= 1
    assert system["cpu_percent"] >= 0
    assert system["memory_total_bytes"] > 0
    assert 0 <= system["memory_available_bytes"] <= system["memory_total_bytes"]


def test_process_resource_snapshot_is_cached_between_sampling_intervals():
    monitor = ProcessResourceMonitor(sample_interval_sec=30)
    first = monitor.snapshot(force=True)
    second = monitor.snapshot()
    assert second == first


def test_disk_failure_does_not_hide_process_and_host_metrics(monkeypatch):
    if resource_usage.psutil is None:
        return

    def fail_disk_usage(_path):
        raise PermissionError("test-only inaccessible path")

    monkeypatch.setattr(resource_usage.psutil, "disk_usage", fail_disk_usage)
    monitor = ProcessResourceMonitor(sample_interval_sec=1)
    snapshot = monitor.snapshot(force=True)

    assert snapshot["available"] is True
    assert snapshot["status"] == "PARTIAL"
    assert snapshot["process"]["memory_rss_bytes"] > 0
    assert snapshot["system"]["memory_total_bytes"] > 0
    assert "disk_free_bytes" not in snapshot["system"]
    assert any(reason.startswith("DISK_METRICS_FAILED:PermissionError")
               for reason in snapshot["errors"])


def test_missing_psutil_reports_explicit_unavailable_reason(monkeypatch):
    monkeypatch.setattr(resource_usage, "psutil", None)
    monitor = ProcessResourceMonitor(sample_interval_sec=1)
    snapshot = monitor.snapshot(force=True)

    assert snapshot["available"] is False
    assert snapshot["status"] == "UNAVAILABLE"
    assert snapshot["error"] == "PSUTIL_NOT_INSTALLED"
