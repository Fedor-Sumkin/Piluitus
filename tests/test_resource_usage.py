from monitoring.resource_usage import ProcessResourceMonitor


def test_process_resource_snapshot_includes_agent_and_host_metrics():
    monitor = ProcessResourceMonitor(sample_interval_sec=1)
    snapshot = monitor.snapshot(force=True)

    assert snapshot["available"] is True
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
    assert system["disk_total_bytes"] > 0
    assert 0 <= system["disk_free_bytes"] <= system["disk_total_bytes"]


def test_process_resource_snapshot_is_cached_between_sampling_intervals():
    monitor = ProcessResourceMonitor(sample_interval_sec=30)
    first = monitor.snapshot(force=True)
    second = monitor.snapshot()
    assert second == first
