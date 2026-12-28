"""Configuration and automatic incident response integration tests."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path

from guardian.config import AutomationConfig, GuardianConfig, SafetyConfig, load_config
from guardian.models import ProcessObservation, ProcessState
from guardian.service import run_service_cycle
from guardian.state_store import GuardianStateStore


def _write_snapshot(path: Path, *, connected: bool = False) -> None:
    path.write_text(json.dumps({
        "schema_version": 1,
        "written_at_utc": datetime.now(timezone.utc).isoformat(),
        "process": {"pid": 1234, "run_id": "paper-run"},
        "trading": {"mode": "PAPER", "session_id": "paper-session"},
        "market": {"feed_connected": connected, "stream_running": connected},
        "logs": {},
        "execution": {"active_positions": []},
    }), encoding="utf-8")


def test_config_parses_separate_automation_gates(tmp_path: Path):
    config_file = tmp_path / "guardian.toml"
    config_file.write_text('[automation]\nincident_bundles_enabled = true\nupload_incidents_enabled = false\nmarket_disconnect_grace_seconds = 45\n', encoding="utf-8")
    config = load_config(config_file)
    assert config.automation == AutomationConfig(True, False, 45)
    assert config.safety.process_control_enabled is False


def test_market_disconnect_opens_incident_only_after_grace_and_deduplicates(tmp_path: Path, monkeypatch):
    telemetry = tmp_path / "telemetry.json"
    _write_snapshot(telemetry)
    store = GuardianStateStore(tmp_path / "guardian.sqlite3")
    monkeypatch.setattr("guardian.watchdog.observe_process", lambda pid: ProcessObservation(pid, ProcessState.RUNNING, "test"))
    monkeypatch.setattr("guardian.service.build_incident_bundle", lambda **kwargs: tmp_path / "guardian_incident_manifest.json")
    config = GuardianConfig(automation=AutomationConfig(True, False, 30))
    start = datetime.now(timezone.utc)
    first = run_service_cycle(telemetry, store, config, config_root=tmp_path, now=start)
    assert first["state"] == "observing"
    second = run_service_cycle(telemetry, store, config, config_root=tmp_path, now=start + timedelta(seconds=31))
    assert second["state"] == "incident_open"
    assert second["reason"] == "market_stream_disconnected"
    third = run_service_cycle(telemetry, store, config, config_root=tmp_path, now=start + timedelta(seconds=36))
    assert third["state"] == "incident_open"
    assert len([event for event in store.list_events(limit=20) if event["event_type"] == "incident.opened"]) == 1


def test_control_is_not_called_when_disabled(tmp_path: Path, monkeypatch):
    telemetry = tmp_path / "telemetry.json"
    _write_snapshot(telemetry)
    store = GuardianStateStore(tmp_path / "guardian.sqlite3")
    monkeypatch.setattr("guardian.watchdog.observe_process", lambda pid: ProcessObservation(pid, ProcessState.RUNNING, "test"))
    monkeypatch.setattr("guardian.service.build_incident_bundle", lambda **kwargs: tmp_path / "guardian_incident_manifest.json")
    monkeypatch.setattr("guardian.service.request_graceful_paper_stop", lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("control must remain disabled")))
    config = GuardianConfig(automation=AutomationConfig(True, False, 1), safety=SafetyConfig())
    start = datetime.now(timezone.utc)
    run_service_cycle(telemetry, store, config, config_root=tmp_path, now=start)
    result = run_service_cycle(telemetry, store, config, config_root=tmp_path, now=start + timedelta(seconds=2))
    assert result["state"] == "incident_open"
    assert result["control"] is None


def test_stale_telemetry_never_sends_process_control(tmp_path: Path, monkeypatch):
    telemetry = tmp_path / "telemetry.json"
    _write_snapshot(telemetry)
    raw = json.loads(telemetry.read_text(encoding="utf-8"))
    raw["written_at_utc"] = (datetime.now(timezone.utc) - timedelta(seconds=90)).isoformat()
    telemetry.write_text(json.dumps(raw), encoding="utf-8")
    store = GuardianStateStore(tmp_path / "guardian.sqlite3")
    monkeypatch.setattr("guardian.service.request_graceful_paper_stop", lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("stale telemetry cannot control")))
    result = run_service_cycle(telemetry, store, GuardianConfig(safety=SafetyConfig(process_control_enabled=True)), config_root=tmp_path)
    assert result["state"] == "incident_open"
    assert result["control"]["state"] is None


def test_service_publishes_incident_status_without_local_paths_or_secrets(tmp_path: Path, monkeypatch):
    telemetry = tmp_path / "telemetry.json"
    _write_snapshot(telemetry)
    store = GuardianStateStore(tmp_path / "guardian.sqlite3")
    monkeypatch.setattr("guardian.watchdog.observe_process", lambda pid: ProcessObservation(pid, ProcessState.RUNNING, "test"))
    monkeypatch.setattr("guardian.service.build_incident_bundle", lambda **kwargs: tmp_path / "guardian_incident_manifest.json")
    config = GuardianConfig(automation=AutomationConfig(True, False, 1))
    start = datetime.now(timezone.utc)
    run_service_cycle(telemetry, store, config, config_root=tmp_path, now=start)
    result = run_service_cycle(telemetry, store, config, config_root=tmp_path, now=start + timedelta(seconds=2))
    published = json.loads((tmp_path / "service_status.json").read_text(encoding="utf-8"))
    assert result["state"] == "incident_open"
    assert published["state"] == "incident_open"
    assert published["incident"]["reason"] == "market_stream_disconnected"
    assert published["incident"]["bundle_name"] == "guardian_incident_manifest.json"
    assert "bundle_path" not in json.dumps(published)
    assert "PILUITUS_GUARDIAN_CONTROL_TOKEN" not in json.dumps(published)


def test_legacy_zip_state_is_replaced_by_flat_incident_files(tmp_path: Path, monkeypatch):
    telemetry = tmp_path / "telemetry.json"
    _write_snapshot(telemetry)
    logs_dir = tmp_path / "logs"
    logs_dir.mkdir()
    legacy_dir = tmp_path / "guardian_data" / "incidents"
    legacy_dir.mkdir(parents=True)
    legacy_zip = legacy_dir / "old-incident.zip"
    legacy_zip.write_bytes(b"legacy archive")
    store = GuardianStateStore(tmp_path / "guardian.sqlite3")
    start = datetime.now(timezone.utc)
    store.set_value("watchdog.market_unhealthy_since", (start - timedelta(seconds=10)).isoformat())
    store.set_value("watchdog.active_incident", {
        "key": "paper-run:market_stream_disconnected",
        "reason": "market_stream_disconnected",
        "opened_at_utc": start.isoformat(),
        "bundle_path": str(legacy_zip),
        "upload_url": "https://github.com/old-archive",
        "control_state": None,
    })
    monkeypatch.setattr(
        "guardian.watchdog.observe_process",
        lambda pid: ProcessObservation(pid, ProcessState.RUNNING, "test"),
    )
    created = {}

    def build_flat_files(**kwargs):
        created.update(kwargs)
        return logs_dir / "guardian_new_manifest.json"

    monkeypatch.setattr("guardian.service.build_incident_bundle", build_flat_files)
    result = run_service_cycle(
        telemetry,
        store,
        GuardianConfig(automation=AutomationConfig(True, False, 1)),
        config_root=tmp_path,
        now=start,
    )

    active = store.get_value("watchdog.active_incident")
    assert result["state"] == "incident_open"
    assert created["output_dir"] == logs_dir
    assert active["bundle_path"] == str(logs_dir / "guardian_new_manifest.json")
    assert active["upload_url"] is None
    assert legacy_zip.exists()


def test_service_publishes_healthy_status_after_incident_recovers(tmp_path: Path, monkeypatch):
    telemetry = tmp_path / "telemetry.json"
    _write_snapshot(telemetry)
    store = GuardianStateStore(tmp_path / "guardian.sqlite3")
    monkeypatch.setattr("guardian.watchdog.observe_process", lambda pid: ProcessObservation(pid, ProcessState.RUNNING, "test"))
    config = GuardianConfig(automation=AutomationConfig(False, False, 1))
    start = datetime.now(timezone.utc)
    run_service_cycle(telemetry, store, config, config_root=tmp_path, now=start)
    disconnected = run_service_cycle(telemetry, store, config, config_root=tmp_path, now=start + timedelta(seconds=2))
    assert disconnected["state"] == "incident_open"
    _write_snapshot(telemetry, connected=True)
    recovered = run_service_cycle(telemetry, store, config, config_root=tmp_path, now=start + timedelta(seconds=3))
    published = json.loads((tmp_path / "service_status.json").read_text(encoding="utf-8"))
    assert recovered["state"] == "observing"
    assert published["state"] == "observing"
    assert published["incident"] is None
