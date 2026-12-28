"""Tests for Guardian automatic incident response gates."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path

from guardian.config import AutomationConfig, GuardianConfig, SafetyConfig
from guardian.state_store import GuardianStateStore
from guardian.service import run_service_cycle


def _snapshot(path: Path, *, feed_connected: bool = False) -> None:
    path.write_text(json.dumps({
        "schema_version": 1,
        "written_at_utc": datetime.now(timezone.utc).isoformat(),
        "process": {"pid": 1234, "run_id": "paper-run"},
        "trading": {"mode": "PAPER", "session_id": "paper-session"},
        "market": {"feed_connected": feed_connected, "stream_running": feed_connected},
        "logs": {},
        "execution": {"active_positions": []},
    }), encoding="utf-8")


def test_market_disconnect_requires_grace_period_and_opens_one_incident(tmp_path: Path, monkeypatch):
    telemetry = tmp_path / "telemetry.json"
    _snapshot(telemetry)
    store = GuardianStateStore(tmp_path / "guardian.sqlite3")
    monkeypatch.setattr("guardian.watchdog.observe_process", lambda pid: __import__("guardian.models", fromlist=["ProcessObservation","ProcessState"]).ProcessObservation(pid, __import__("guardian.models", fromlist=["ProcessState"]).ProcessState.RUNNING, "now"))
    monkeypatch.setattr("guardian.service.build_incident_bundle", lambda **kwargs: tmp_path / "incident.zip")
    config = GuardianConfig(
        automation=AutomationConfig(incident_bundles_enabled=True, upload_incidents_enabled=False, market_disconnect_grace_seconds=30),
        safety=SafetyConfig(process_control_enabled=False),
    )
    start = datetime.now(timezone.utc)
    first = run_service_cycle(telemetry, store, config, config_root=tmp_path, now=start)
    assert first["state"] == "observing"
    second = run_service_cycle(telemetry, store, config, config_root=tmp_path, now=start + timedelta(seconds=31))
    assert second["state"] == "incident_open"
    assert second["reason"] == "market_stream_disconnected"
    assert second["incident"]["bundle_path"].endswith("incident.zip")
    third = run_service_cycle(telemetry, store, config, config_root=tmp_path, now=start + timedelta(seconds=36))
    assert third["state"] == "incident_open"
    assert len([e for e in store.list_events(limit=20) if e["event_type"] == "incident.opened"]) == 1


def test_process_control_stays_disabled_by_default(tmp_path: Path, monkeypatch):
    telemetry = tmp_path / "telemetry.json"
    _snapshot(telemetry)
    store = GuardianStateStore(tmp_path / "guardian.sqlite3")
    monkeypatch.setattr("guardian.watchdog.observe_process", lambda pid: __import__("guardian.models", fromlist=["ProcessObservation","ProcessState"]).ProcessObservation(pid, __import__("guardian.models", fromlist=["ProcessState"]).ProcessState.RUNNING, "now"))
    monkeypatch.setattr("guardian.service.build_incident_bundle", lambda **kwargs: tmp_path / "incident.zip")
    config = GuardianConfig(automation=AutomationConfig(market_disconnect_grace_seconds=1))
    start = datetime.now(timezone.utc)
    run_service_cycle(telemetry, store, config, config_root=tmp_path, now=start)
    result = run_service_cycle(telemetry, store, config, config_root=tmp_path, now=start + timedelta(seconds=2))
    assert result["control"] is None


def test_stale_telemetry_never_requests_process_control(tmp_path: Path, monkeypatch):
    telemetry = tmp_path / "telemetry.json"
    _snapshot(telemetry)
    store = GuardianStateStore(tmp_path / "guardian.sqlite3")
    monkeypatch.setattr("guardian.watchdog.observe_process", lambda pid: __import__("guardian.models", fromlist=["ProcessObservation","ProcessState"]).ProcessObservation(pid, __import__("guardian.models", fromlist=["ProcessState"]).ProcessState.RUNNING, "now"))
    monkeypatch.setattr("guardian.service.request_graceful_paper_stop", lambda *a, **k: (_ for _ in ()).throw(AssertionError("must not control stale telemetry")))
    config = GuardianConfig(safety=SafetyConfig(process_control_enabled=True))
    # Make the heartbeat stale after writing it.
    raw = json.loads(telemetry.read_text(encoding="utf-8"))
    raw["written_at_utc"] = (datetime.now(timezone.utc) - timedelta(seconds=90)).isoformat()
    telemetry.write_text(json.dumps(raw), encoding="utf-8")
    result = run_service_cycle(telemetry, store, config, config_root=tmp_path)
    assert result["state"] == "incident_open"
    assert result["control"]["state"] is None
