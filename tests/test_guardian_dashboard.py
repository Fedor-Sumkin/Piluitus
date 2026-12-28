"""Tests for the read-only Guardian dashboard projection."""
from __future__ import annotations

from datetime import datetime, timezone, timedelta
import json

from monitoring.guardian_dashboard import read_guardian_dashboard


def _write_snapshot(path, **overrides):
    payload = {
        "schema_version": 1,
        "written_at_utc": datetime.now(timezone.utc).isoformat(),
        "process": {"pid": 123, "state": "running"},
        "trading": {"mode": "PAPER", "status": {"status": "ACTIVE"}},
        "market": {"feed_connected": True},
    }
    payload.update(overrides)
    path.write_text(json.dumps(payload), encoding="utf-8")
    return payload


def test_reads_fresh_paper_snapshot_and_recent_events(tmp_path):
    path = tmp_path / "telemetry.json"
    _write_snapshot(path)
    (tmp_path / "events.jsonl").write_text(
        '{"event_type":"signal_verdict","verdict_id":"v1"}\n'
        '{"event_type":"closed_trade","trade_id":"t1"}\n',
        encoding="utf-8",
    )

    result = read_guardian_dashboard(path)
    assert result["state"] == "online"
    assert result["snapshot"]["process"]["pid"] == 123
    assert [event["event_type"] for event in result["events"]] == [
        "closed_trade", "signal_verdict"
    ]


def test_missing_snapshot_is_unavailable(tmp_path):
    result = read_guardian_dashboard(tmp_path / "missing.json")
    assert result["state"] == "unavailable"
    assert result["snapshot"] is None


def test_rejects_live_and_unknown_schema(tmp_path):
    path = tmp_path / "telemetry.json"
    _write_snapshot(path, trading={"mode": "LIVE"})
    assert read_guardian_dashboard(path)["state"] == "rejected"

    _write_snapshot(path, schema_version=99)
    assert read_guardian_dashboard(path)["state"] == "unsupported"


def test_stale_snapshot_is_not_exposed(tmp_path):
    path = tmp_path / "telemetry.json"
    old = (datetime.now(timezone.utc) - timedelta(seconds=30)).isoformat()
    _write_snapshot(path, written_at_utc=old)
    result = read_guardian_dashboard(path)
    assert result["state"] == "stale"
    assert result["snapshot"] is None


def test_invalid_pid_and_malformed_json_fail_closed(tmp_path):
    path = tmp_path / "telemetry.json"
    _write_snapshot(path, process={"pid": 0})
    assert read_guardian_dashboard(path)["state"] == "invalid"
    path.write_text("{", encoding="utf-8")
    assert read_guardian_dashboard(path)["state"] == "invalid"


def test_reads_allowlisted_fresh_incident_status(tmp_path):
    path = tmp_path / "telemetry.json"
    now = datetime.now(timezone.utc)
    _write_snapshot(path, written_at_utc=now.isoformat())
    (tmp_path / "service_status.json").write_text(json.dumps({
        "schema_version": 1,
        "updated_at_utc": now.isoformat(),
        "state": "incident_open",
        "reason": "market_stream_disconnected",
        "incident": {
            "reason": "market_stream_disconnected",
            "opened_at_utc": now.isoformat(),
            "bundle_name": "incident.zip",
            "upload_url": "https://github.com/Fedor-Sumkin/Piluitus/tree/refactor/project-structure/test-logs/guardian/incidents/incident.zip",
            "bundle_path": "C:/private/secret/path/incident.zip",
        },
        "control": {"state": "draining", "token": "must-not-be-exposed"},
        "secret": "must-not-be-exposed",
    }), encoding="utf-8")
    result = read_guardian_dashboard(path, now=now)
    service = result["service_status"]
    assert service["state"] == "fresh"
    assert service["watchdog_state"] == "incident_open"
    assert service["incident"]["bundle_name"] == "incident.zip"
    assert service["control"]["state"] == "draining"
    assert "bundle_path" not in service["incident"]
    assert "token" not in service["control"]
    assert "secret" not in service


def test_stale_service_status_is_marked_stale_without_losing_incident(tmp_path):
    path = tmp_path / "telemetry.json"
    now = datetime.now(timezone.utc)
    _write_snapshot(path, written_at_utc=now.isoformat())
    (tmp_path / "service_status.json").write_text(json.dumps({
        "schema_version": 1,
        "updated_at_utc": (now - timedelta(seconds=60)).isoformat(),
        "state": "incident_open",
        "incident": {"reason": "market_stream_disconnected"},
    }), encoding="utf-8")
    result = read_guardian_dashboard(path, now=now)
    assert result["service_status"]["state"] == "stale"
    assert result["service_status"]["incident"]["reason"] == "market_stream_disconnected"
