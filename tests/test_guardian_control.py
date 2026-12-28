"""Tests for the opt-in, loopback-only PAPER graceful-stop client."""
from __future__ import annotations

from datetime import datetime, timezone

import httpx
import pytest

from guardian.control import request_graceful_paper_stop


def _snapshot():
    return {
        "schema_version": 1,
        "written_at_utc": datetime.now(timezone.utc).isoformat(),
        "process": {"pid": 1234, "run_id": "run-abc"},
        "trading": {"mode": "PAPER", "session_id": "paper-abc"},
    }


def test_stop_client_sends_exact_process_identity_and_secret(monkeypatch):
    captured = {}
    def fake_post(url, *, json, headers, timeout):
        captured.update(url=url, payload=json, headers=headers, timeout=timeout)
        return httpx.Response(202, json={"state": "stop_requested", "message": "accepted"})
    monkeypatch.setattr("guardian.control.httpx.post", fake_post)
    result = request_graceful_paper_stop(_snapshot(), base_url="http://127.0.0.1:8000", token="local-secret")
    assert result["state"] == "stop_requested"
    assert captured["url"] == "http://127.0.0.1:8000/api/v1/guardian/paper/stop"
    assert captured["payload"] == {"pid": 1234, "run_id": "run-abc", "session_id": "paper-abc"}
    assert captured["headers"]["X-Guardian-Control-Token"] == "local-secret"


def test_stop_client_accepts_draining_without_claiming_process_stopped(monkeypatch):
    monkeypatch.setattr("guardian.control.httpx.post", lambda *a, **k: httpx.Response(409, json={"state": "draining"}))
    result = request_graceful_paper_stop(_snapshot(), base_url="http://localhost:8000", token="local-secret")
    assert result["state"] == "draining"


@pytest.mark.parametrize("base_url", ["https://127.0.0.1:8000", "http://192.168.1.10:8000", "http://example.com:8000", "http://127.0.0.1:8000/admin"])
def test_stop_client_rejects_non_loopback_or_nonlocal_urls(base_url):
    with pytest.raises(ValueError):
        request_graceful_paper_stop(_snapshot(), base_url=base_url, token="secret")


def test_stop_client_rejects_missing_run_identity():
    snapshot = _snapshot()
    snapshot["process"]["run_id"] = None
    with pytest.raises(ValueError, match="run_id"):
        request_graceful_paper_stop(snapshot, base_url="http://127.0.0.1:8000", token="secret")


def test_stop_client_rejects_live_snapshot():
    snapshot = _snapshot()
    snapshot["trading"]["mode"] = "LIVE"
    with pytest.raises(ValueError, match="PAPER"):
        request_graceful_paper_stop(snapshot, base_url="http://127.0.0.1:8000", token="secret")
