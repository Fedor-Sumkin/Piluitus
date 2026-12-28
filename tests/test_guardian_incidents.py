"""Safety and contract tests for flat, redacted Guardian incident files."""
from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

import pytest

from guardian.incidents import build_incident_bundle, redact_text, upload_incident_bundle


def test_redaction_masks_common_credentials():
    text = 'Authorization: Bearer abc123 api_key="secret-value" password=hunter2 FINAM_TOKEN=finam-private'
    result = redact_text(text)
    assert "abc123" not in result
    assert "secret-value" not in result
    assert "hunter2" not in result
    assert "finam-private" not in result
    assert result.count("[REDACTED]") == 4


def test_incident_files_are_flat_redacted_and_preserve_originals(tmp_path: Path):
    root = tmp_path / "project"
    root.mkdir()
    logs = root / "logs"
    logs.mkdir()
    log = logs / "diagnostic.log"
    log.write_text("api_key=private123\nnormal diagnostic line\n", encoding="utf-8")
    snapshot = root / "telemetry.json"
    snapshot.write_text(json.dumps({
        "schema_version": 1,
        "process": {"pid": 123, "run_id": "paper-1", "commit_sha": "abc"},
        "trading": {"mode": "PAPER"},
        "logs": {"diagnostic": "logs/diagnostic.log"},
    }), encoding="utf-8")

    manifest_path = build_incident_bundle(snapshot_path=snapshot, reason="feed disconnected", output_dir=logs, project_root=root)
    assert manifest_path.is_file()
    assert log.exists()
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["source_commit"] == "abc"
    assert manifest["safety"]["archives_created"] is False
    assert manifest["safety"]["local_originals_deleted"] is False
    assert all(Path(item["file_name"]).parent == Path(".") for item in manifest["included_files"])
    assert not list(logs.glob("*.zip"))
    copied_log = next(logs / item["file_name"] for item in manifest["included_files"] if "diagnostic" in item["file_name"])
    content = copied_log.read_text(encoding="utf-8")
    assert "private123" not in content
    assert "normal diagnostic line" in content
    request_file = next(logs / item["file_name"] for item in manifest["included_files"] if item["file_name"].startswith("CHATGPT_REQUEST_"))
    assert request_file.is_file()


def test_incident_omits_paths_outside_project(tmp_path: Path):
    root = tmp_path / "project"
    root.mkdir()
    logs = root / "logs"
    snapshot = root / "telemetry.json"
    snapshot.write_text('{"process":{},"trading":{"mode":"PAPER"}}', encoding="utf-8")
    outside = tmp_path / "secret.log"
    outside.write_text("password=outside", encoding="utf-8")
    manifest_path = build_incident_bundle(snapshot_path=snapshot, reason="test", output_dir=logs, project_root=root, log_paths={"external": str(outside)})
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["included_files"]
    assert manifest["omitted_files"][0]["reason"] == "outside_project_or_missing"
    assert not (logs / "secret.log").exists()


def test_incident_output_must_be_the_single_logs_directory(tmp_path: Path):
    root = tmp_path / "project"
    root.mkdir()
    snapshot = root / "telemetry.json"
    snapshot.write_text('{"process":{},"trading":{"mode":"PAPER"}}', encoding="utf-8")
    with pytest.raises(ValueError, match="logs directory"):
        build_incident_bundle(snapshot_path=snapshot, reason="test", output_dir=root / "guardian_data" / "incidents", project_root=root)


def test_upload_requires_token_and_restricts_branch(tmp_path: Path):
    manifest = tmp_path / "incident.json"
    manifest.write_text('{"included_files":[]}', encoding="utf-8")
    with pytest.raises(ValueError, match="restricted"):
        upload_incident_bundle(manifest, token="x", branch="futures")
    with patch.dict("os.environ", {}, clear=True):
        with pytest.raises(ValueError, match="PILUITUS_GITHUB_TOKEN"):
            upload_incident_bundle(manifest, token=None)
