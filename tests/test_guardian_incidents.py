"""Safety and contract tests for Guardian incident packaging and upload."""
from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch
import zipfile

import pytest

from guardian.incidents import (
    build_incident_bundle,
    redact_text,
    upload_incident_bundle,
)


def test_redaction_masks_common_credentials():
    text = 'Authorization: Bearer abc123 api_key="secret-value" password=hunter2 FINAM_TOKEN=finam-private'
    result = redact_text(text)
    assert "abc123" not in result
    assert "secret-value" not in result
    assert "hunter2" not in result
    assert "finam-private" not in result
    assert result.count("[REDACTED]") == 4


def test_bundle_contains_redacted_telemetry_and_logs_without_deleting_originals(tmp_path: Path):
    root = tmp_path / "project"
    root.mkdir()
    logs = root / "trading_logs"
    logs.mkdir()
    log = logs / "diagnostic.log"
    log.write_text("api_key=private123\nnormal diagnostic line\n", encoding="utf-8")
    snapshot = root / "telemetry.json"
    snapshot.write_text(json.dumps({
        "schema_version": 1,
        "process": {"pid": 123, "run_id": "paper-1", "commit_sha": "abc"},
        "trading": {"mode": "PAPER"},
        "logs": {"diagnostic": "trading_logs/diagnostic.log"},
    }), encoding="utf-8")

    bundle = build_incident_bundle(
        snapshot_path=snapshot,
        reason="feed disconnected",
        output_dir=root / "guardian_data" / "incidents",
        project_root=root,
    )
    assert bundle.is_file()
    assert log.exists()
    with zipfile.ZipFile(bundle) as archive:
        names = set(archive.namelist())
        assert {"telemetry.json", "manifest.json", "CHATGPT_REQUEST.md"} <= names
        log_name = next(name for name in names if name.endswith("diagnostic.log"))
        log_content = archive.read(log_name).decode("utf-8")
        assert "private123" not in log_content
        assert "normal diagnostic line" in log_content
        manifest = json.loads(archive.read("manifest.json"))
        assert manifest["safety"]["local_originals_deleted"] is False
        assert manifest["source_commit"] == "abc"


def test_bundle_omits_paths_outside_project(tmp_path: Path):
    root = tmp_path / "project"
    root.mkdir()
    snapshot = root / "telemetry.json"
    snapshot.write_text('{"process":{},"trading":{"mode":"PAPER"}}', encoding="utf-8")
    outside = tmp_path / "secret.log"
    outside.write_text("password=outside", encoding="utf-8")
    bundle = build_incident_bundle(
        snapshot_path=snapshot,
        reason="test",
        output_dir=root / "bundles",
        project_root=root,
        log_paths={"external": str(outside)},
    )
    with zipfile.ZipFile(bundle) as archive:
        manifest = json.loads(archive.read("manifest.json"))
        assert manifest["included_files"] == []
        assert manifest["omitted_files"][0]["reason"] == "outside_project_or_missing"
        assert "secret.log" not in archive.namelist()


def test_upload_requires_token_and_restricts_branch(tmp_path: Path):
    bundle = tmp_path / "incident.zip"
    bundle.write_bytes(b"zip")
    with pytest.raises(ValueError, match="restricted"):
        upload_incident_bundle(bundle, token="x", branch="futures")
    with patch.dict("os.environ", {}, clear=True):
        with pytest.raises(ValueError, match="PILUITUS_GITHUB_TOKEN"):
            upload_incident_bundle(bundle, token=None)
