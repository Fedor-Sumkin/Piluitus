"""Tests for the web-managed Guardian child-process lifecycle."""
from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest

from guardian.supervisor import GuardianSupervisor


def _write_config(root: Path) -> None:
    (root / "guardian.toml").write_text(
        'mode = "paper_diagnostic"\n'
        '[storage]\ndatabase_path = "guardian_data/guardian.sqlite3"\n'
        '[telemetry]\nsnapshot_path = "guardian_data/telemetry.json"\n'
        '[runtime]\npoll_interval_seconds = 1\n'
        '[safety]\nlive_trading_allowed = false\n'
        'state_integrity_checks = true\nprocess_watchdog = true\nemergency_shutdown = true\n',
        encoding="utf-8",
    )
    data = root / "guardian_data"
    data.mkdir(exist_ok=True)
    (data / "telemetry.json").write_text(json.dumps({
        "schema_version": 1,
        "written_at_utc": datetime.now(timezone.utc).isoformat(),
        "process": {"pid": os.getpid()},
        "trading": {"mode": "PAPER"},
    }), encoding="utf-8")


def test_supervisor_starts_and_stops_only_its_guardian_child(tmp_path: Path) -> None:
    _write_config(tmp_path)
    supervisor = GuardianSupervisor(tmp_path, python_executable=sys.executable)
    started = supervisor.start()
    assert started["state"] == "running"
    assert started["pid"] is not None
    assert Path(started["log_path"]).parent == tmp_path / "logs"
    assert Path(started["log_path"]).is_file()
    stopped = supervisor.stop()
    assert stopped["state"] == "stopped"
    assert stopped["pid"] is None
    assert supervisor.status()["exit_code"] is not None


def test_supervisor_refuses_missing_or_external_config(tmp_path: Path) -> None:
    supervisor = GuardianSupervisor(tmp_path)
    with pytest.raises(ValueError):
        supervisor.start(tmp_path.parent / "outside.toml")
    with pytest.raises(ValueError):
        supervisor.start("missing.toml")


def test_supervisor_requires_fresh_paper_telemetry(tmp_path: Path) -> None:
    _write_config(tmp_path)
    snapshot = tmp_path / "guardian_data" / "telemetry.json"
    payload = json.loads(snapshot.read_text(encoding="utf-8"))
    payload["trading"]["mode"] = "LIVE"
    snapshot.write_text(json.dumps(payload), encoding="utf-8")
    supervisor = GuardianSupervisor(tmp_path)
    with pytest.raises(ValueError):
        supervisor.start()


def test_supervisor_does_not_claim_external_process_as_owned(tmp_path: Path) -> None:
    supervisor = GuardianSupervisor(tmp_path)
    external = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(2)"])
    try:
        assert supervisor.status()["state"] == "stopped"
        assert supervisor.stop()["state"] == "stopped"
        assert external.poll() is None
    finally:
        external.terminate()
        external.wait(timeout=5)
