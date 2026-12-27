from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]


def _import_config(paper: str, diagnostic: str) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["PAPER_TRADING"] = paper
    env["PILUITUS_PAPER_DIAGNOSTIC_MODE"] = diagnostic
    return subprocess.run(
        [
            sys.executable,
            "-c",
            "import config; print(config.Settings.PAPER_DIAGNOSTIC_MODE)",
        ],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def test_diagnostic_mode_is_explicitly_enabled_only_for_paper():
    result = _import_config("True", "true")
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "True"


def test_diagnostic_mode_rejects_live_runtime():
    result = _import_config("False", "true")
    assert result.returncode != 0
    assert "requires PAPER_TRADING=true" in result.stderr


def test_diagnostic_mode_rejects_ambiguous_boolean_values():
    result = _import_config("True", "sometimes")
    assert result.returncode != 0
    assert "must be an explicit boolean" in result.stderr


def test_diagnostic_mode_is_off_by_default():
    result = _import_config("True", "false")
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "False"
