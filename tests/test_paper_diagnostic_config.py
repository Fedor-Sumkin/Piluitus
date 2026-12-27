from __future__ import annotations

import os
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]


def _import_config(overrides: dict[str, str]) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env.update(overrides)
    return subprocess.run(
        [
            sys.executable,
            "-c",
            "import config; print(config.Settings.PAPER_TRADING); print(config.Settings.PAPER_DIAGNOSTIC_MODE)",
        ],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def test_trading_modes_are_loaded_from_settings_toml_not_environment():
    result = _import_config({
        "PAPER_TRADING": "False",
        "PILUITUS_PAPER_DIAGNOSTIC_MODE": "true",
    })
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == ["True", "False"]


def test_settings_toml_contains_safe_paper_defaults():
    import tomllib

    settings_path = ROOT / "settings.toml"
    with settings_path.open("rb") as stream:
        settings = tomllib.load(stream)["parameters"]
    assert settings["PAPER_TRADING"] is True
    assert settings["PAPER_DIAGNOSTIC_MODE"] is False
