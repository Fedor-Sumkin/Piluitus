from __future__ import annotations

import os
from pathlib import Path
import runpy
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]


def test_trading_modes_are_loaded_from_settings_toml_not_environment():
    with patch.dict(
        os.environ,
        {
            "PAPER_TRADING": "False",
            "PILUITUS_PAPER_DIAGNOSTIC_MODE": "true",
        },
    ):
        namespace = runpy.run_path(str(ROOT / "config.py"))

    settings = namespace["Settings"]
    assert settings.PAPER_TRADING is True
    assert settings.PAPER_DIAGNOSTIC_MODE is False


def test_settings_toml_contains_safe_paper_defaults():
    import tomllib

    settings_path = ROOT / "settings.toml"
    with settings_path.open("rb") as stream:
        settings = tomllib.load(stream)["parameters"]
    assert settings["PAPER_TRADING"] is True
    assert settings["PAPER_DIAGNOSTIC_MODE"] is False
