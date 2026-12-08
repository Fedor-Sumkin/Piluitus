import json
import re
from pathlib import Path

import config


def test_central_settings_file_contains_no_secret_fields():
    path = Path(config.BASE_DIR) / "config" / "settings.json"
    values = json.loads(path.read_text(encoding="utf-8"))
    assert values
    secret_name = re.compile(r"(?:^|_)(?:TOKEN|PASSWORD|SECRET|API_KEY|PRIVATE_KEY|CLIENT_SECRET)(?:_|$)", re.I)
    assert not any(secret_name.search(key) for key in values)
    assert not secret_name.search("VLLM_MAX_TOKENS")


def test_config_values_are_used_when_no_environment_override(monkeypatch):
    monkeypatch.delenv("APP_PORT", raising=False)
    assert config._get_config_value("APP_PORT", "8000") == config._SETTINGS_VALUES["APP_PORT"]


def test_legacy_environment_override_is_preserved_during_migration(monkeypatch):
    monkeypatch.setenv("APP_PORT", "7777")
    assert config._get_config_value("APP_PORT", "8000") == "7777"


def test_secrets_are_never_loaded_from_settings_json(monkeypatch):
    monkeypatch.setattr(config, "_SETTINGS_VALUES", {"FINAM_TOKEN": "must-not-be-used"})
    monkeypatch.delenv("FINAM_TOKEN", raising=False)
    assert config._get_config_value("FINAM_TOKEN", "") == ""
    monkeypatch.setenv("FINAM_TOKEN", "env-secret")
    assert config._get_config_value("FINAM_TOKEN", "") == "env-secret"



def test_futures_paper_config_is_disabled_by_default_and_returned_as_copy():
    values = config.get_futures_paper_config()
    assert values["enabled"] is False
    values["enabled"] = True
    assert config.get_futures_paper_config()["enabled"] is False
