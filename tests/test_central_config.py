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


def test_non_secret_environment_values_do_not_override_central_json(monkeypatch):
    monkeypatch.setenv("APP_PORT", "7777")
    monkeypatch.setenv("FUTURES_FINAM_DEMO", "true")
    assert config._get_config_value("APP_PORT", "8000") == config._SETTINGS_VALUES["APP_PORT"]
    assert config.get_futures_finam_demo() is False


def test_secrets_are_never_loaded_from_settings_json(monkeypatch):
    monkeypatch.setattr(config, "_SETTINGS_VALUES", {"FINAM_TOKEN": "must-not-be-used"})
    monkeypatch.delenv("FINAM_TOKEN", raising=False)
    assert config._get_config_value("FINAM_TOKEN", "") == ""
    monkeypatch.setenv("FINAM_TOKEN", "env-secret")
    assert config._get_config_value("FINAM_TOKEN", "") == "env-secret"



def test_futures_paper_config_is_returned_as_isolated_deep_copy():
    values = config.get_futures_paper_config()
    assert isinstance(values["enabled"], bool)
    original_enabled = values["enabled"]
    values["enabled"] = not original_enabled
    values.setdefault("execution_profiles", {})["__test__"] = {"verified": True}
    assert config.get_futures_paper_config()["enabled"] is original_enabled
    assert "__test__" not in config.get_futures_paper_config().get("execution_profiles", {})


def test_futures_order_flow_units_are_structured_and_returned_as_deep_copy():
    values = config.get_futures_order_flow_units_config()
    assert isinstance(values, dict)
    values["__test__"] = {"book_lot_size": 1}
    assert "__test__" not in config.get_futures_order_flow_units_config()


def test_futures_order_flow_units_reject_non_object_configuration(monkeypatch):
    monkeypatch.setattr(
        config, "_SETTINGS_VALUES",
        {"FUTURES_ORDER_FLOW_UNITS": ["not", "an", "object"]},
    )
    try:
        config.get_futures_order_flow_units_config()
    except RuntimeError as exc:
        assert str(exc) == "FUTURES_ORDER_FLOW_UNITS must be an object"
    else:
        raise AssertionError("non-object unit map must be rejected")


def test_futures_order_flow_units_are_not_kept_as_json_environment_string():
    values = json.loads(
        (Path(config.BASE_DIR) / "config" / "settings.json").read_text(encoding="utf-8")
    )
    assert isinstance(values["FUTURES_ORDER_FLOW_UNITS"], dict)
    assert "PILUITUS_FUTURES_ORDER_FLOW_UNITS_JSON" not in values


def test_futures_paper_auto_starts_after_data_warmup_and_legacy_ai_settings_are_absent():
    values = json.loads((Path(config.BASE_DIR) / "config" / "settings.json").read_text(encoding="utf-8"))
    paper = values["FUTURES_PAPER"]
    market = values["FUTURES_MARKET_DATA"]
    assert paper["enabled"] is True
    assert market["auto_start_paper"] is True
    assert market["auto_start_min_strategy_contracts"] == 1
    assert market["paper_soak_min_contracts"] == 1
    assert paper["broker_commission"]["rate"] == "0.0001"
    assert paper["broker_commission"]["source"] == "FINAM_TARIFF_STRATEG_USER_PROVIDED"
    for profiles in (paper["execution_profiles"], paper["exit_profiles"]):
        assert profiles
        assert all(profile["provisional"] is True for profile in profiles.values())
        assert all(profile["verified"] is False for profile in profiles.values())
    assert "VLLM_ENDPOINT" not in values
    assert "PILUITUS_AI_WORKERS" not in values
    assert "PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO" not in values



def test_futures_env_example_requires_only_finam_token():
    example = (
        Path(config.BASE_DIR) / ".env.example"
    ).read_text(encoding="utf-8")
    keys = [
        line.split("=", 1)[0].strip()
        for line in example.splitlines()
        if line.strip() and not line.lstrip().startswith("#") and "=" in line
    ]
    assert keys == ["FINAM_TOKEN"]
    assert "FINAM_PASSWORD" not in example
    assert "REDIS_PASSWORD" not in example

def test_futures_catalog_metadata_refresh_is_separate_from_frequent_session_refresh():
    values = json.loads(
        (Path(config.BASE_DIR) / "config" / "settings.json").read_text(encoding="utf-8")
    )
    market = values["FUTURES_MARKET_DATA"]
    assert market["metadata_refresh_interval_sec"] >= 21_600
    assert market["session_refresh_interval_sec"] == 300


def test_futures_runtime_tuning_and_account_mode_are_explicit_in_central_config():
    values = json.loads(
        (Path(config.BASE_DIR) / "config" / "settings.json").read_text(encoding="utf-8")
    )
    market = values["FUTURES_MARKET_DATA"]
    assert market["queue_put_timeout_sec"] == 1.0
    assert values["FINAM_ASSET_SCHEDULE_CACHE_SEC"] == "300"
    assert values["FINAM_WS_PING_INTERVAL_SEC"] == "20"
    assert values["FINAM_WS_PING_TIMEOUT_SEC"] == "30"
    assert values["FINAM_ACCOUNT_ID"] == ""
    assert values["APP_HOST"] == "0.0.0.0"
    assert config.Settings.APP_HOST == "0.0.0.0"
    assert values["FUTURES_FINAM_DEMO"] is False
    assert "FINAM_DEMO" not in values
    assert "FINAM_METADATA_REQUEST_INTERVAL_SEC" not in values
    assert config.get_futures_finam_demo() is False
    assert config.Settings.FINAM_DEMO is False

def test_futures_settings_do_not_require_redis_or_unused_reload_switches():
    values = json.loads(
        (Path(config.BASE_DIR) / "config" / "settings.json").read_text(encoding="utf-8")
    )
    assert not any(key.startswith("REDIS_") for key in values)
    assert "APP_RELOAD" not in values

