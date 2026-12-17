"""Central, Futures-only runtime configuration.

Non-secret values live in config/settings.json (or an ignored local override).
Credentials are read exclusively from process environment / .env.
"""
from __future__ import annotations

import copy
import json
import os
import re
from pathlib import Path
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent
ENV_PATH = BASE_DIR / ".env"
load_dotenv(dotenv_path=ENV_PATH)

SETTINGS_FILE = BASE_DIR / "config" / "settings.json"
LOCAL_SETTINGS_FILE = BASE_DIR / "config" / "settings.local.json"

try:
    with SETTINGS_FILE.open("r", encoding="utf-8") as stream:
        _SETTINGS_VALUES = json.load(stream)
    if not isinstance(_SETTINGS_VALUES, dict):
        raise ValueError("root value must be a JSON object")
except FileNotFoundError:
    _SETTINGS_VALUES = {}
except (OSError, json.JSONDecodeError, ValueError) as exc:
    raise RuntimeError(f"Cannot load configuration {SETTINGS_FILE}: {exc}") from exc

try:
    if LOCAL_SETTINGS_FILE.exists():
        with LOCAL_SETTINGS_FILE.open("r", encoding="utf-8") as stream:
            _LOCAL_SETTINGS_VALUES = json.load(stream)
        if not isinstance(_LOCAL_SETTINGS_VALUES, dict):
            raise ValueError("local settings root value must be a JSON object")
        _SETTINGS_VALUES.update(_LOCAL_SETTINGS_VALUES)
except (OSError, json.JSONDecodeError, ValueError) as exc:
    raise RuntimeError(f"Cannot load local configuration {LOCAL_SETTINGS_FILE}: {exc}") from exc

_SECRET_ENV_NAME = re.compile(
    r"(?:^|_)(?:TOKEN|PASSWORD|SECRET|API_KEY|PRIVATE_KEY|CLIENT_SECRET)(?:_|$)", re.I
)


def _get_config_value(name: str, default: object = None) -> str | object:
    """Resolve ordinary settings from JSON; secret-shaped keys are env-only."""
    key = str(name)
    if _SECRET_ENV_NAME.search(key):
        return os.environ.get(key, default)
    if key in os.environ:  # temporary compatibility with existing deployments
        return os.environ[key]
    configured = _SETTINGS_VALUES.get(key)
    if configured is not None and str(configured) != "":
        return str(configured)
    return default


def get_setting(name: str, default: object = None) -> str | object:
    return _get_config_value(name, default)


def get_futures_finam_demo() -> bool:
    """Select the account context for Futures read-only metadata discovery."""
    value = _get_config_value("FUTURES_FINAM_DEMO", False)
    if isinstance(value, bool):
        return value
    normalized = str(value).strip().lower()
    if normalized in {"1", "true", "yes", "on"}:
        return True
    if normalized in {"0", "false", "no", "off", ""}:
        return False
    raise RuntimeError("FUTURES_FINAM_DEMO must be a boolean")


def get_futures_paper_config() -> dict[str, object]:
    value = _SETTINGS_VALUES.get("FUTURES_PAPER", {})
    if not isinstance(value, dict):
        raise RuntimeError("FUTURES_PAPER must be an object")
    return copy.deepcopy(value)


def get_futures_order_flow_units_config() -> dict[str, object]:
    """Return structured, non-secret Order Flow unit mappings from central config."""
    value = _SETTINGS_VALUES.get("FUTURES_ORDER_FLOW_UNITS", {})
    if not isinstance(value, dict):
        raise RuntimeError("FUTURES_ORDER_FLOW_UNITS must be an object")
    return copy.deepcopy(value)


def get_futures_session_config() -> dict[str, object]:
    value = _SETTINGS_VALUES.get("FUTURES_SESSIONS", {})
    if not isinstance(value, dict):
        raise RuntimeError("FUTURES_SESSIONS must be an object")
    return copy.deepcopy(value)


def get_futures_market_data_config() -> dict[str, object]:
    value = _SETTINGS_VALUES.get("FUTURES_MARKET_DATA", {})
    if not isinstance(value, dict):
        raise RuntimeError("FUTURES_MARKET_DATA must be an object")
    return copy.deepcopy(value)


def resolve_paper_book_size_unit(requested_unit: object, evidence_source: object) -> str:
    """Fail closed unless a supported external source accompanies an explicit unit."""
    requested = str(requested_unit or "unknown").strip().lower()
    evidence = str(evidence_source or "").strip().upper()
    if evidence == "DISABLED":
        return "unknown"
    if requested in {"lots", "unknown", "auto", ""} and evidence == "FINAM_SUPPORT":
        return "lots"
    if requested == "lots" and evidence in {"BROKER_EXPORT", "CONTROLLED_RECONCILIATION"}:
        return "lots"
    if requested == "shares" and evidence in {"BROKER_EXPORT", "CONTROLLED_RECONCILIATION"}:
        return "shares"
    return "unknown"


PAPER_BOOK_SIZE_UNIT_EVIDENCE_DEFAULT = "FINAM_SUPPORT"

_project_root_value = str(_get_config_value("PILUITUS_PROJECT_ROOT", "") or "").strip()
PROJECT_ROOT = Path(_project_root_value).expanduser() if _project_root_value else BASE_DIR
if not PROJECT_ROOT.is_absolute():
    PROJECT_ROOT = BASE_DIR / PROJECT_ROOT
PROJECT_ROOT = PROJECT_ROOT.resolve()

LOG_REDACT_TELEGRAM_ID = str(_get_config_value("PILUITUS_LOG_REDACT_TELEGRAM_ID", "true")).lower() in {"1", "true", "yes", "on"}
LOG_REDACT_PROJECT_PATH = str(_get_config_value("PILUITUS_LOG_REDACT_PROJECT_PATH", "true")).lower() in {"1", "true", "yes", "on"}


class Settings:
    """Futures runtime settings; Redis values remain optional legacy defaults."""

    APP_HOST = str(_get_config_value("APP_HOST", "0.0.0.0"))
    APP_PORT = int(_get_config_value("APP_PORT", "5813"))
    RELOAD = False
    # Keep compatibility consumers aligned with the single Futures account-mode setting.
    FINAM_DEMO = get_futures_finam_demo()
    REDIS_HOST = str(_get_config_value("REDIS_HOST", "localhost"))
    REDIS_PORT = int(_get_config_value("REDIS_PORT", "6379"))
    REDIS_DB = int(_get_config_value("REDIS_DB", "0"))
    # Optional legacy db_manager compatibility; isolated Futures app does not use Redis.
    REDIS_PASSWORD = str(_get_config_value("REDIS_PASSWORD", "") or "") or None
    PAPER_TRADING = False
