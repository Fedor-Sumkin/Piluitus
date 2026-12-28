"""Validated TOML configuration for the independent Guardian process."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit
import ipaddress
import tomllib


@dataclass(frozen=True, slots=True)
class TriggerConfig:
    no_trades_enabled: bool = True
    no_trades_threshold_minutes: int = 120
    require_market_open: bool = True
    require_fresh_market_data: bool = True
    loss_streak_3_action: str = "log_only"
    loss_streak_5_action: str = "log_only"
    total_loss_action: str = "log_only"
    protective_timeout_seconds: int = 600
    protective_timeout_enforcement: str = "disabled"


@dataclass(frozen=True, slots=True)
class SafetyConfig:
    live_trading_allowed: bool = False
    state_integrity_checks: bool = True
    process_watchdog: bool = True
    emergency_shutdown: bool = True
    process_control_enabled: bool = False


@dataclass(frozen=True, slots=True)
class AutomationConfig:
    incident_bundles_enabled: bool = True
    upload_incidents_enabled: bool = False
    market_disconnect_grace_seconds: int = 30


@dataclass(frozen=True, slots=True)
class GuardianConfig:
    mode: str = "paper_diagnostic"
    database_path: str = "guardian_data/guardian.sqlite3"
    telemetry_path: str = "guardian_data/telemetry.json"
    control_url: str = "http://127.0.0.1:8000"
    poll_interval_seconds: int = 5
    max_repair_attempts: int = 3
    triggers: TriggerConfig = TriggerConfig()
    safety: SafetyConfig = SafetyConfig()
    automation: AutomationConfig = AutomationConfig()


def _strict_bool(value: object, name: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{name} must be a TOML boolean")
    return value


def _positive_int(value: object, name: str, *, minimum: int = 1) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ValueError(f"{name} must be an integer >= {minimum}")
    return value


def load_config(path: str | Path) -> GuardianConfig:
    """Load and validate config; reject unsafe or unknown operating modes."""
    config_path = Path(path).expanduser().resolve()
    with config_path.open("rb") as stream:
        raw = tomllib.load(stream)

    mode = raw.get("mode", "paper_diagnostic")
    if mode != "paper_diagnostic":
        raise ValueError("Guardian supports only mode='paper_diagnostic'")

    storage = raw.get("storage", {})
    runtime = raw.get("runtime", {})
    telemetry = raw.get("telemetry", {})
    trigger_raw = raw.get("triggers", {})
    safety_raw = raw.get("safety", {})
    control_raw = raw.get("control", {})
    automation_raw = raw.get("automation", {})
    if not all(isinstance(section, dict) for section in (storage, runtime, telemetry, trigger_raw, safety_raw, control_raw, automation_raw)):
        raise ValueError("Guardian configuration sections must be TOML tables")

    triggers = TriggerConfig(
        no_trades_enabled=_strict_bool(trigger_raw.get("no_trades_enabled", True), "triggers.no_trades_enabled"),
        no_trades_threshold_minutes=_positive_int(
            trigger_raw.get("no_trades_threshold_minutes", 120),
            "triggers.no_trades_threshold_minutes",
        ),
        require_market_open=_strict_bool(trigger_raw.get("require_market_open", True), "triggers.require_market_open"),
        require_fresh_market_data=_strict_bool(trigger_raw.get("require_fresh_market_data", True), "triggers.require_fresh_market_data"),
        loss_streak_3_action=str(trigger_raw.get("loss_streak_3_action", "log_only")),
        loss_streak_5_action=str(trigger_raw.get("loss_streak_5_action", "log_only")),
        total_loss_action=str(trigger_raw.get("total_loss_action", "log_only")),
        protective_timeout_seconds=_positive_int(
            trigger_raw.get("protective_timeout_seconds", 600),
            "triggers.protective_timeout_seconds",
        ),
        protective_timeout_enforcement=str(
            trigger_raw.get("protective_timeout_enforcement", "disabled")
        ),
    )
    for name, action in (
        ("loss_streak_3_action", triggers.loss_streak_3_action),
        ("loss_streak_5_action", triggers.loss_streak_5_action),
        ("total_loss_action", triggers.total_loss_action),
    ):
        if action != "log_only":
            raise ValueError(f"triggers.{name} must be 'log_only' in paper_diagnostic mode")
    if triggers.protective_timeout_enforcement != "disabled":
        raise ValueError("protective timeout enforcement must remain disabled in diagnostic mode")

    safety = SafetyConfig(
        live_trading_allowed=_strict_bool(safety_raw.get("live_trading_allowed", False), "safety.live_trading_allowed"),
        state_integrity_checks=_strict_bool(safety_raw.get("state_integrity_checks", True), "safety.state_integrity_checks"),
        process_watchdog=_strict_bool(safety_raw.get("process_watchdog", True), "safety.process_watchdog"),
        emergency_shutdown=_strict_bool(safety_raw.get("emergency_shutdown", True), "safety.emergency_shutdown"),
        process_control_enabled=_strict_bool(safety_raw.get("process_control_enabled", False), "safety.process_control_enabled"),
    )
    if safety.live_trading_allowed is not False:
        raise ValueError("Guardian must never enable LIVE trading")
    if not all((safety.state_integrity_checks, safety.process_watchdog, safety.emergency_shutdown)):
        raise ValueError("critical Guardian safety controls cannot be disabled")

    database_path = str(storage.get("database_path", "guardian_data/guardian.sqlite3")).strip()
    if not database_path:
        raise ValueError("storage.database_path must not be empty")
    telemetry_path = str(telemetry.get("snapshot_path", "guardian_data/telemetry.json")).strip()
    if not telemetry_path:
        raise ValueError("telemetry.snapshot_path must not be empty")
    control_url = str(control_raw.get("base_url", "http://127.0.0.1:8000")).strip().rstrip("/")
    parsed = urlsplit(control_url)
    if parsed.scheme != "http" or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError("control.base_url must be a plain local HTTP URL")
    try:
        loopback = parsed.hostname.lower() == "localhost" or ipaddress.ip_address(parsed.hostname).is_loopback
    except ValueError:
        loopback = False
    if not loopback or parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise ValueError("control.base_url must target localhost/loopback without a path")
    automation = AutomationConfig(
        incident_bundles_enabled=_strict_bool(automation_raw.get("incident_bundles_enabled", True), "automation.incident_bundles_enabled"),
        upload_incidents_enabled=_strict_bool(automation_raw.get("upload_incidents_enabled", False), "automation.upload_incidents_enabled"),
        market_disconnect_grace_seconds=_positive_int(
            automation_raw.get("market_disconnect_grace_seconds", 30),
            "automation.market_disconnect_grace_seconds",
        ),
    )
    return GuardianConfig(
        mode=mode,
        database_path=database_path,
        telemetry_path=telemetry_path,
        control_url=control_url,
        poll_interval_seconds=_positive_int(
            runtime.get("poll_interval_seconds", 5), "runtime.poll_interval_seconds"
        ),
        max_repair_attempts=_positive_int(
            runtime.get("max_repair_attempts", 3), "runtime.max_repair_attempts"
        ),
        triggers=triggers,
        safety=safety,
        automation=automation,
    )
