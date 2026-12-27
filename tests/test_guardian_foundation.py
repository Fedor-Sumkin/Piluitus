"""Tests for the isolated Guardian foundation; no trading runtime is imported."""
from __future__ import annotations

import os
from pathlib import Path

import pytest

from guardian.config import load_config
from guardian.models import GuardianState, ProcessState
from guardian.process import observe_process
from guardian.state_machine import GuardianStateMachine, InvalidTransition
from guardian.state_store import GuardianStateStore


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_default_config_is_paper_diagnostic_and_fail_safe() -> None:
    config = load_config(PROJECT_ROOT / "guardian.toml")
    assert config.mode == "paper_diagnostic"
    assert config.triggers.no_trades_threshold_minutes == 120
    assert config.triggers.loss_streak_3_action == "log_only"
    assert config.triggers.loss_streak_5_action == "log_only"
    assert config.triggers.total_loss_action == "log_only"
    assert config.triggers.protective_timeout_enforcement == "disabled"
    assert config.safety.live_trading_allowed is False
    assert config.safety.state_integrity_checks
    assert config.safety.process_watchdog
    assert config.safety.emergency_shutdown


def test_config_rejects_live_and_disabling_critical_safety(tmp_path: Path) -> None:
    unsafe = tmp_path / "unsafe.toml"
    unsafe.write_text('[safety]\nlive_trading_allowed = true\n', encoding="utf-8")
    with pytest.raises(ValueError, match="never enable LIVE"):
        load_config(unsafe)

    unsafe.write_text('[safety]\nemergency_shutdown = false\n', encoding="utf-8")
    with pytest.raises(ValueError, match="critical Guardian safety"):
        load_config(unsafe)



def test_config_rejects_non_boolean_safety_values(tmp_path: Path) -> None:
    unsafe = tmp_path / "unsafe.toml"
    unsafe.write_text('[safety]\\nlive_trading_allowed = "false"\\n', encoding="utf-8")
    with pytest.raises(ValueError, match="TOML boolean"):
        load_config(unsafe)

def test_config_rejects_enforced_diagnostic_protections(tmp_path: Path) -> None:
    unsafe = tmp_path / "unsafe.toml"
    unsafe.write_text('[triggers]\nloss_streak_3_action = "stop"\n', encoding="utf-8")
    with pytest.raises(ValueError, match="log_only"):
        load_config(unsafe)


def test_state_store_persists_events_and_values(tmp_path: Path) -> None:
    path = tmp_path / "guardian.sqlite3"
    store = GuardianStateStore(path)
    event_id = store.append_event("guardian.started", {"pid": 123}, incident_id="inc-1")
    store.set_value("state", {"name": "observing"})

    reopened = GuardianStateStore(path)
    assert reopened.get_value("state") == {"name": "observing"}
    events = reopened.list_events(incident_id="inc-1")
    assert len(events) == 1
    assert events[0]["id"] == event_id
    assert events[0]["payload"] == {"pid": 123}


def test_state_store_rejects_non_json_numbers(tmp_path: Path) -> None:
    store = GuardianStateStore(tmp_path / "guardian.sqlite3")
    with pytest.raises(ValueError):
        store.append_event("bad", {"value": float("nan")})


def test_state_machine_requires_explicit_safe_transitions() -> None:
    machine = GuardianStateMachine()
    machine.transition(GuardianState.OBSERVING)
    machine.transition(GuardianState.INCIDENT_OPEN)
    with pytest.raises(InvalidTransition):
        machine.transition(GuardianState.READY_FOR_RECOVERY)
    machine.transition(GuardianState.SAFE_HALT)
    machine.transition(GuardianState.STOPPED)
    with pytest.raises(InvalidTransition):
        machine.transition(GuardianState.OBSERVING)


def test_process_observer_reports_current_process_without_mutation() -> None:
    observation = observe_process(os.getpid())
    assert observation.state == ProcessState.RUNNING
    assert observation.pid == os.getpid()


def test_process_observer_validates_pid() -> None:
    with pytest.raises(ValueError):
        observe_process(0)


def test_guardian_package_is_separate_from_trading_runtime() -> None:
    source = (PROJECT_ROOT / "guardian" / "__main__.py").read_text(encoding="utf-8")
    assert "import main" not in source
    assert "from main" not in source
    requirements = (PROJECT_ROOT / "requirements.txt").read_text(encoding="utf-8")
    assert "playwright" not in requirements.lower()
