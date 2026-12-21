from futures.research import FuturesResearchObservation
from decimal import Decimal

import pytest

from futures.paper_worker import FuturesPaperWorker
from types import SimpleNamespace


def obs(status="SHADOW_READY", symbol="SI-3.27@RTSX"):
    return FuturesResearchObservation(symbol, status, "TEST", 0, None, None, None)


def ready():
    return {"status": "READY_FOR_EXPLICIT_START", "enabled": True, "ready_contract_count": 1}


def test_worker_starts_stopped_and_never_routes():
    state = FuturesPaperWorker().status()
    assert state["running"] is False
    assert state["execution_routed"] is False
    assert state["restart_behavior"] == "STOPPED"


def test_start_requires_permission_readiness_and_position_manager():
    worker = FuturesPaperWorker()
    with pytest.raises(ValueError, match="PAPER_POSITION_MANAGER_NOT_AVAILABLE"):
        worker.start(armed=True, readiness=ready(), processor=lambda x: None, started_at="now")
    with pytest.raises(ValueError, match="PERMISSION"):
        worker.start(armed=False, readiness=ready(), processor=lambda x: None,
                     position_manager=lambda x: {"status": "NO_OPEN_POSITION"}, started_at="now")
    with pytest.raises(ValueError, match="READINESS"):
        worker.start(armed=True, readiness={"status": "BLOCKED"}, processor=lambda x: None,
                     position_manager=lambda x: {"status": "NO_OPEN_POSITION"}, started_at="now")


def test_only_first_shadow_ready_update_in_episode_is_processed():
    worker = FuturesPaperWorker()
    calls = []
    worker.start(armed=True, readiness=ready(),
                 processor=lambda item: calls.append(item) or {"status": "PAPER_FILLED"},
                 position_manager=lambda item: {"status": "NO_OPEN_POSITION"}, started_at="now")
    worker.process_observation(obs("BLOCKED"))
    worker.process_observation(obs())
    worker.process_observation(obs())
    state = worker.status()
    assert len(calls) == 1
    assert state["counts"]["observations_seen"] == 3
    assert state["counts"]["signals_processed"] == 1
    assert state["counts"]["paper_filled"] == 1
    assert state["counts"]["ready_updates_deduplicated"] == 1
    worker.process_observation(obs("OBSERVE"))
    worker.process_observation(obs())
    assert len(calls) == 2


def test_position_manager_error_blocks_entry_processor():
    worker = FuturesPaperWorker()
    calls = []
    def fail(_):
        raise RuntimeError("exit failure")
    worker.start(armed=True, readiness=ready(),
                 processor=lambda item: calls.append(item) or {"status": "PAPER_FILLED"},
                 position_manager=fail, started_at="now")
    assert worker.process_observation(obs()) is None
    state = worker.status()
    assert calls == []
    assert state["counts"]["position_management_errors"] == 1
    assert state["counts"]["entry_blocked_by_position_manager"] == 1
    assert state["counts"]["signals_processed"] == 0


@pytest.mark.parametrize("managed_status", [
    "BLOCKED", "ERROR", "EXIT_FILLED", "EXIT_PARTIAL_OR_PENDING",
    "ENTRY_BLOCKED_POSITION_MANAGEMENT",
])
def test_non_managed_position_status_blocks_new_entry(managed_status):
    worker = FuturesPaperWorker()
    calls = []
    worker.start(armed=True, readiness=ready(),
                 processor=lambda item: calls.append(item) or {"status": "PAPER_FILLED"},
                 position_manager=lambda item: {"status": managed_status, "filled_quantity": 1},
                 started_at="now")
    assert worker.process_observation(obs()) is None
    assert calls == []
    assert worker.status()["counts"]["entry_blocked_by_position_manager"] == 1


def test_stop_is_idempotent_and_disables_processing():
    worker = FuturesPaperWorker()
    calls = []
    worker.start(armed=True, readiness=ready(),
                 processor=lambda x: calls.append(x),
                 position_manager=lambda x: {"status": "NO_OPEN_POSITION"}, started_at="now")
    worker.stop(stopped_at="later")
    worker.stop(stopped_at="later-again")
    worker.process_observation(obs())
    assert calls == []
    assert worker.status()["running"] is False


def test_processor_error_is_counted():
    worker = FuturesPaperWorker()
    worker.start(armed=True, readiness=ready(), processor=lambda x: 1 / 0,
                 position_manager=lambda x: {"status": "NO_OPEN_POSITION"}, started_at="now")
    assert worker.process_observation(obs()) is None
    assert worker.status()["counts"]["errors"] == 1


def test_position_manager_runs_even_when_observation_is_not_entry_ready():
    worker = FuturesPaperWorker()
    calls = []
    worker.start(armed=True, readiness=ready(),
                 processor=lambda item: {"status": "PAPER_FILLED"},
                 position_manager=lambda item: calls.append(item) or {"status": "NO_OPEN_POSITION"},
                 started_at="now")
    blocked = FuturesResearchObservation("SI-3.27@RTSX", "WAITING", "not ready", 0, None, None, None)
    worker.process_observation(blocked)
    assert len(calls) == 1
    assert worker.status()["counts"]["position_checks"] == 1
    assert worker.status()["counts"]["signals_processed"] == 0



@pytest.mark.parametrize("ready_count", ["1", "01", True, False, 1.0, None, [], {}])
def test_start_rejects_non_integer_ready_contract_counts(ready_count):
    worker = FuturesPaperWorker()
    readiness = ready()
    readiness["ready_contract_count"] = ready_count
    with pytest.raises(ValueError, match="NO_PAPER_READY_CONTRACTS"):
        worker.start(
            armed=True, readiness=readiness, processor=lambda x: None,
            position_manager=lambda x: {"status": "NO_OPEN_POSITION"},
            started_at="now",
        )
    assert worker.status()["running"] is False


@pytest.mark.parametrize("armed", [1, "true", "yes", None])
def test_start_requires_literal_operator_permission(armed):
    worker = FuturesPaperWorker()
    with pytest.raises(ValueError, match="PERMISSION"):
        worker.start(
            armed=armed, readiness=ready(), processor=lambda x: None,
            position_manager=lambda x: {"status": "NO_OPEN_POSITION"},
            started_at="now",
        )
    assert worker.status()["running"] is False


def test_start_rejects_invalid_readiness_object_and_empty_timestamp():
    worker = FuturesPaperWorker()
    with pytest.raises(ValueError, match="READINESS_INVALID"):
        worker.start(
            armed=True, readiness=None, processor=lambda x: None,
            position_manager=lambda x: {"status": "NO_OPEN_POSITION"},
            started_at="now",
        )
    with pytest.raises(ValueError, match="TIMESTAMP_REQUIRED"):
        worker.start(
            armed=True, readiness=ready(), processor=lambda x: None,
            position_manager=lambda x: {"status": "NO_OPEN_POSITION"},
            started_at=" ",
        )
    assert worker.status()["running"] is False


def test_start_rejects_zero_or_negative_ready_contract_counts():
    worker = FuturesPaperWorker()
    for count in (0, -1):
        readiness = ready()
        readiness["ready_contract_count"] = count
        with pytest.raises(ValueError, match="NO_PAPER_READY_CONTRACTS"):
            worker.start(
                armed=True, readiness=readiness, processor=lambda x: None,
                position_manager=lambda x: {"status": "NO_OPEN_POSITION"},
                started_at="now",
            )
    assert worker.status()["running"] is False



def test_configured_latency_waits_for_a_post_deadline_book_and_reports_actual_delay(monkeypatch):
    monkeypatch.setattr("futures.paper_worker.time.monotonic", lambda: 10.0)
    worker = FuturesPaperWorker()
    calls = []
    worker.start(
        armed=True, readiness=ready(),
        processor=lambda item: calls.append(item) or {"status": "PAPER_FILLED"},
        position_manager=lambda x: {"status": "NO_OPEN_POSITION"},
        execution_latency_ms_by_symbol={"SI-3.27@RTSX": "250"},
        started_at="now",
    )
    pending = worker.process_observation(FuturesResearchObservation(
        "SI-3.27@RTSX", "SHADOW_READY", "TEST", 0, None, None, None,
        received_monotonic=10.0, book_received_monotonic=10.0,
    ))
    assert pending["status"] == "ENTRY_PENDING_LATENCY"
    assert calls == []

    assert worker.process_observation(FuturesResearchObservation(
        "SI-3.27@RTSX", "SHADOW_READY", "TEST", 0, None, None, None,
        received_monotonic=10.2, book_received_monotonic=10.2,
    )) is None
    assert calls == []

    result = worker.process_observation(FuturesResearchObservation(
        "SI-3.27@RTSX", "SHADOW_READY", "TEST", 0, None, None, None,
        received_monotonic=10.31, book_received_monotonic=10.31,
    ))
    assert result["status"] == "PAPER_FILLED"
    assert len(calls) == 1
    assert Decimal("300") < calls[0].execution_latency_ms < Decimal("320")
    assert calls[0].requested_execution_latency_ms == Decimal("250")
    assert calls[0].signal_time is not None
    state = worker.status()
    assert state["counts"]["latency_pending"] == 1
    assert state["counts"]["latency_executed"] == 1
    assert state["pending_entry_symbols"] == []


def test_pending_latency_entry_is_cancelled_when_research_signal_is_invalidated(monkeypatch):
    monkeypatch.setattr("futures.paper_worker.time.monotonic", lambda: 20.0)
    worker = FuturesPaperWorker()
    calls = []
    worker.start(
        armed=True, readiness=ready(),
        processor=lambda item: calls.append(item) or {"status": "PAPER_FILLED"},
        position_manager=lambda x: {"status": "NO_OPEN_POSITION"},
        execution_latency_ms_by_symbol={"SI-3.27@RTSX": "250"},
        started_at="now",
    )
    worker.process_observation(FuturesResearchObservation(
        "SI-3.27@RTSX", "SHADOW_READY", "TEST", 0, None, None, None,
        received_monotonic=20.0, book_received_monotonic=20.0,
    ))
    worker.process_observation(FuturesResearchObservation(
        "SI-3.27@RTSX", "OBSERVE", "SIGNAL_GONE", 0, None, None, None,
        received_monotonic=20.3, book_received_monotonic=20.0,
    ))
    assert calls == []
    state = worker.status()
    assert state["pending_entry_symbols"] == []
    assert state["counts"]["latency_cancelled"] == 1
    assert state["last_result"]["status"] == "ENTRY_CANCELLED_AFTER_LATENCY_WAIT"


def test_pending_latency_entry_expires_without_a_post_latency_book(monkeypatch):
    monkeypatch.setattr("futures.paper_worker.time.monotonic", lambda: 30.0)
    worker = FuturesPaperWorker()
    calls = []
    worker.start(
        armed=True, readiness=ready(),
        processor=lambda item: calls.append(item) or {"status": "PAPER_FILLED"},
        position_manager=lambda x: {"status": "NO_OPEN_POSITION"},
        execution_latency_ms_by_symbol={"SI-3.27@RTSX": "250"},
        started_at="now",
    )
    worker.process_observation(FuturesResearchObservation(
        "SI-3.27@RTSX", "SHADOW_READY", "TEST", 0, None, None, None,
        received_monotonic=30.0, book_received_monotonic=30.0,
    ))
    worker.process_observation(FuturesResearchObservation(
        "SI-3.27@RTSX", "SHADOW_READY", "TEST", 0, None, None, None,
        received_monotonic=31.6, book_received_monotonic=30.0,
    ))
    assert calls == []
    state = worker.status()
    assert state["pending_entry_symbols"] == []
    assert state["counts"]["latency_expired"] == 1
    assert state["last_result"]["status"] == "ENTRY_LATENCY_EXPIRED"

def test_latency_execution_uses_latest_post_deadline_observation(monkeypatch):
    monkeypatch.setattr("futures.paper_worker.time.monotonic", lambda: 10.0)
    worker = FuturesPaperWorker()
    calls = []
    worker.start(
        armed=True, readiness=ready(),
        processor=lambda item: calls.append(item) or {"status": "PAPER_FILLED"},
        position_manager=lambda x: {"status": "NO_OPEN_POSITION"},
        execution_latency_ms_by_symbol={"SI-3.27@RTSX": "250"},
        started_at="now",
    )
    initial = FuturesResearchObservation(
        "SI-3.27@RTSX", "SHADOW_READY", "INITIAL_SIGNAL", 8,
        None, None, SimpleNamespace(setup="BREAKOUT", direction="BUY"),
        received_monotonic=10.0, book_received_monotonic=10.0,
    )
    assert worker.process_observation(initial)["status"] == "ENTRY_PENDING_LATENCY"

    latest = FuturesResearchObservation(
        "SI-3.27@RTSX", "SHADOW_READY", "LATEST_POST_LATENCY_BOOK", 11,
        None, None, SimpleNamespace(setup="BREAKOUT", direction="BUY"),
        received_monotonic=10.31, book_received_monotonic=10.31,
    )
    result = worker.process_observation(latest)

    assert result["status"] == "PAPER_FILLED"
    assert len(calls) == 1
    assert calls[0].reason == "LATEST_POST_LATENCY_BOOK"
    assert calls[0].closed_bar_count == 11
    assert calls[0].signal_time is not None
    assert calls[0].requested_execution_latency_ms == Decimal("250")
    assert Decimal("300") < calls[0].execution_latency_ms < Decimal("320")


def test_changed_ready_scenario_restarts_latency_window_without_sticking_latch(monkeypatch):
    clock_values = iter((20.05, 20.2))
    monkeypatch.setattr("futures.paper_worker.time.monotonic", lambda: next(clock_values, 20.5))
    worker = FuturesPaperWorker()
    calls = []
    worker.start(
        armed=True, readiness=ready(),
        processor=lambda item: calls.append(item) or {"status": "PAPER_FILLED"},
        position_manager=lambda x: {"status": "NO_OPEN_POSITION"},
        execution_latency_ms_by_symbol={"SI-3.27@RTSX": "250"},
        started_at="now",
    )
    first = FuturesResearchObservation(
        "SI-3.27@RTSX", "SHADOW_READY", "OLD_SETUP", 8,
        None, None, SimpleNamespace(setup="BREAKOUT", direction="BUY"),
        received_monotonic=20.0, book_received_monotonic=20.0,
    )
    assert worker.process_observation(first)["status"] == "ENTRY_PENDING_LATENCY"

    replacement = FuturesResearchObservation(
        "SI-3.27@RTSX", "SHADOW_READY", "REPLACEMENT_SETUP", 9,
        None, None, SimpleNamespace(setup="PULLBACK", direction="SELL"),
        received_monotonic=20.2, book_received_monotonic=20.2,
    )
    assert worker.process_observation(replacement)["status"] == "ENTRY_PENDING_LATENCY"
    state = worker.status()
    assert state["counts"]["latency_cancelled"] == 1
    assert state["counts"]["latency_pending"] == 2
    assert state["pending_entry_symbols"] == ["SI-3.27@RTSX"]

    post_deadline = FuturesResearchObservation(
        "SI-3.27@RTSX", "SHADOW_READY", "LATEST_REPLACEMENT_BOOK", 10,
        None, None, SimpleNamespace(setup="PULLBACK", direction="SELL"),
        received_monotonic=20.51, book_received_monotonic=20.51,
    )
    result = worker.process_observation(post_deadline)

    assert result["status"] == "PAPER_FILLED"
    assert len(calls) == 1
    assert calls[0].reason == "LATEST_REPLACEMENT_BOOK"
    assert calls[0].scenario.setup == "PULLBACK"
    assert calls[0].scenario.direction == "SELL"
    assert worker.status()["counts"]["latency_executed"] == 1
    assert worker.status()["pending_entry_symbols"] == []


def test_pause_entries_keeps_position_manager_running_and_blocks_new_entries():
    worker = FuturesPaperWorker()
    entries = []
    managed = []
    worker.start(
        armed=True,
        readiness=ready(),
        processor=lambda item: entries.append(item) or {"status": "PAPER_FILLED"},
        position_manager=lambda item: managed.append(item) or {"status": "NO_OPEN_POSITION"},
        started_at="now",
    )

    paused = worker.pause_entries()
    assert paused["running"] is True
    assert paused["entries_enabled"] is False
    assert paused["position_management_active"] is True

    assert worker.process_observation(obs()) is None
    state = worker.status()
    assert entries == []
    assert len(managed) == 1
    assert state["entries_paused"] is True
    assert state["position_management_active"] is True

    resumed = worker.resume_entries()
    assert resumed["running"] is True
    assert resumed["entries_enabled"] is True
    worker.process_observation(obs("BLOCKED"))
    worker.process_observation(obs())
    assert len(entries) == 1


def test_pause_entries_cancels_pending_latency_entry():
    worker = FuturesPaperWorker()
    worker.start(
        armed=True,
        readiness=ready(),
        processor=lambda item: {"status": "PAPER_FILLED"},
        position_manager=lambda item: {"status": "NO_OPEN_POSITION"},
        execution_latency_ms_by_symbol={"SI-3.27@RTSX": "250"},
        started_at="now",
    )
    from futures.research import FuturesResearchObservation

    pending_observation = FuturesResearchObservation(
        "SI-3.27@RTSX",
        "SHADOW_READY",
        "TEST",
        0,
        None,
        None,
        None,
        received_monotonic=10.0,
        book_received_monotonic=10.0,
    )
    pending = worker.process_observation(pending_observation)
    assert pending["status"] == "ENTRY_PENDING_LATENCY"
    paused = worker.pause_entries()
    assert paused["pending_entries"] == []
    assert paused["counts"]["latency_cancelled"] == 1


def test_resume_entries_requires_running_worker():
    worker = FuturesPaperWorker()
    with pytest.raises(ValueError, match="PAPER_WORKER_NOT_RUNNING"):
        worker.resume_entries()


def test_pause_and_resume_new_entries_does_not_stop_position_manager():
    worker = FuturesPaperWorker()
    processed = []
    managed = []
    worker.start(
        armed=True,
        readiness=ready(),
        processor=lambda item: processed.append(item) or {"status": "PAPER_FILLED"},
        position_manager=lambda item: managed.append(item) or {"status": "NO_OPEN_POSITION"},
        started_at="now",
    )
    worker.pause_entries()
    worker.process_observation(obs("WAITING"))
    worker.process_observation(obs())
    assert processed == []
    assert len(managed) == 2

    worker.resume_entries()
    worker.process_observation(obs("BLOCKED"))
    worker.process_observation(obs())
    assert len(processed) == 1
    assert len(managed) == 4
    assert worker.status()["position_management_active"] is True

