from futures.research import FuturesResearchObservation
import pytest

from futures.paper_worker import FuturesPaperWorker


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
