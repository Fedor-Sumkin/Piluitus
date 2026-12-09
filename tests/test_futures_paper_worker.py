from futures.research import FuturesResearchObservation
import pytest
from futures.paper_worker import FuturesPaperWorker

def obs(status="SHADOW_READY"):
    return FuturesResearchObservation("SI-3.27", status, "TEST", 0, None, None, None)

def ready():
    return {"status":"READY_FOR_EXPLICIT_START","enabled":True,"ready_contract_count":1}

def test_worker_starts_stopped_and_never_routes():
    state=FuturesPaperWorker().status()
    assert state["running"] is False
    assert state["execution_routed"] is False
    assert state["restart_behavior"] == "STOPPED"

def test_start_requires_permission_and_readiness():
    worker=FuturesPaperWorker()
    with pytest.raises(ValueError, match="PERMISSION"):
        worker.start(armed=False, readiness=ready(), processor=lambda x: None, started_at="now")
    with pytest.raises(ValueError, match="READINESS"):
        worker.start(armed=True, readiness={"status":"BLOCKED"}, processor=lambda x: None, started_at="now")

def test_only_shadow_ready_is_processed_and_stats_are_counted():
    worker=FuturesPaperWorker()
    calls=[]
    worker.start(armed=True, readiness=ready(), processor=lambda x: calls.append(x) or {"status":"PAPER_FILLED"}, started_at="now")
    worker.process_observation(obs("BLOCKED"))
    worker.process_observation(obs())
    state=worker.status()
    assert len(calls)==1
    assert state["counts"]["observations_seen"]==2
    assert state["counts"]["signals_processed"]==1
    assert state["counts"]["paper_filled"]==1

def test_stop_is_idempotent_and_disables_processing():
    worker=FuturesPaperWorker()
    calls=[]
    worker.start(armed=True, readiness=ready(), processor=lambda x: calls.append(x), started_at="now")
    worker.stop(stopped_at="later")
    worker.stop(stopped_at="later-again")
    worker.process_observation(obs())
    assert calls==[]
    assert worker.status()["running"] is False

def test_processor_error_is_counted():
    worker=FuturesPaperWorker()
    worker.start(armed=True, readiness=ready(), processor=lambda x: 1/0, started_at="now")
    assert worker.process_observation(obs()) is None
    assert worker.status()["counts"]["errors"]==1


def test_position_manager_runs_even_when_observation_is_not_entry_ready():
    from futures.research import FuturesResearchObservation
    worker = FuturesPaperWorker()
    calls = []
    worker.start(
        armed=True,
        readiness=ready(),
        processor=lambda item: {"status": "PAPER_FILLED"},
        position_manager=lambda item: calls.append(item) or {"status": "MANAGED"},
        started_at="now",
    )
    blocked = FuturesResearchObservation("SI-3.27", "WAITING", "not ready", 0, None, None, None)
    worker.process_observation(blocked)
    assert len(calls) == 1
    assert worker.status()["counts"]["position_checks"] == 1
    assert worker.status()["counts"]["signals_processed"] == 0
