from concurrent.futures import ThreadPoolExecutor
import pytest
from futures.paper_control import FuturesPaperOperatorControl

def ready():
    return {"status": "READY_FOR_EXPLICIT_START", "enabled": True, "ready_contract_count": 1}

def test_starts_disarmed_and_never_claims_execution():
    state = FuturesPaperOperatorControl().status()
    assert state["armed"] is False
    assert state["execution_started"] is False
    assert state["execution_routed"] is False
    assert state["restart_behavior"] == "DISARMED"

@pytest.mark.parametrize("readiness", [{"status":"DISABLED","enabled":False,"ready_contract_count":0}, {"status":"BLOCKED","enabled":True,"ready_contract_count":0}, {"status":"READY_FOR_EXPLICIT_START","enabled":False,"ready_contract_count":1}])
def test_arm_fails_closed(readiness):
    control = FuturesPaperOperatorControl()
    with pytest.raises(ValueError):
        control.arm(readiness, changed_at="2026-12-08T10:00:00+00:00")
    assert control.status()["armed"] is False

def test_arm_disarm_do_not_route():
    control = FuturesPaperOperatorControl()
    armed = control.arm(ready(), changed_at="2026-12-08T10:00:00+00:00")
    assert armed["status"] == "ARMED_NOT_ROUTED"
    assert armed["execution_started"] is False and armed["execution_routed"] is False
    assert control.disarm(changed_at="2026-12-08T10:01:00+00:00")["armed"] is False
    assert control.disarm(changed_at="2026-12-08T10:02:00+00:00")["armed"] is False

def test_concurrent_disarm_leaves_disarmed():
    control = FuturesPaperOperatorControl()
    control.arm(ready(), changed_at="2026-12-08T10:00:00+00:00")
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(lambda i: control.disarm(changed_at=f"2026-12-08T10:0{i}:00+00:00"), range(4)))
    assert control.status()["armed"] is False


@pytest.mark.parametrize("ready_count", ["1", "01", True, False, 1.0, None, [], {}, 0, -1])
def test_arm_requires_literal_positive_integer_ready_count(ready_count):
    control = FuturesPaperOperatorControl()
    readiness = ready()
    readiness["ready_contract_count"] = ready_count
    with pytest.raises(ValueError, match="NO_PAPER_READY_CONTRACTS"):
        control.arm(readiness, changed_at="2026-12-08T10:00:00+00:00")
    assert control.status()["armed"] is False


@pytest.mark.parametrize("readiness", [None, [], "READY", 1])
def test_arm_rejects_non_mapping_readiness(readiness):
    control = FuturesPaperOperatorControl()
    with pytest.raises(ValueError, match="READINESS_INVALID"):
        control.arm(readiness, changed_at="2026-12-08T10:00:00+00:00")
    assert control.status()["armed"] is False


@pytest.mark.parametrize("changed_at", [None, "", "   ", 1])
def test_arm_requires_non_empty_operator_timestamp(changed_at):
    control = FuturesPaperOperatorControl()
    with pytest.raises(ValueError, match="TIMESTAMP_REQUIRED"):
        control.arm(ready(), changed_at=changed_at)
    assert control.status()["armed"] is False



@pytest.mark.parametrize("changed_at", [None, "", "   ", 1])
def test_disarm_requires_non_empty_operator_timestamp_without_state_change(changed_at):
    control = FuturesPaperOperatorControl()
    control.arm(ready(), changed_at="2026-12-08T10:00:00+00:00")
    with pytest.raises(ValueError, match="TIMESTAMP_REQUIRED"):
        control.disarm(changed_at=changed_at)
    assert control.status()["armed"] is True
    assert control.status()["changed_at"] == "2026-12-08T10:00:00+00:00"
