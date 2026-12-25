import pytest

from strategy.signal_execution_sync import reconcile_signal_execution_updates


class Tracker:
    def __init__(self, result=False):
        self.result = result
        self.calls = []

    def update_execution_result(self, candidate_id, *, execution_status, expected_verdict_id, expected_ticker=None):
        self.calls.append((candidate_id, execution_status, expected_verdict_id, expected_ticker))
        return self.result


class Archive:
    def __init__(self, result=True):
        self.result = result
        self.calls = []

    async def update_execution_result(self, candidate_id, *, expected_verdict_id, execution_status, expected_ticker=None):
        self.calls.append((candidate_id, expected_verdict_id, execution_status, expected_ticker))
        return self.result


def verdict(candidate="candidate-1", verdict_id="verdict-1", status="OPENED"):
    return {
        "shadow_candidate_id": candidate,
        "verdict_id": verdict_id,
        "execution_status": status,
    }


@pytest.mark.asyncio
async def test_reconcile_completed_candidate_through_durable_shadow_archive():
    tracker = Tracker(result=False)
    archive = Archive(result=True)
    history = [verdict()]

    result = await reconcile_signal_execution_updates(
        verdict_history=history, shadow_tracker=tracker, shadow_archive=archive,
    )

    assert result == {"scanned": 1, "reconciled": 1, "missing": 0, "invalid": 0}
    assert tracker.calls == [("candidate-1", "OPENED", "verdict-1", None)]
    assert archive.calls == [("candidate-1", "verdict-1", "OPENED", None)]


@pytest.mark.asyncio
async def test_reconcile_pending_candidate_updates_tracker_and_archive():
    tracker = Tracker(result=True)
    archive = Archive(result=True)

    result = await reconcile_signal_execution_updates(
        verdict_history=[verdict(status="PENDING")],
        shadow_tracker=tracker,
        shadow_archive=archive,
    )

    assert result == {"scanned": 1, "reconciled": 1, "missing": 0, "invalid": 0}
    assert tracker.calls == [("candidate-1", "PENDING", "verdict-1", None)]
    assert archive.calls == [("candidate-1", "verdict-1", "PENDING", None)]


@pytest.mark.asyncio
async def test_reconcile_rejects_missing_identity_and_unknown_status():
    tracker = Tracker()
    archive = Archive()

    result = await reconcile_signal_execution_updates(
        verdict_history=[
            verdict(verdict_id=""),
            verdict(status="UNKNOWN"),
            verdict(candidate=""),
        ],
        shadow_tracker=tracker,
        shadow_archive=archive,
    )

    assert result == {"scanned": 2, "reconciled": 0, "missing": 0, "invalid": 2}
    assert tracker.calls == []
    assert archive.calls == []


@pytest.mark.asyncio
async def test_reconcile_reports_evicted_or_unmatched_candidate_without_guessing():
    tracker = Tracker(result=False)
    archive = Archive(result=False)

    result = await reconcile_signal_execution_updates(
        verdict_history=[verdict()],
        shadow_tracker=tracker,
        shadow_archive=archive,
    )

    assert result == {"scanned": 1, "reconciled": 0, "missing": 1, "invalid": 0}
