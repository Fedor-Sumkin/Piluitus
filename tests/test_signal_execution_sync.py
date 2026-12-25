import pytest

from strategy.signal_execution_sync import (
    reconcile_signal_execution_updates,
    synchronize_signal_execution_update,
)


class FakeShadowTracker:
    def __init__(self, result=True):
        self.result = result
        self.calls = []

    def update_execution_result(self, candidate_id, *, execution_status, expected_verdict_id=None, expected_ticker=None):
        self.calls.append((candidate_id, execution_status, expected_verdict_id, expected_ticker))
        return self.result


class FakeVerdictArchive:
    def __init__(self, result=True):
        self.result = result
        self.calls = []

    async def persist_execution_update(self, verdict_id, update):
        self.calls.append((verdict_id, dict(update)))
        return self.result


def update(verdict_id="v-1", status="OPENED"):
    return {
        "verdict_id": verdict_id,
        "ticker": "SBER",
        "execution_status": status,
        "order_id": "paper-1",
    }


@pytest.mark.asyncio
async def test_execution_update_synchronizes_candidate_history_and_archive():
    history = [{"verdict_id": "v-1", "ticker": "SBER", "shadow_candidate_id": "c-1", "execution_status": "PENDING"}]
    tracker = FakeShadowTracker()
    archive = FakeVerdictArchive()

    result = await synchronize_signal_execution_update(
        candidate_id="c-1",
        verdict_id="v-1",
        update=update(),
        verdict_history=history,
        shadow_tracker=tracker,
        verdict_archive=archive,
    )

    assert result == {
        "identity_valid": True,
        "shadow_attempted": True,
        "shadow_updated": True,
        "history_updated": True,
        "persisted": True,
        "consistent": True,
    }
    assert tracker.calls == [("c-1", "OPENED", "v-1", "SBER")]
    assert history[0]["execution_status"] == "OPENED"
    assert archive.calls == [("v-1", update())]


@pytest.mark.asyncio
async def test_mismatched_verdict_identity_is_rejected_without_side_effects():
    history = [{"verdict_id": "v-1", "shadow_candidate_id": "c-1", "execution_status": "PENDING"}]
    tracker = FakeShadowTracker()
    archive = FakeVerdictArchive()

    result = await synchronize_signal_execution_update(
        candidate_id="c-1",
        verdict_id="v-1",
        update=update(verdict_id="other"),
        verdict_history=history,
        shadow_tracker=tracker,
        verdict_archive=archive,
    )

    assert result["identity_valid"] is False
    assert tracker.calls == []
    assert archive.calls == []
    assert history[0]["execution_status"] == "PENDING"


@pytest.mark.asyncio
async def test_missing_shadow_candidate_does_not_block_verdict_persistence():
    history = [{"verdict_id": "v-1", "execution_status": "PENDING"}]
    tracker = FakeShadowTracker()
    archive = FakeVerdictArchive()

    result = await synchronize_signal_execution_update(
        candidate_id=None,
        verdict_id="v-1",
        update=update(),
        verdict_history=history,
        shadow_tracker=tracker,
        verdict_archive=archive,
    )

    assert result["shadow_attempted"] is False
    assert result["history_updated"] is True
    assert result["persisted"] is True
    assert result["consistent"] is True
    assert tracker.calls == []


@pytest.mark.asyncio
async def test_shadow_miss_is_reported_but_verdict_is_still_persisted():
    history = [{"verdict_id": "v-1", "shadow_candidate_id": "expired-candidate", "execution_status": "PENDING"}]
    tracker = FakeShadowTracker(result=False)
    archive = FakeVerdictArchive()

    result = await synchronize_signal_execution_update(
        candidate_id="expired-candidate",
        verdict_id="v-1",
        update=update(),
        verdict_history=history,
        shadow_tracker=tracker,
        verdict_archive=archive,
    )

    assert result["shadow_attempted"] is True
    assert result["shadow_updated"] is False
    assert result["history_updated"] is True
    assert result["persisted"] is True
    assert result["consistent"] is False


@pytest.mark.asyncio
async def test_completed_shadow_candidate_falls_back_to_durable_shadow_archive():
    class CompletedShadowArchive:
        def __init__(self):
            self.calls = []
        async def update_execution_result(self, candidate_id, *, expected_verdict_id, execution_status, expected_ticker=None):
            self.calls.append((candidate_id, expected_verdict_id, execution_status, expected_ticker))
            return True

    history = [{"verdict_id": "v-1", "ticker": "SBER", "shadow_candidate_id": "completed-candidate", "execution_status": "PENDING"}]
    tracker = FakeShadowTracker(result=False)
    archive = FakeVerdictArchive()
    shadow_archive = CompletedShadowArchive()
    result = await synchronize_signal_execution_update(
        candidate_id="completed-candidate", verdict_id="v-1", update=update(),
        verdict_history=history, shadow_tracker=tracker, verdict_archive=archive,
        shadow_archive=shadow_archive,
    )
    assert result["shadow_updated"] is True
    assert result["consistent"] is True
    assert shadow_archive.calls == [("completed-candidate", "v-1", "OPENED", "SBER")]


@pytest.mark.asyncio
async def test_archive_failure_does_not_publish_unpersisted_execution_state():
    history = [{"verdict_id": "v-1", "shadow_candidate_id": "c-1", "execution_status": "PENDING"}]
    tracker = FakeShadowTracker()
    archive = FakeVerdictArchive(result=False)

    result = await synchronize_signal_execution_update(
        candidate_id="c-1",
        verdict_id="v-1",
        update=update(),
        verdict_history=history,
        shadow_tracker=tracker,
        verdict_archive=archive,
    )

    assert result == {
        "identity_valid": True,
        "shadow_attempted": False,
        "shadow_updated": False,
        "history_updated": False,
        "persisted": False,
        "consistent": False,
    }
    assert tracker.calls == []
    assert history[0]["execution_status"] == "PENDING"
    assert archive.calls == [("v-1", update())]


@pytest.mark.asyncio
async def test_archive_exception_does_not_publish_unpersisted_execution_state():
    class RaisingArchive(FakeVerdictArchive):
        async def persist_execution_update(self, verdict_id, update_payload):
            self.calls.append((verdict_id, dict(update_payload)))
            raise RuntimeError("storage unavailable")

    history = [{"verdict_id": "v-1", "shadow_candidate_id": "c-1", "execution_status": "PENDING"}]
    tracker = FakeShadowTracker()
    archive = RaisingArchive()

    result = await synchronize_signal_execution_update(
        candidate_id="c-1",
        verdict_id="v-1",
        update=update(),
        verdict_history=history,
        shadow_tracker=tracker,
        verdict_archive=archive,
    )

    assert result["identity_valid"] is True
    assert result["persisted"] is False
    assert result["shadow_attempted"] is False
    assert result["history_updated"] is False
    assert tracker.calls == []
    assert history[0]["execution_status"] == "PENDING"


@pytest.mark.asyncio
async def test_unknown_execution_status_is_rejected_before_mutation():
    history = [{"verdict_id": "v-1", "execution_status": "PENDING"}]
    tracker = FakeShadowTracker()
    archive = FakeVerdictArchive()

    result = await synchronize_signal_execution_update(
        candidate_id="c-1",
        verdict_id="v-1",
        update=update(status="UNKNOWN"),
        verdict_history=history,
        shadow_tracker=tracker,
        verdict_archive=archive,
    )

    assert result["identity_valid"] is False
    assert tracker.calls == []
    assert archive.calls == []
    assert history[0]["execution_status"] == "PENDING"


@pytest.mark.asyncio
async def test_candidate_identity_mismatch_is_rejected_before_durable_update():
    history = [{
        "verdict_id": "v-1", "ticker": "SBER",
        "shadow_candidate_id": "different-candidate",
        "execution_status": "PENDING",
    }]
    tracker = FakeShadowTracker()
    archive = FakeVerdictArchive()

    result = await synchronize_signal_execution_update(
        candidate_id="c-1", verdict_id="v-1", update=update(),
        verdict_history=history, shadow_tracker=tracker, verdict_archive=archive,
    )

    assert result["identity_valid"] is False
    assert archive.calls == []
    assert tracker.calls == []
    assert history[0]["execution_status"] == "PENDING"


@pytest.mark.asyncio
async def test_duplicate_verdict_identity_is_rejected_before_durable_update():
    history = [
        {"verdict_id": "v-1", "ticker": "SBER", "shadow_candidate_id": "c-1", "execution_status": "PENDING"},
        {"verdict_id": "v-1", "ticker": "SBER", "shadow_candidate_id": "c-1", "execution_status": "PENDING"},
    ]
    tracker = FakeShadowTracker()
    archive = FakeVerdictArchive()

    result = await synchronize_signal_execution_update(
        candidate_id="c-1", verdict_id="v-1", update=update(),
        verdict_history=history, shadow_tracker=tracker, verdict_archive=archive,
    )

    assert result["identity_valid"] is False
    assert archive.calls == []
    assert tracker.calls == []


@pytest.mark.asyncio
async def test_candidate_ticker_mismatch_is_rejected_before_durable_update():
    history = [{
        "verdict_id": "v-1", "ticker": "SBER",
        "shadow_candidate_id": "c-1", "execution_status": "PENDING",
    }]
    tracker = FakeShadowTracker()
    archive = FakeVerdictArchive()

    result = await synchronize_signal_execution_update(
        candidate_id="c-1", verdict_id="v-1",
        update={**update(), "ticker": "GAZP"},
        verdict_history=history, shadow_tracker=tracker, verdict_archive=archive,
    )

    assert result["identity_valid"] is False
    assert archive.calls == []
    assert tracker.calls == []
    assert history[0]["execution_status"] == "PENDING"


@pytest.mark.asyncio
async def test_reconciliation_rejects_duplicate_candidate_identity_before_any_mutation():
    history = [
        {"verdict_id": "v-1", "shadow_candidate_id": "c-1", "ticker": "SBER", "execution_status": "OPENED"},
        {"verdict_id": "v-2", "shadow_candidate_id": "c-1", "ticker": "SBER", "execution_status": "FAILED"},
        {"verdict_id": "v-3", "shadow_candidate_id": "c-3", "ticker": "GAZP", "execution_status": "OPENED"},
    ]
    tracker = FakeShadowTracker()

    class ShadowArchive:
        def __init__(self):
            self.calls = []
        async def update_execution_result(self, candidate_id, *, expected_verdict_id, execution_status, expected_ticker=None):
            self.calls.append((candidate_id, expected_verdict_id, execution_status, expected_ticker))
            return True

    archive = ShadowArchive()
    result = await reconcile_signal_execution_updates(
        verdict_history=history, shadow_tracker=tracker, shadow_archive=archive,
    )

    assert result == {"scanned": 3, "reconciled": 1, "missing": 0, "invalid": 2}
    assert tracker.calls == [("c-3", "OPENED", "v-3", "GAZP")]
    assert archive.calls == [("c-3", "v-3", "OPENED", "GAZP")]


@pytest.mark.asyncio
async def test_reconciliation_rejects_duplicate_verdict_identity_across_candidates():
    history = [
        {"verdict_id": "v-1", "shadow_candidate_id": "c-1", "ticker": "SBER", "execution_status": "OPENED"},
        {"verdict_id": "v-1", "shadow_candidate_id": "c-2", "ticker": "GAZP", "execution_status": "OPENED"},
    ]
    tracker = FakeShadowTracker()

    class ShadowArchive:
        async def update_execution_result(self, *args, **kwargs):
            raise AssertionError("ambiguous identity must not reach archive")

    result = await reconcile_signal_execution_updates(
        verdict_history=history, shadow_tracker=tracker, shadow_archive=ShadowArchive(),
    )

    assert result == {"scanned": 2, "reconciled": 0, "missing": 0, "invalid": 2}
    assert tracker.calls == []


@pytest.mark.asyncio
async def test_reconciliation_rejects_malformed_candidate_identity():
    history = [
        {"verdict_id": "v-1", "shadow_candidate_id": 42, "ticker": "SBER", "execution_status": "OPENED"},
        {"verdict_id": "v-2", "shadow_candidate_id": "c-2", "ticker": "GAZP", "execution_status": "OPENED"},
    ]
    tracker = FakeShadowTracker()

    class ShadowArchive:
        async def update_execution_result(self, candidate_id, *, expected_verdict_id, execution_status, expected_ticker=None):
            return True

    result = await reconcile_signal_execution_updates(
        verdict_history=history, shadow_tracker=tracker, shadow_archive=ShadowArchive(),
    )

    assert result == {"scanned": 2, "reconciled": 1, "missing": 0, "invalid": 1}
    assert tracker.calls == [("c-2", "OPENED", "v-2", "GAZP")]


@pytest.mark.asyncio
async def test_malformed_duplicate_still_blocks_valid_candidate_reconciliation():
    history = [
        {"verdict_id": "v-1", "shadow_candidate_id": "c-1", "ticker": "SBER", "execution_status": "OPENED"},
        {"verdict_id": "v-2", "shadow_candidate_id": "c-1", "ticker": "SBER", "execution_status": "UNKNOWN"},
    ]
    tracker = FakeShadowTracker()

    class ShadowArchive:
        async def update_execution_result(self, *args, **kwargs):
            raise AssertionError("candidate identity is ambiguous")

    result = await reconcile_signal_execution_updates(
        verdict_history=history, shadow_tracker=tracker, shadow_archive=ShadowArchive(),
    )

    assert result == {"scanned": 2, "reconciled": 0, "missing": 0, "invalid": 2}
    assert tracker.calls == []


@pytest.mark.asyncio
async def test_reconciliation_passes_ticker_identity_to_both_shadow_surfaces():
    history = [{
        "verdict_id": "v-1", "shadow_candidate_id": "c-1",
        "ticker": "SBER", "execution_status": "OPENED",
    }]
    tracker = FakeShadowTracker()

    class ShadowArchive:
        def __init__(self):
            self.calls = []
        async def update_execution_result(
            self, candidate_id, *, expected_verdict_id,
            execution_status, expected_ticker=None,
        ):
            self.calls.append((candidate_id, expected_verdict_id, execution_status, expected_ticker))
            return True

    archive = ShadowArchive()
    result = await reconcile_signal_execution_updates(
        verdict_history=history, shadow_tracker=tracker, shadow_archive=archive,
    )

    assert result == {"scanned": 1, "reconciled": 1, "missing": 0, "invalid": 0}
    assert tracker.calls == [("c-1", "OPENED", "v-1", "SBER")]
    assert archive.calls == [("c-1", "v-1", "OPENED", "SBER")]



@pytest.mark.asyncio
async def test_live_execution_sync_rejects_malformed_ticker_without_side_effects():
    history = [{
        "verdict_id": "v-1", "ticker": "SBER",
        "shadow_candidate_id": "c-1", "execution_status": "PENDING",
    }]
    tracker = FakeShadowTracker()
    archive = FakeVerdictArchive()

    result = await synchronize_signal_execution_update(
        candidate_id="c-1", verdict_id="v-1",
        update={**update(), "ticker": ""},
        verdict_history=history, shadow_tracker=tracker, verdict_archive=archive,
    )

    assert result["identity_valid"] is False
    assert archive.calls == []
    assert tracker.calls == []
    assert history[0]["execution_status"] == "PENDING"


