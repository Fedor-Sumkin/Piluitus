import pytest

from strategy.signal_verdict_persistence import persist_signal_verdict


class AtomicListStorage:
    def __init__(self):
        self.calls = []
        self.error = None

    async def push_many_to_list(self, key, items, *, max_len):
        self.calls.append((key, items, max_len))
        if self.error:
            raise self.error


@pytest.mark.asyncio
async def test_verdict_persistence_uses_atomic_bounded_batch_api():
    storage = AtomicListStorage()
    verdict = {"verdict_id": "v-1", "ticker": "SBER", "decision": "BUY"}

    assert await persist_signal_verdict(
        storage, verdict, storage_key="piluitus:verdicts:history", max_size=250,
    )

    assert storage.calls == [
        ("piluitus:verdicts:history", [verdict], 250),
    ]


@pytest.mark.asyncio
async def test_verdict_persistence_rejects_missing_identity_without_writing():
    storage = AtomicListStorage()

    assert not await persist_signal_verdict(
        storage, {"ticker": "SBER"}, storage_key="piluitus:verdicts:history", max_size=250,
    )
    assert storage.calls == []


@pytest.mark.asyncio
async def test_verdict_persistence_rejects_invalid_archive_limits():
    storage = AtomicListStorage()

    for limit in (True, 0, -1, 1.5):
        assert not await persist_signal_verdict(
            storage, {"verdict_id": "v-1"},
            storage_key="piluitus:verdicts:history", max_size=limit,
        )
    assert storage.calls == []


@pytest.mark.asyncio
async def test_verdict_persistence_failure_is_reported_without_raising(caplog):
    storage = AtomicListStorage()
    storage.error = OSError("journal unavailable")

    assert not await persist_signal_verdict(
        storage, {"verdict_id": "v-1"},
        storage_key="piluitus:verdicts:history", max_size=250,
    )
    assert "journal unavailable" in caplog.text
