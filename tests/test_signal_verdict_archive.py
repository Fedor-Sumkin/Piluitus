import pytest

from strategy.signal_verdict_archive import SignalVerdictArchive


class MemoryStorage:
    def __init__(self):
        self.rows = []
        self.values = {}
        self.fail_history = False
        self.fail_execution = False

    async def push_many_to_list(self, key, items, *, max_len):
        if self.fail_history:
            raise OSError("history unavailable")
        self.rows = list(reversed(items)) + self.rows
        del self.rows[max_len:]

    async def set_json(self, key, value, ttl=None):
        if self.fail_execution:
            raise OSError("execution unavailable")
        self.values[key] = value

    async def get_list(self, key, start=0, stop=-1):
        return self.rows[start:stop + 1 if stop >= 0 else None]

    async def get_json(self, key):
        return self.values.get(key)


def build_archive(storage, **overrides):
    options = {
        "storage_key": "verdicts",
        "max_size": 3,
        "execution_key_prefix": "execution:",
        "execution_ttl": 3600,
    }
    options.update(overrides)
    return SignalVerdictArchive(storage, **options)


@pytest.mark.asyncio
async def test_archive_persists_verdict_and_identity_bound_execution_update():
    storage = MemoryStorage()
    archive = build_archive(storage)
    verdict = {"verdict_id": "v-1", "ticker": "SBER", "decision": "BUY"}
    update = {"verdict_id": "v-1", "ticker": "SBER", "execution_status": "OPENED"}

    assert await archive.persist_verdict(verdict)
    assert await archive.persist_execution_update("v-1", update)
    assert storage.rows == [verdict]
    assert storage.values["execution:v-1"] == update


@pytest.mark.asyncio
async def test_archive_restore_rejoins_execution_updates_and_keeps_history_order():
    storage = MemoryStorage()
    archive = build_archive(storage)
    old = {"verdict_id": "v-old", "ticker": "SBER", "decision": "HOLD"}
    new = {"verdict_id": "v-new", "ticker": "GAZP", "decision": "BUY"}
    await archive.persist_verdict(old)
    await archive.persist_verdict(new)
    await archive.persist_execution_update(
        "v-new", {"verdict_id": "v-new", "ticker": "GAZP", "execution_status": "OPENED"}
    )
    restored = []
    stats = await archive.restore(restored)

    assert [row["verdict_id"] for row in restored] == ["v-old", "v-new"]
    assert restored[-1]["execution_status"] == "OPENED"
    assert stats == {"verdicts": 2, "execution_updates": 1, "malformed": 0}


@pytest.mark.asyncio
async def test_archive_restore_skips_malformed_rows_and_mismatched_updates():
    storage = MemoryStorage()
    storage.rows = [
        {"verdict_id": "v-1", "ticker": "SBER"},
        {"ticker": "GAZP"},
        None,
    ]
    storage.values["execution:v-1"] = {
        "verdict_id": "other", "execution_status": "OPENED"
    }
    restored = []
    stats = await build_archive(storage).restore(restored)

    assert [row["verdict_id"] for row in restored] == ["v-1"]
    assert "execution_status" not in restored[0]
    assert stats == {"verdicts": 1, "execution_updates": 0, "malformed": 3}


@pytest.mark.asyncio
async def test_archive_persistence_failures_are_reported_without_false_success():
    storage = MemoryStorage()
    archive = build_archive(storage)
    storage.fail_history = True
    assert not await archive.persist_verdict({"verdict_id": "v-1"})
    storage.fail_history = False
    storage.fail_execution = True
    assert not await archive.persist_execution_update(
        "v-1", {"verdict_id": "v-1", "execution_status": "FAILED"}
    )
    assert storage.rows == []
    assert storage.values == {}


@pytest.mark.asyncio
async def test_archive_restore_history_read_failure_preserves_published_snapshot():
    storage = MemoryStorage()
    storage.rows = [{"verdict_id": "v-new", "ticker": "GAZP"}]
    async def fail_read(*args, **kwargs):
        raise OSError("history journal unavailable")
    storage.get_list = fail_read
    existing = [{"verdict_id": "v-existing", "ticker": "SBER", "execution_status": "OPENED"}]

    with pytest.raises(OSError, match="history journal unavailable"):
        await build_archive(storage).restore(existing)

    assert existing == [{
        "verdict_id": "v-existing",
        "ticker": "SBER",
        "execution_status": "OPENED",
    }]


@pytest.mark.asyncio
async def test_archive_status_transition_preserves_previously_observed_execution_metadata():
    storage = MemoryStorage()
    archive = build_archive(storage)
    assert await archive.persist_execution_update(
        "v-1",
        {
            "verdict_id": "v-1",
            "ticker": "SBER",
            "execution_status": "ACCEPTED",
            "order_id": "paper-order-7",
            "execution_message": "Broker accepted",
        },
    )
    assert await archive.persist_execution_update(
        "v-1",
        {
            "verdict_id": "v-1",
            "ticker": "SBER",
            "execution_status": "OPENED",
            "executed_lots": 1,
        },
    )
    saved = storage.values["execution:v-1"]
    assert saved["execution_status"] == "OPENED"
    assert saved["order_id"] == "paper-order-7"
    assert saved["execution_message"] == "Broker accepted"
    assert saved["executed_lots"] == 1


@pytest.mark.asyncio
async def test_archive_duplicate_status_can_enrich_metadata_without_replacing_snapshot():
    storage = MemoryStorage()
    archive = build_archive(storage)
    assert await archive.persist_execution_update(
        "v-1", {"verdict_id": "v-1", "execution_status": "ACCEPTED"}
    )
    assert await archive.persist_execution_update(
        "v-1",
        {
            "verdict_id": "v-1",
            "execution_status": "ACCEPTED",
            "order_id": "paper-order-8",
            "untrusted_field": "must-not-persist",
        },
    )
    saved = storage.values["execution:v-1"]
    assert saved["execution_status"] == "ACCEPTED"
    assert saved["order_id"] == "paper-order-8"
    assert "untrusted_field" not in saved


@pytest.mark.asyncio
async def test_archive_execution_update_rejects_ticker_conflict_without_mutation():
    storage = MemoryStorage()
    archive = build_archive(storage)
    original = {
        "verdict_id": "v-1",
        "ticker": "SBER",
        "execution_status": "ACCEPTED",
        "order_id": "paper-order-9",
    }
    storage.values["execution:v-1"] = dict(original)
    assert not await archive.persist_execution_update(
        "v-1",
        {
            "verdict_id": "v-1",
            "ticker": "GAZP",
            "execution_status": "OPENED",
            "order_id": "forged-order",
        },
    )
    assert storage.values["execution:v-1"] == original


@pytest.mark.asyncio
async def test_archive_restore_execution_read_failure_preserves_published_snapshot():
    storage = MemoryStorage()
    storage.rows = [
        {"verdict_id": "v-2", "ticker": "GAZP"},
        {"verdict_id": "v-1", "ticker": "SBER"},
    ]
    storage.values["execution:v-1"] = {
        "verdict_id": "v-1",
        "ticker": "SBER",
        "execution_status": "OPENED",
        "order_id": "paper-order-1",
    }

    async def fail_second_execution_read(key):
        if key == "execution:v-2":
            raise OSError("execution journal unavailable")
        return storage.values.get(key)

    storage.get_json = fail_second_execution_read
    existing = [
        {"verdict_id": "v-existing", "ticker": "LKOH", "execution_status": "FAILED"}
    ]

    with pytest.raises(RuntimeError, match="failed to restore execution update"):
        await build_archive(storage).restore(existing)

    assert existing == [
        {"verdict_id": "v-existing", "ticker": "LKOH", "execution_status": "FAILED"}
    ]


@pytest.mark.asyncio
async def test_archive_restore_rejects_execution_updates_with_unknown_status():
    storage = MemoryStorage()
    storage.rows = [{"verdict_id": "v-1", "ticker": "SBER"}]
    storage.values["execution:v-1"] = {
        "verdict_id": "v-1",
        "ticker": "SBER",
        "execution_status": "IN_FLIGHT_UNKNOWN",
        "order_id": "paper-order-corrupt",
    }
    restored = []
    stats = await build_archive(storage).restore(restored)

    assert restored == [{"verdict_id": "v-1", "ticker": "SBER"}]
    assert stats == {"verdicts": 1, "execution_updates": 0, "malformed": 1}


@pytest.mark.parametrize("max_size", [True, 0, -1, 1.5])
def test_archive_rejects_invalid_capacity(max_size):
    with pytest.raises(ValueError):
        build_archive(MemoryStorage(), max_size=max_size)


@pytest.mark.asyncio
async def test_archive_rejects_stale_execution_status_without_overwriting_terminal_state():
    storage = MemoryStorage()
    archive = build_archive(storage)
    assert await archive.persist_execution_update(
        "v-1", {"verdict_id": "v-1", "execution_status": "OPENED", "order_id": "paper-1"}
    )
    assert not await archive.persist_execution_update(
        "v-1", {"verdict_id": "v-1", "execution_status": "PENDING", "order_id": "paper-2"}
    )
    assert storage.values["execution:v-1"]["execution_status"] == "OPENED"
    assert storage.values["execution:v-1"]["order_id"] == "paper-1"


@pytest.mark.asyncio
async def test_archive_allows_acceptance_to_be_confirmed_as_opened():
    storage = MemoryStorage()
    archive = build_archive(storage)
    assert await archive.persist_execution_update(
        "v-1", {"verdict_id": "v-1", "execution_status": "ACCEPTED"}
    )
    assert await archive.persist_execution_update(
        "v-1", {"verdict_id": "v-1", "execution_status": "OPENED"}
    )
    assert storage.values["execution:v-1"]["execution_status"] == "OPENED"


@pytest.mark.asyncio
async def test_archive_rejects_corrupt_existing_execution_state_fail_closed():
    storage = MemoryStorage()
    storage.values["execution:v-1"] = {
        "verdict_id": "v-1", "execution_status": "UNKNOWN"
    }
    archive = build_archive(storage)
    assert not await archive.persist_execution_update(
        "v-1", {"verdict_id": "v-1", "execution_status": "OPENED"}
    )
    assert storage.values["execution:v-1"]["execution_status"] == "UNKNOWN"

@pytest.mark.asyncio
async def test_archive_duplicate_verdict_retry_does_not_consume_history_capacity():
    storage = MemoryStorage()
    archive = build_archive(storage, max_size=2)
    first = {"verdict_id": "v-1", "ticker": "SBER", "shadow_candidate_id": "c-1", "decision": "BUY"}
    second = {"verdict_id": "v-2", "ticker": "GAZP", "shadow_candidate_id": "c-2", "decision": "SELL"}
    assert await archive.persist_verdict(first)
    assert await archive.persist_verdict(second)

    # A callback retry must not push v-1 to the head and evict v-2.
    assert await archive.persist_verdict(dict(first))
    assert [row["verdict_id"] for row in storage.rows] == ["v-2", "v-1"]


@pytest.mark.asyncio
async def test_archive_rejects_reused_verdict_id_with_conflicting_candidate_identity():
    storage = MemoryStorage()
    archive = build_archive(storage)
    original = {
        "verdict_id": "v-1", "ticker": "SBER",
        "shadow_candidate_id": "candidate-1", "decision": "BUY",
    }
    conflicting = {
        "verdict_id": "v-1", "ticker": "GAZP",
        "shadow_candidate_id": "candidate-2", "decision": "BUY",
    }
    assert await archive.persist_verdict(original)
    assert not await archive.persist_verdict(conflicting)
    assert storage.rows == [original]

