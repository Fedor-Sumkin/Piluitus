from strategy.signal_verdict_history import (
    append_signal_verdict,
    restore_signal_verdict_history,
    restore_signal_verdict_execution_updates,
    update_signal_verdict_execution,
)


def test_append_detaches_verdict_and_keeps_newest_records():
    history = [{"verdict_id": "old"}]
    source = {"verdict_id": "new"}
    append_signal_verdict(history, source, max_size=2)
    source["decision"] = "BUY"
    append_signal_verdict(history, {"verdict_id": "latest"}, max_size=2)
    assert history == [{"verdict_id": "new"}, {"verdict_id": "latest"}]


def test_append_zero_limit_clears_history():
    history = [{"verdict_id": "old"}]
    append_signal_verdict(history, {"verdict_id": "new"}, max_size=0)
    assert history == []


def test_update_execution_metadata_by_verdict_id():
    history = [{"verdict_id": "a", "execution_status": "PENDING"}]
    assert update_signal_verdict_execution(
        history, "a", {"execution_status": "OPENED"}
    )
    assert history[0]["execution_status"] == "OPENED"
    assert not update_signal_verdict_execution(history, "missing", {"x": 1})


def test_execution_update_rejects_mismatched_identity_without_mutation():
    history = [{"verdict_id": "v-1", "execution_status": "PENDING"}]
    assert not update_signal_verdict_execution(
        history, "v-1", {"verdict_id": "v-2", "execution_status": "OPENED"}
    )
    assert history == [{"verdict_id": "v-1", "execution_status": "PENDING"}]


def test_execution_update_cannot_overwrite_verdict_identity():
    history = [{"verdict_id": "v-1", "execution_status": "PENDING"}]
    assert update_signal_verdict_execution(
        history, "v-1", {"verdict_id": "v-1", "execution_status": "OPENED"}
    )
    assert history[0] == {"verdict_id": "v-1", "execution_status": "OPENED"}


def test_execution_update_rejects_non_mapping_payload():
    history = [{"verdict_id": "v-1", "execution_status": "PENDING"}]
    assert not update_signal_verdict_execution(history, "v-1", None)
    assert history[0]["execution_status"] == "PENDING"


def test_restore_filters_invalid_records_and_keeps_newest():
    restored = restore_signal_verdict_history(
        [{"verdict_id": "a"}, None, "invalid", {"verdict_id": "b"}, {"verdict_id": "c"}],
        max_size=2,
    )
    assert restored == [{"verdict_id": "b"}, {"verdict_id": "c"}]


def test_append_and_restore_detach_nested_verdict_payloads():
    source = {"verdict_id": "nested", "diagnostics": {"blocks": ["A"]}}
    history = []
    append_signal_verdict(history, source, max_size=2)
    source["diagnostics"]["blocks"].append("B")
    assert history[0]["diagnostics"]["blocks"] == ["A"]

    restored = restore_signal_verdict_history(history, max_size=2)
    history[0]["diagnostics"]["blocks"].append("C")
    assert restored[0]["diagnostics"]["blocks"] == ["A"]


def test_execution_update_detaches_nested_metadata():
    history = [{"verdict_id": "nested", "execution": {"fills": []}}]
    update = {"execution": {"fills": [{"price": 100.0}]}}
    assert update_signal_verdict_execution(history, "nested", update)
    update["execution"]["fills"].append({"price": 101.0})
    assert history[0]["execution"]["fills"] == [{"price": 100.0}]


def test_restore_rejoins_separately_persisted_execution_updates():
    history = [
        {"verdict_id": "v-1", "execution_status": "PENDING"},
        {"verdict_id": "v-2", "execution_status": "PENDING"},
    ]
    source_update = {
        "verdict_id": "v-1",
        "execution_status": "OPENED",
        "execution": {"fills": [{"price": 100.0}]},
    }
    restored = restore_signal_verdict_execution_updates(
        history,
        {
            "v-1": source_update,
            "v-2": {"verdict_id": "other", "execution_status": "CLOSED"},
            "unknown": {"verdict_id": "unknown", "execution_status": "OPENED"},
        },
    )
    assert restored == 1
    assert history[0]["execution_status"] == "OPENED"
    assert history[1]["execution_status"] == "PENDING"
    source_update["execution"]["fills"].append({"price": 101.0})
    assert history[0]["execution"]["fills"] == [{"price": 100.0}]


def test_restore_execution_updates_materializes_one_shot_history_iterators():
    history = [
        {"verdict_id": "v-1", "execution_status": "PENDING"},
        {"verdict_id": "v-2", "execution_status": "PENDING"},
    ]
    restored = restore_signal_verdict_execution_updates(
        (record for record in history),
        {
            "v-1": {"verdict_id": "v-1", "execution_status": "OPENED"},
            "v-2": {"verdict_id": "v-2", "execution_status": "CLOSED"},
        },
    )
    assert restored == 2
    assert [row["execution_status"] for row in history] == ["OPENED", "CLOSED"]


def test_restore_ignores_malformed_execution_update_payloads():
    history = [{"verdict_id": "v-1", "execution_status": "PENDING"}]
    assert restore_signal_verdict_execution_updates(
        history, {"v-1": None, "v-2": {"execution_status": "OPENED"}}
    ) == 0
    assert history[0]["execution_status"] == "PENDING"
