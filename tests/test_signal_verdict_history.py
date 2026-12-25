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
    assert not update_signal_verdict_execution(history, "missing", {"execution_status": "CLOSED"})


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


def test_execution_update_cannot_overwrite_signal_or_verdict_fields():
    history = [{
        "verdict_id": "v-1",
        "ticker": "SBER",
        "decision": "BUY",
        "signal_score": 91.5,
        "signal_block_reasons": [],
        "execution_status": "PENDING",
    }]
    assert update_signal_verdict_execution(history, "v-1", {
        "verdict_id": "v-1",
        "ticker": "SBER",
        "decision": "SELL",
        "signal_score": 0,
        "signal_block_reasons": ["FORGED"],
        "execution_status": "OPENED",
        "order_id": "paper-1",
        "active_positions": [{"ticker": "OTHER"}],
    })
    assert history[0] == {
        "verdict_id": "v-1",
        "ticker": "SBER",
        "decision": "BUY",
        "signal_score": 91.5,
        "signal_block_reasons": [],
        "execution_status": "OPENED",
        "order_id": "paper-1",
    }


def test_execution_update_rejects_ticker_mismatch():
    history = [{"verdict_id": "v-1", "ticker": "SBER", "execution_status": "PENDING"}]
    assert not update_signal_verdict_execution(
        history, "v-1", {
            "verdict_id": "v-1",
            "ticker": "GAZP",
            "execution_status": "OPENED",
        }
    )
    assert history[0]["execution_status"] == "PENDING"


def test_execution_update_ignores_payload_without_execution_fields():
    history = [{"verdict_id": "v-1", "decision": "BUY"}]
    assert not update_signal_verdict_execution(
        history, "v-1", {"decision": "SELL", "ticker": "SBER"}
    )
    assert history[0]["decision"] == "BUY"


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


def test_restore_rejoins_separately_persisted_execution_updates():
    history = [
        {"verdict_id": "v-1", "ticker": "SBER", "execution_status": "PENDING"},
        {"verdict_id": "v-2", "ticker": "GAZP", "execution_status": "PENDING"},
    ]
    restored = restore_signal_verdict_execution_updates(
        history,
        {
            "v-1": {
                "verdict_id": "v-1",
                "ticker": "SBER",
                "execution_status": "OPENED",
                "execution_message": "PAPER opened",
            },
            "v-2": {"verdict_id": "other", "execution_status": "CLOSED"},
            "unknown": {"verdict_id": "unknown", "execution_status": "OPENED"},
        },
    )
    assert restored == 1
    assert history[0]["execution_status"] == "OPENED"
    assert history[0]["execution_message"] == "PAPER opened"
    assert history[1]["execution_status"] == "PENDING"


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
    assert restored == 1
    assert [row["execution_status"] for row in history] == ["OPENED", "PENDING"]


def test_restore_ignores_malformed_execution_update_payloads():
    history = [{"verdict_id": "v-1", "execution_status": "PENDING"}]
    assert restore_signal_verdict_execution_updates(
        history, {"v-1": None, "v-2": {"execution_status": "OPENED"}}
    ) == 0
    assert history[0]["execution_status"] == "PENDING"


def test_execution_status_updates_are_monotonic_and_idempotent():
    history = [{"verdict_id": "v-1", "ticker": "SBER", "execution_status": "OPENED"}]
    stale = {"verdict_id": "v-1", "ticker": "SBER", "execution_status": "PENDING"}
    assert not update_signal_verdict_execution(history, "v-1", stale)
    assert history[0]["execution_status"] == "OPENED"
    duplicate = {"verdict_id": "v-1", "ticker": "SBER", "execution_status": "OPENED"}
    assert update_signal_verdict_execution(history, "v-1", duplicate)
    assert history[0]["execution_status"] == "OPENED"


def test_execution_status_update_rejects_terminal_conflicts():
    history = [{"verdict_id": "v-1", "ticker": "SBER", "execution_status": "FAILED"}]
    update = {"verdict_id": "v-1", "ticker": "SBER", "execution_status": "OPENED"}
    assert not update_signal_verdict_execution(history, "v-1", update)
    assert history[0]["execution_status"] == "FAILED"
