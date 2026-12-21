from __future__ import annotations

import json
import sqlite3
import threading
import time

from futures.research_journal import FuturesResearchJournal


def test_research_journal_persists_all_research_streams_and_redacts_secrets(tmp_path):
    path = tmp_path / "logs" / "futures" / "research.sqlite3"
    journal = FuturesResearchJournal(path, flush_interval_sec=0.02, batch_size=2)
    journal.start()

    journal.record_market_event({
        "event_type": "ORDER_BOOK",
        "symbol": "RIH7@RTSX",
        "timestamp": "2026-12-16T07:00:00Z",
        "bid_levels": [{"price": "100", "size": 4}],
        "access_token": "must-not-be-persisted",
        "_processing_latency_ms": 1.25,
    }, "ACCEPTED")
    journal.record_paper_event("PAPER_FILL", {
        "symbol": "RIH7@RTSX", "quantity": 1, "fee": "0.45",
    })
    journal.record_system_metrics("FUTURES_RUNTIME", {
        "thread_count": 4, "queue_depth": 2,
    })
    journal.record_runtime_event("WARNING", "FEED_RECONNECT", {
        "attempt": 2, "password": "must-not-be-persisted",
    })

    status = journal.close(timeout_sec=15)
    assert status["running"] is False
    assert status["counts"]["written"] >= 4
    assert status["written_by_table"]["market_events"] == 1
    assert status["written_by_table"]["paper_events"] == 1
    assert status["written_by_table"]["system_metrics"] == 1
    assert status["written_by_table"]["runtime_events"] == 2
    assert status["payload_bytes_by_table"]["market_events"] > 0
    assert status["total_storage_bytes"] > 0
    assert status["counts"]["market_events_accepted"] == 1
    assert status["event_processing_ms"]["p50"] == 1.25

    with sqlite3.connect(journal._shard_path(1)) as connection:
        market = connection.execute(
            "SELECT symbol,event_type,outcome,payload_json FROM market_events"
        ).fetchone()
        assert market[:3] == ("RIH7@RTSX", "ORDER_BOOK", "ACCEPTED")
        market_payload = json.loads(market[3])
        assert market_payload["sample_count"] == 1
        assert market_payload["last_event_metrics"]["best_bid_price"] == "100"
        assert market_payload["raw_event_payload_stored"] is False
        assert "bid_levels" not in market[3]
        assert "access_token" not in market[3]
        assert "must-not-be-persisted" not in market[3]
        assert connection.execute("SELECT COUNT(*) FROM paper_events").fetchone()[0] == 1
        assert connection.execute("SELECT COUNT(*) FROM system_metrics").fetchone()[0] == 1
        runtime_payload = connection.execute(
            "SELECT payload_json FROM runtime_events WHERE event_type='FEED_RECONNECT'"
        ).fetchone()[0]
        assert json.loads(runtime_payload)["password"] == "<redacted>"


def test_research_journal_reports_bounded_queue_overflow(tmp_path):
    journal = FuturesResearchJournal(tmp_path / "research.sqlite3", queue_capacity=1)
    journal._started = True
    assert journal.record_system_metrics("TEST", {"n": 1}) is True
    assert journal.record_system_metrics("TEST", {"n": 2}) is False
    status = journal.status()
    assert status["queue_depth"] == 1
    assert status["counts"]["queue_dropped"] == 1
    journal._stopping.set()
    journal._started = False


def test_research_journal_rotates_each_sqlite_file_below_size_limit(tmp_path):
    path = tmp_path / "logs" / "futures" / "research.sqlite3"
    max_bytes = 128 * 1024
    journal = FuturesResearchJournal(
        path, queue_capacity=5000, batch_size=50,
        flush_interval_sec=0.01, max_file_bytes=max_bytes,
    )
    journal.start()
    for number in range(600):
        journal.record_system_metrics("ROTATION_TEST", {
            "sample": number, "diagnostic_payload": "x" * 1500,
        })

    # This test deliberately forces many tiny shard rotations. Allow the
    # asynchronous writer enough time to commit the final batch on slower CI
    # runners, then assert the queue drained and the journal stayed healthy.
    status = journal.close(timeout_sec=30)
    shards = journal._list_shards()
    assert len(shards) > 1
    assert status["counts"]["written"] == 601  # includes JOURNAL_STARTED
    assert status["shard_count"] == len(shards)
    total_rows = 0
    for _, shard in shards:
        assert shard.stat().st_size <= max_bytes
        with sqlite3.connect(shard) as connection:
            assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
            total_rows += connection.execute(
                "SELECT COUNT(*) FROM system_metrics WHERE component='ROTATION_TEST'"
            ).fetchone()[0]
    assert total_rows == 600


def test_research_journal_aggregates_rejected_events_without_raw_payload(tmp_path):
    journal = FuturesResearchJournal(
        tmp_path / "research.sqlite3", flush_interval_sec=0.01,
        market_event_aggregation_interval_sec=3600,
    )
    journal.start()
    for number in range(10):
        journal.record_market_event({
            "event_type": "ORDER_BOOK", "symbol": "RIH7@RTSX",
            "timestamp": "2026-12-16T07:00:00Z",
            "bid_levels": [[100, number + 1]],
            "access_token": "must-not-be-stored",
            "_processing_latency_ms": 2.5, "_exchange_event_age_sec": 1.7,
            "_diagnostic_rejection_reason": "STALE_EXCHANGE_TIMESTAMP",
        }, "REJECTED_STALE_EXCHANGE_TIMESTAMP")
    for number in range(2):
        journal.record_market_event({
            "event_type": "ORDER_BOOK", "symbol": "RIH7@RTSX",
            "timestamp": "2026-12-16T07:00:00Z",
            "bid_levels": [[100, number + 1]],
            "_diagnostic_rejection_reason": "MALFORMED_EVENT:access_token=must-not-be-stored",
        }, "REJECTED_RESEARCH_VALIDATION")
    journal.record_market_event({
        "event_type": "ORDER_BOOK", "symbol": "RIH7@RTSX",
        "timestamp": "2026-12-16T07:00:00Z",
        "bid_levels": [[100, 1]],
        "_diagnostic_rejection_reason": "INVALID_PROVIDER_BOOK:CROSSED_BBO",
    }, "REJECTED_ORDER_FLOW")
    status = journal.close(timeout_sec=5)
    assert status["counts"]["market_events_nonaccepted"] == 13
    assert status["event_processing_ms"]["p50"] == 2.5
    with sqlite3.connect(journal._shard_path(1)) as connection:
        rows = connection.execute(
            "SELECT symbol,event_type,outcome,payload_json FROM market_events"
        ).fetchall()
    assert sum(json.loads(row[3])["sample_count"] for row in rows) == 13
    summaries = {}
    for row in rows:
        payload = json.loads(row[3])
        outcome = row[2]
        summary = summaries.setdefault(outcome, {"samples": 0, "reasons": {}})
        summary["samples"] += payload["sample_count"]
        for reason, count in payload["rejection_reason_counts"].items():
            summary["reasons"][reason] = summary["reasons"].get(reason, 0) + count
    assert summaries["REJECTED_STALE_EXCHANGE_TIMESTAMP"] == {
        "samples": 10,
        "reasons": {"STALE_EXCHANGE_TIMESTAMP": 10},
    }
    assert summaries["REJECTED_RESEARCH_VALIDATION"] == {
        "samples": 2,
        "reasons": {"MALFORMED_EVENT": 2},
    }
    assert summaries["REJECTED_ORDER_FLOW"] == {
        "samples": 1,
        "reasons": {"INVALID_PROVIDER_BOOK:CROSSED_BBO": 1},
    }
    assert all("bid_levels" not in row[3] for row in rows)
    assert all("access_token" not in row[3] and "must-not-be-stored" not in row[3] for row in rows)
    assert all(json.loads(row[3])["raw_event_payload_stored"] is False for row in rows)


def test_research_journal_migrates_existing_unsplit_database(tmp_path):
    path = tmp_path / "logs" / "futures" / "research.sqlite3"
    path.parent.mkdir(parents=True)
    source = sqlite3.connect(path)
    for statement in FuturesResearchJournal.TABLES.values():
        source.execute(statement)
    for statement in FuturesResearchJournal.INDEXES:
        source.execute(statement)
    payload = json.dumps({"bid_levels": [[100, 1]] * 40})
    source.executemany(
        "INSERT INTO market_events(recorded_at,event_at,symbol,event_type,outcome,payload_json) "
        "VALUES(?,?,?,?,?,?)",
        [
            (f"2026-12-16T08:{index // 60:02d}:{index % 60:02d}.000Z",
             None, "RIH7@RTSX", "ORDER_BOOK", "ACCEPTED", payload)
            for index in range(500)
        ],
    )
    source.commit()
    source.close()

    journal = FuturesResearchJournal(
        path, batch_size=25, flush_interval_sec=0.01,
        max_file_bytes=128 * 1024,
    )
    journal.start()
    status = journal.close(timeout_sec=10)

    assert not path.exists()
    shards = journal._list_shards()
    assert len(shards) >= 1
    assert status["counts"]["legacy_rows_migrated"] == 500
    total_rows = 0
    compacted_rows = 0
    represented_source_rows = 0
    for _, shard in shards:
        assert shard.stat().st_size <= 128 * 1024
        with sqlite3.connect(shard) as connection:
            assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
            rows = connection.execute(
                "SELECT payload_json FROM market_events"
            ).fetchall()
            total_rows += len(rows)
            for (payload_json,) in rows:
                payload = json.loads(payload_json)
                compacted_rows += int(payload["sample_count"])
                represented_source_rows += int(payload["legacy_source_rows"])
                assert "bid_levels" not in payload_json
                assert payload["legacy_payload_compacted"] is True
    assert total_rows < 500
    assert compacted_rows == 500
    assert represented_source_rows == 500


def test_research_journal_records_order_book_exchange_timestamp(tmp_path):
    path = tmp_path / "logs" / "futures" / "research.sqlite3"
    journal = FuturesResearchJournal(path, flush_interval_sec=0.01)
    journal.start()
    journal.record_market_event({
        "event_type": "ORDER_BOOK",
        "symbol": "RIH7@RTSX",
        "order_book_timestamp": 1797408688.2230523,
    })
    journal.close(timeout_sec=5)

    with sqlite3.connect(journal._shard_path(1)) as connection:
        recorded = connection.execute(
            "SELECT event_at FROM market_events"
        ).fetchone()[0]
    assert recorded == "2026-12-16T08:11:28.223Z"


def test_json_safe_omits_raw_market_arrays_but_keeps_compact_delivery_counters():
    from futures.research_journal import _json_safe

    safe = _json_safe({
        "bid_levels": [[100, 2]] * 5000,
        "trade_prints": [{"price": "100"}] * 1000,
        "delivery_integrity": {"trades": {"received": 120, "processed": 120}},
        "decision_history": list(range(1000)),
    })

    assert safe["bid_levels"] == {
        "omitted": True, "item_count": 5000,
        "reason": "HIGH_VOLUME_RAW_MARKET_DATA",
    }
    assert safe["trade_prints"]["item_count"] == 1000
    assert safe["delivery_integrity"]["trades"]["received"] == 120
    assert len(safe["decision_history"]) == 256



def test_strategy_decisions_are_coalesced_with_metric_ranges_and_flushed_on_close(tmp_path):
    from types import SimpleNamespace

    journal = FuturesResearchJournal(
        tmp_path / "research.sqlite3",
        flush_interval_sec=0.01,
        market_event_aggregation_interval_sec=3600,
    )
    journal.start()

    scenario = SimpleNamespace(
        setup="TREND_CONTINUATION",
        direction="BUY",
        evidence=("SPREAD_ACCEPTABLE", "QUEUE_IMBALANCE_SUPPORTS_DIRECTION"),
        blockers=(),
    )
    structure = SimpleNamespace(reason="TREND_CONFIRMED", context=SimpleNamespace(structure_age_sec=12.0))
    for number in range(25):
        flow = SimpleNamespace(
            valid=True,
            spread_ticks=1,
            queue_imbalance=number / 100,
            order_flow_imbalance=number / 10,
            trade_imbalance=0.25,
            classified_trade_ratio=0.8,
            book_age_sec=0.2,
            trade_age_sec=0.4,
            stale_trade_count=2,
            trade_data_available=True,
            trade_data_fresh=True,
        )
        observation = SimpleNamespace(
            symbol="RIH7@RTSX",
            status="SHADOW_READY",
            reason="SCENARIO_CONFIRMED",
            closed_bar_count=12,
            scenario=scenario,
            structure=structure,
            order_flow=flow,
        )
        assert journal.record_strategy_decision(observation) is True

    pending = journal.status()
    assert pending["pending_strategy_aggregates"] == 1
    status = journal.close(timeout_sec=5)
    assert status["counts"]["strategy_decisions_seen"] == 25
    assert status["counts"]["strategy_decisions_compacted"] == 24
    with sqlite3.connect(journal._shard_path(1)) as connection:
        rows = connection.execute(
            "SELECT symbol,status,reason,payload_json FROM strategy_decisions"
        ).fetchall()
    assert len(rows) == 1
    assert rows[0][:3] == (
        "RIH7@RTSX", "SHADOW_READY", "SCENARIO_CONFIRMED"
    )
    payload = json.loads(rows[0][3])
    assert payload["aggregated"] is True
    assert payload["sample_count"] == 25
    assert payload["setup"] == "TREND_CONTINUATION"
    assert payload["metric_ranges"]["queue_imbalance"] == {
        "min": 0.0, "max": 0.24, "last": 0.24, "sum": 3.0, "count": 25,
    }
    assert payload["metric_ranges"]["structure_age_sec"] == {
        "min": 12.0, "max": 12.0, "last": 12.0, "sum": 300.0, "count": 25,
    }
    book_age_range = payload["metric_ranges"]["book_age_sec"]
    assert book_age_range["min"] == 0.2
    assert book_age_range["max"] == 0.2
    assert book_age_range["last"] == 0.2
    assert abs(book_age_range["sum"] - 5.0) < 1e-9
    assert book_age_range["count"] == 25
    trade_age_range = payload["metric_ranges"]["trade_age_sec"]
    assert trade_age_range["min"] == 0.4
    assert trade_age_range["max"] == 0.4
    assert trade_age_range["last"] == 0.4
    assert abs(trade_age_range["sum"] - 10.0) < 1e-9
    assert trade_age_range["count"] == 25
    assert payload["metric_ranges"]["stale_trade_count"] == {
        "min": 2.0, "max": 2.0, "last": 2.0, "sum": 50.0, "count": 25,
    }
    assert payload["trade_data_available"] is True
    assert payload["trade_data_fresh"] is True


def test_research_journal_rejects_writes_after_writer_thread_exits(tmp_path):
    journal = FuturesResearchJournal(tmp_path / "research.sqlite3")
    journal._started = True
    dead_writer = threading.Thread(target=lambda: None)
    dead_writer.start()
    dead_writer.join(timeout=2)
    assert not dead_writer.is_alive()
    journal._thread = dead_writer

    assert journal.record_system_metrics("TEST", {"n": 1}) is False
    assert journal.record_market_event({
        "event_type": "ORDER_BOOK", "symbol": "RIH7@RTSX",
    }) is False
    status = journal.status()
    assert status["running"] is False
    assert status["queue_depth"] == 0
    assert journal._market_event_aggregates == {}
    assert status["counts"]["not_running"] == 2
    try:
        journal.start()
    except RuntimeError as exc:
        assert str(exc) == "RESEARCH_JOURNAL_WRITER_STOPPED_UNEXPECTEDLY"
    else:
        raise AssertionError("a dead journal writer must not be reported as restarted")
