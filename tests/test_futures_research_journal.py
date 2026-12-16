from __future__ import annotations

import json
import sqlite3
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

    status = journal.close(timeout_sec=5)
    assert status["running"] is False
    assert status["counts"]["written"] >= 4
    assert status["event_processing_ms"]["p50"] == 1.25

    with sqlite3.connect(path) as connection:
        market = connection.execute(
            "SELECT symbol,event_type,outcome,payload_json FROM market_events"
        ).fetchone()
        assert market[:3] == ("RIH7@RTSX", "ORDER_BOOK", "ACCEPTED")
        market_payload = json.loads(market[3])
        assert market_payload["access_token"] == "<redacted>"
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
