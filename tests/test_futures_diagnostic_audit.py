from __future__ import annotations

import json
import sqlite3

from monitoring.futures_diagnostic_audit import build_audit


def test_audit_reads_research_volume_and_text_logs_without_mutation(tmp_path):
    log_dir = tmp_path / "test-logs"
    log_dir.mkdir()
    (log_dir / "futures.log").write_text(
        "2026-12-21 18:59:59,000 INFO uvicorn.error: Started server process [7109]\n"
        "2026-12-21 19:00:00,000 INFO Piluitus.FuturesApp: "
        "[FUTURES AUTO FEED] state=RUNNING connected=True symbols=2 "
        "book_processed=100 trades_processed=50 rejected=3\n"
        "2026-12-21 19:00:01,000 WARNING Piluitus.FinamGateway: "
        "Finam temporary warning\n",
        encoding="utf-8",
    )
    (log_dir / "diagnostics.jsonl").write_text(
        json.dumps({
            "timestamp": "2026-12-21T19:00:00Z",
            "level": "INFO",
            "logger": "Piluitus.FuturesApp",
            "message": "feed active",
        }) + "\n",
        encoding="utf-8",
    )

    research = sqlite3.connect(log_dir / "research_000001.sqlite3")
    research.executescript(
        """
        CREATE TABLE market_events(
          id INTEGER PRIMARY KEY, recorded_at TEXT, event_at TEXT, symbol TEXT,
          event_type TEXT, outcome TEXT, payload_json TEXT
        );
        CREATE TABLE strategy_decisions(
          id INTEGER PRIMARY KEY, recorded_at TEXT, symbol TEXT, status TEXT,
          reason TEXT, payload_json TEXT
        );
        CREATE TABLE paper_events(
          id INTEGER PRIMARY KEY, recorded_at TEXT, symbol TEXT, event_type TEXT,
          payload_json TEXT
        );
        CREATE TABLE system_metrics(
          id INTEGER PRIMARY KEY, recorded_at TEXT, component TEXT, payload_json TEXT
        );
        CREATE TABLE runtime_events(
          id INTEGER PRIMARY KEY, recorded_at TEXT, level TEXT,
          event_type TEXT, payload_json TEXT
        );
        INSERT INTO market_events VALUES(
          1,'2026-12-21T19:00:00Z','2026-12-21T19:00:00Z',
          'SIH7@RTSX','INSTRUMENT_TRADES','ACCEPTED',
          '{"sample_count":5,"last_seen_at":"2026-12-21T19:00:00Z","last_exchange_event_age_sec":3.2,"last_event_metrics":{"best_bid_price":"80000"}}'
        );
        INSERT INTO market_events VALUES(
          2,'2026-12-21T19:00:02Z','2026-12-21T19:00:02Z',
          'SIH7@RTSX','INSTRUMENT_TRADES','REJECTED_STALE_EXCHANGE_TIMESTAMP',
          '{"sample_count":2,"last_seen_at":"2026-12-21T19:00:02Z","last_exchange_event_age_sec":37.5,"rejection_reason_counts":{"STALE_EXCHANGE_TIMESTAMP":2},"last_event_metrics":{"rejection_reason":"STALE_EXCHANGE_TIMESTAMP"}}'
        );
        INSERT INTO strategy_decisions VALUES(
          1,'2026-12-21T19:00:01Z','SIH7@RTSX','SHADOW_READY',NULL,
          '{"aggregated":true,"sample_count":10,"closed_bar_count":30,"setup":"SWING_BREAKOUT","direction":"BUY","evidence":["ORDER_FLOW_CONFIRMED"],"blockers":["NONE"],"structure_reason":"TREND_STRUCTURE_CONFIRMED","metric_ranges":{"spread_ticks":{"min":1,"max":2,"last":1,"sum":14,"count":10}}}'
        );
        INSERT INTO strategy_decisions VALUES(
          2,'2026-12-21T19:00:03Z','SIH7@RTSX','SHADOW_READY',NULL,
          '{"aggregated":true,"sample_count":5,"closed_bar_count":32,"setup":"SWING_BREAKOUT","direction":"BUY","evidence":["ORDER_FLOW_CONFIRMED"],"blockers":["NONE"],"structure_reason":"TREND_STRUCTURE_CONFIRMED","metric_ranges":{"spread_ticks":{"min":0,"max":3,"last":2,"sum":10,"count":5}}}'
        );
        INSERT INTO paper_events VALUES(
          1,'2026-12-21T19:00:02Z','SIH7@RTSX','PAPER_FILLED','{}'
        );
        INSERT INTO system_metrics VALUES(
          1,'2026-12-21T19:00:03Z','market_data','{}'
        );
        INSERT INTO system_metrics VALUES(
          2,'2026-12-21T19:00:05Z','FUTURES_RUNTIME',
          '{"research_pipeline":{"state":"DISABLED","initialized":false,"initialization_reason":"RESEARCH_UNIT_PROFILES_UNAVAILABLE","counters":{"events_without_engine":10}},"feed_validation":{"received":10,"accepted":10},"paper_auto_start":{"status":"WAITING_FOR_RESEARCH_CONFIGURATION"},"journal":{"running":true}}'
        );
        INSERT INTO runtime_events VALUES(
          1,'2026-12-21T19:00:04Z','INFO','STARTED','{}'
        );
        """
    )
    research.commit()
    research.close()

    volume = sqlite3.connect(log_dir / "volume_diagnostics.sqlite3")
    volume.executescript(
        """
        CREATE TABLE volume_diagnostics(
          symbol TEXT NOT NULL, event_type TEXT NOT NULL,
          payload TEXT NOT NULL, updated_at TEXT NOT NULL,
          PRIMARY KEY(symbol,event_type)
        );
        """
    )
    volume.execute(
        "INSERT INTO volume_diagnostics VALUES(?,?,?,?)",
        (
            "SIH7@RTSX",
            "INSTRUMENT_TRADES",
            json.dumps({
                "unit": "UNVERIFIED_RAW_PROVIDER_UNITS",
                "event_count": 5,
                "quantity_count": 5,
                "min_raw_quantity": "1",
                "max_raw_quantity": "4",
                "events_with_provider_timestamp": 5,
                "events_with_provider_sequence": 0,
                "events_with_trade_id": 5,
                "events_with_ingress_timestamp": 5,
                "events_without_ingress_timestamp": 0,
                "quantity_samples_with_ingress_timestamp": 5,
                "quantity_samples_without_ingress_timestamp": 0,
                "first_received_at_utc": "2026-12-21T19:00:00Z",
                "last_received_at_utc": "2026-12-21T19:00:04Z",
                "last_processing_at_utc": "2026-12-21T19:00:04.010Z",
                "sample_details": [{
                    "quantity": "4",
                    "side": "BUY",
                    "price": "80000",
                    "provider_timestamp": "1797880000",
                    "provider_timestamp_field": "timestamp",
                    "provider_sequence": None,
                    "provider_sequence_field": None,
                    "trade_id": "trade-5",
                    "received_at_utc": "2026-12-21T19:00:04Z",
                    "processing_at_utc": "2026-12-21T19:00:04.010Z",
                    "ingress_timestamp_available": True,
                    "source": "FINAM_WS_INSTRUMENT_TRADES",
                }],
            }),
            "2026-12-21T19:00:04Z",
        ),
    )
    volume.commit()
    volume.close()

    report = build_audit(tmp_path)

    assert report["logs"]["feed_samples"] == 1
    assert report["logs"]["last_feed_samples"][0]["book_processed"] == 100
    research_report = report["research_databases"][0]
    assert research_report["integrity"] == "ok"
    latest_runtime = research_report["latest_runtime_diagnostics"]
    assert latest_runtime["research_pipeline"]["initialized"] is False
    assert latest_runtime["research_pipeline"]["initialization_reason"] == (
        "RESEARCH_UNIT_PROFILES_UNAVAILABLE"
    )
    assert latest_runtime["research_pipeline"]["counters"]["events_without_engine"] == 10
    assert latest_runtime["paper_auto_start"]["status"] == (
        "WAITING_FOR_RESEARCH_CONFIGURATION"
    )
    assert research_report["tables"]["market_events"]["rows"] == 2
    assert research_report["market_event_sample_summary"]["raw_samples_total"] == 7
    assert research_report["market_event_sample_summary"]["rejection_reason_counts"] == [
        {"reason": "STALE_EXCHANGE_TIMESTAMP", "count": 2}
    ]
    assert research_report["market_event_sample_summary"]["worst_exchange_event_age_aggregate_rows"][0] == {
        "symbol": "SIH7@RTSX",
        "event_type": "INSTRUMENT_TRADES",
        "outcome": "REJECTED_STALE_EXCHANGE_TIMESTAMP",
        "recorded_at": "2026-12-21T19:00:02Z",
        "last_seen_at": "2026-12-21T19:00:02Z",
        "event_age_sec": 37.5,
        "sample_count": 2,
    }
    strategy_summary = research_report["strategy_payload_summary"]
    assert strategy_summary["raw_observation_samples_total"] == 15
    assert strategy_summary["closed_bar_count_min"] == 30
    assert strategy_summary["setup_sample_counts"] == [
        {"value": "SWING_BREAKOUT", "sample_count": 15}
    ]
    assert strategy_summary["blocker_sample_counts"] == [
        {"value": "NONE", "sample_count": 15}
    ]
    assert strategy_summary["metric_ranges"]["spread_ticks"]["min"] == 0.0
    assert strategy_summary["metric_ranges"]["spread_ticks"]["max"] == 3.0
    assert strategy_summary["metric_ranges"]["spread_ticks"]["mean"] == 1.6
    assert strategy_summary["metric_ranges"]["spread_ticks"]["mean_sample_count"] == 15
    assert report["logs"]["process_log_levels"]["7109"]["INFO"] == 2
    volume_report = report["volume_database"]
    assert volume_report["integrity"] == "ok"
    assert volume_report["rows"][0]["quantity_count"] == 5
    assert volume_report["rows"][0]["last_five_samples"][0]["trade_id"] == "trade-5"

    # The audit is read-only and does not rewrite either input database.
    check = sqlite3.connect(log_dir / "research_000001.sqlite3")
    assert check.execute("SELECT COUNT(*) FROM paper_events").fetchone()[0] == 1
    check.close()
