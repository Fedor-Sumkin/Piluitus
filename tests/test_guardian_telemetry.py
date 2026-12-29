"""Contract tests for the passive Piluitus-to-Guardian telemetry file."""
from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path

import pytest

from guardian.telemetry import TelemetryError, read_snapshot
from monitoring.guardian_telemetry import (append_guardian_events, build_guardian_protection_events, build_guardian_snapshot, build_signal_verdict_event, write_guardian_snapshot)


class Dummy:
    pass


def _snapshot(**overrides):
    broker = Dummy()
    broker._market_stream_connected = True
    broker.is_ws_running = True
    broker._quote_subscription_symbols = ["SBER@MISX", "GAZP@MISX"]
    broker._subscription_error_count = 1
    broker._subscription_error_samples = [{"code": "4004", "type": "NOT_FOUND", "message": "Symbols are not found"}]
    screener = Dummy()
    screener.selected_tickers = ["SBER", "GAZP"]
    screener.quotes = {
        "SBER": {
            "bid": 100.0, "ask": 100.1, "last_bid_confirmed_seen": 98.0,
            "last_ask_confirmed_seen": 98.0, "order_book_valid": True,
        }
    }
    risk = Dummy()
    risk.paper_diagnostic_mode = True
    risk._loss_streak_count = 2
    risk.loss_streak_hard_stop = 5
    risk.daily_loss_limit = 0.02
    risk._guardian_daily_pnl_rub = -45.0
    risk._trading_block_reason = ""
    risk._cached_trading_allowed = True
    values = dict(
        pid=123, mode="PAPER", session_id="paper-1", session_started_at=None,
        trading_status={"status": "ACTIVE"}, broker=broker, screener=screener,
        risk_manager=risk, maintenance_active=False, run_id="run-1",
        log_paths={"diagnostic": "trading_logs/diagnostic.log"},
        queue_depth=3, queue_capacity=1000,
        trade_flow_window={"quotes_received": 20},
        trade_flow_totals={"signal_evaluated": 8, "signal_eligible": 2, "signal_blocked": 6},
        storage_backend="fallback_aof",
        active_positions=[{"ticker": "SBER", "status": "OPEN"}],
        closed_trades=[{"id": "PAPER_1", "status": "CLOSED"}],
        balance={"realized_pnl": 12.5}, monotonic_now=100.0,
    )
    values.update(overrides)
    return build_guardian_snapshot(**values)


def test_snapshot_contains_actual_operational_sections_and_null_session_flag():
    result = _snapshot()
    assert result["schema_version"] == 1
    assert result["process"]["pid"] == 123
    assert result["trading"]["mode"] == "PAPER"
    assert result["market"]["feed_connected"] is True
    assert result["market"]["session_open"] is None
    assert result["market"]["fresh_bbo_count"] == 1
    assert result["market"]["quote_subscription_symbol_count"] == 2
    assert result["market"]["quote_subscription_symbols"] == ["SBER@MISX", "GAZP@MISX"]
    assert result["market"]["subscription_error_count"] == 1
    assert result["market"]["subscription_error_samples"][0]["code"] == "4004"
    assert result["storage"] == {"backend": "fallback_aof", "degraded": True}
    assert result["strategy"]["trade_flow_counts"]["quotes_received"] == 20
    assert result["strategy"]["trade_flow_totals_kind"] == "since_paper_session_start"
    assert result["strategy"]["signal_evaluation_count"] == 8
    assert result["strategy"]["eligible_signal_count"] == 2
    assert result["strategy"]["blocked_signal_count"] == 6
    assert result["execution"]["active_positions"][0]["ticker"] == "SBER"
    assert result["risk"]["diagnostic_mode"] is True
    assert result["risk"]["loss_streak"] == 2
    assert result["risk"]["daily_pnl"] == -45.0
    assert result["process"]["run_id"] == "run-1"
    assert result["logs"]["diagnostic"] == "trading_logs/diagnostic.log"



def test_snapshot_extracts_latest_closed_trade_timestamp():
    result = _snapshot(closed_trades=[
        {"id": "PAPER_1", "exit_timestamp": "2026-12-27T09:00:00+00:00"},
        {"id": "PAPER_2", "exit_timestamp": "2026-12-27T09:05:00+00:00"},
    ])
    assert result["execution"]["last_closed_trade_at"] == "2026-12-27T09:05:00+00:00"


def test_snapshot_is_json_safe_and_atomically_written(tmp_path: Path):
    target = write_guardian_snapshot(tmp_path / "nested" / "snapshot.json", _snapshot())
    payload = json.loads(target.read_text(encoding="utf-8"))
    assert payload["schema_version"] == 1
    assert payload["execution"]["last_closed_trade_at"] is None
    assert not list(target.parent.glob("*.tmp"))


def test_reader_rejects_non_paper_and_unknown_schema(tmp_path: Path):
    target = tmp_path / "snapshot.json"
    payload = _snapshot()
    payload["trading"]["mode"] = "LIVE"
    payload["written_at_utc"] = datetime.now(timezone.utc).isoformat()
    target.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(TelemetryError, match="PAPER mode"):
        read_snapshot(target)


def test_reader_rejects_stale_snapshot(tmp_path: Path):
    target = tmp_path / "snapshot.json"
    payload = _snapshot()
    payload["written_at_utc"] = "2000-01-01T00:00:00+00:00"
    target.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(TelemetryError, match="stale"):
        read_snapshot(target)


def test_reader_default_freshness_window_accepts_short_scheduler_delays(tmp_path: Path):
    target = tmp_path / "snapshot.json"
    payload = _snapshot()
    from datetime import timedelta
    payload["written_at_utc"] = (datetime.now(timezone.utc) - timedelta(seconds=20)).isoformat()
    target.write_text(json.dumps(payload), encoding="utf-8")

    assert read_snapshot(target)["process"]["pid"] == 123


def test_signal_verdict_event_preserves_final_guard_reasons():
    event = build_signal_verdict_event({
        "verdict_id": "v-1",
        "ticker": "SBER",
        "decision": "HOLD",
        "candidate_decision": "BUY",
        "signal_status": "BLOCKED",
        "execution_status": "NOT_REQUESTED",
        "signal_score": 0.7,
        "signal_block_reasons": [],
        "signal_reason_code": "SIGNAL_ELIGIBLE",
        "signal_reason": "Entry evidence failed.",
        "local_evidence_reason": "BBO_STALE",
        "post_signal_evidence_validation": "BLOCKED",
        "post_signal_evidence_reason": "BBO_STALE",
        "execution_message": "No order requested.",
    })

    assert event["reason_code"] == "SIGNAL_ELIGIBLE"
    assert event["signal_block_reasons"] == []
    assert event["final_guard_reasons"] == ["BBO_STALE"]
    assert event["block_reasons"] == ["BBO_STALE"]
    assert event["local_evidence_reason"] == "BBO_STALE"
    assert event["post_signal_evidence_validation"] == "BLOCKED"
    assert event["post_signal_evidence_reason"] == "BBO_STALE"
    assert event["signal_reason"] == "Entry evidence failed."


def test_reader_rejects_missing_or_malformed_file(tmp_path: Path):
    with pytest.raises(TelemetryError, match="does not exist"):
        read_snapshot(tmp_path / "missing.json")
    target = tmp_path / "bad.json"
    target.write_text("{", encoding="utf-8")
    with pytest.raises(TelemetryError, match="cannot be read"):
        read_snapshot(target)



def test_event_journal_appends_jsonl_and_rotates_bounded_history(tmp_path: Path):
    target = tmp_path / "events.jsonl"
    first = {"event_type": "signal_verdict", "verdict_id": "v1", "block_reasons": ["NO_EDGE"]}
    second = {"event_type": "closed_trade", "trade_id": "t1", "net_pnl": 12.5}
    assert append_guardian_events(target, [first, second], max_bytes=1024) == 2
    rows = [json.loads(line) for line in target.read_text(encoding="utf-8").splitlines()]
    assert [row["event_type"] for row in rows] == ["signal_verdict", "closed_trade"]

    assert append_guardian_events(
        target, [{"event_type": "balance_snapshot", "balance": {"equity": 1000}, "padding": "x" * 850}],
        max_bytes=1024,
    ) == 1
    rotated = target.with_name("events.jsonl.1")
    assert rotated.exists()
    assert len(rotated.read_text(encoding="utf-8").splitlines()) == 2
    assert len(target.read_text(encoding="utf-8").splitlines()) == 1


def test_event_journal_rejects_oversized_batch_and_ignores_invalid_events(tmp_path: Path):
    target = tmp_path / "events.jsonl"
    assert append_guardian_events(target, [{"missing_type": True}], max_bytes=1024) == 0
    with pytest.raises(ValueError, match="exceeds configured size"):
        append_guardian_events(
            target, [{"event_type": "signal_verdict", "payload": "x" * 2000}],
            max_bytes=1024,
        )
    assert not target.exists()



def test_protection_events_report_loss_streak_and_actual_runtime_pause():
    events = build_guardian_protection_events(
        {"loss_streak": 3, "daily_loss_limit": 0.015},
        {"status": "PAUSED", "block_reason": "LOSS_STREAK_PAUSE", "pause_remaining_seconds": 420},
        occurred_at="2026-12-27T10:00:00+00:00",
    )
    assert [event["protection"] for event in events] == ["loss_streak_3"]
    assert events[0]["guardian_enforcement"] == "log_only"
    assert events[0]["runtime_entry_status"] == "PAUSED"
    assert events[0]["runtime_block_reason"] == "LOSS_STREAK_PAUSE"
    assert events[0]["runtime_pause_remaining_seconds"] == 420


def test_protection_events_report_five_losses_daily_loss_and_drawdown():
    events = build_guardian_protection_events(
        {
            "loss_streak": 5,
            "daily_loss_limit": 0.015,
            "daily_pnl": -650.0,
            "current_drawdown_pct": 0.06,
            "max_drawdown_pct": 0.05,
        },
        {"status": "STOPPED", "block_reason": "DAILY_LOSS_LIMIT"},
        occurred_at="2026-12-27T10:00:00+00:00",
    )
    by_name = {event["protection"]: event for event in events}
    assert set(by_name) == {"loss_streak_3", "loss_streak_5", "daily_loss_limit", "equity_drawdown"}
    assert by_name["daily_loss_limit"]["observed_value"] == -650.0
    assert by_name["equity_drawdown"]["observed_value"] == 0.06
    assert all(event["guardian_enforcement"] == "log_only" for event in events)



def test_daily_loss_event_is_emitted_from_pnl_even_when_runtime_does_not_block():
    events = build_guardian_protection_events(
        {
            "loss_streak": 0,
            "daily_loss_limit": 0.015,
            "daily_loss_limit_rub": 300.0,
            "daily_pnl": -425.0,
            "current_drawdown_pct": 0.01,
            "max_drawdown_pct": 0.05,
        },
        {"status": "ACTIVE", "block_reason": None},
        occurred_at="2026-12-27T10:00:00+00:00",
    )
    daily = [event for event in events if event["protection"] == "daily_loss_limit"]
    assert len(daily) == 1
    assert daily[0]["threshold"] == 300.0
    assert daily[0]["observed_value"] == -425.0
    assert daily[0]["runtime_block_reason"] is None


def test_protection_events_do_not_emit_below_thresholds():
    assert build_guardian_protection_events(
        {"loss_streak": 2, "current_drawdown_pct": 0.02, "max_drawdown_pct": 0.05},
        {"status": "ACTIVE", "block_reason": None},
    ) == []


def test_guardian_telemetry_path_uses_one_shared_default_and_resolves_overrides(tmp_path: Path):
    from monitoring.guardian_telemetry import resolve_guardian_telemetry_path

    assert resolve_guardian_telemetry_path(tmp_path) == (tmp_path / "logs" / "telemetry.json").resolve()
    assert resolve_guardian_telemetry_path(tmp_path, "guardian_data/telemetry.json") == (
        tmp_path / "guardian_data" / "telemetry.json"
    ).resolve()
    absolute = tmp_path / "custom" / "telemetry.json"
    assert resolve_guardian_telemetry_path(tmp_path, absolute) == absolute.resolve()
    assert resolve_guardian_telemetry_path(tmp_path, "") == (tmp_path / "logs" / "telemetry.json").resolve()
