"""Regression tests for thematic run logging and per-file rotation."""
from __future__ import annotations

import logging
from pathlib import Path

from monitoring.log_routing import (
    DiagnosticLogFilter,
    ErrorLogFilter,
    SessionLogFilter,
    ThematicLogFilter,
    VerdictLogFilter,
    RepeatMessageFilter,
    _THEMATIC_MARKER_OWNERS,
    _THEMATIC_RULES,
    reusable_run_log_paths as _reusable_run_log_paths,
)


def _record(name: str, message: str, level: int = logging.INFO) -> logging.LogRecord:
    return logging.LogRecord(name, level, __file__, 1, message, (), None)


def test_diagnostic_records_stay_in_diagnostic_and_not_thematic_files():
    diagnostic = DiagnosticLogFilter()
    shadow = ThematicLogFilter("shadow", diagnostic)
    signal = ThematicLogFilter("signal", diagnostic)
    record = _record("Piluitus.Main", "[SIGNAL DECISION] ticker=SBER decision=HOLD")

    assert not diagnostic.filter(record)
    assert not shadow.filter(record)
    assert signal.filter(record)


def test_log_message_is_formatted_once_across_thematic_filters():
    class CountingRecord(logging.LogRecord):
        def __init__(self):
            super().__init__("Piluitus.Main", logging.INFO, __file__, 1,
                             "[SIGNAL DECISION] ticker=SBER decision=HOLD", (), None)
            self.get_message_calls = 0

        def getMessage(self):
            self.get_message_calls += 1
            return super().getMessage()

    record = CountingRecord()
    diagnostic = DiagnosticLogFilter()
    filters = (
        diagnostic,
        ThematicLogFilter("shadow", diagnostic),
        ThematicLogFilter("signal", diagnostic),
        ThematicLogFilter("market", diagnostic),
        ThematicLogFilter("execution", diagnostic),
    )
    results = [item.filter(record) for item in filters]
    assert results == [False, False, True, False, False]
    assert record.get_message_calls == 1


def test_final_position_size_diagnostic_stays_out_of_execution_stream():
    diagnostic = DiagnosticLogFilter()
    execution = ThematicLogFilter("execution", diagnostic)
    record = _record(
        "Piluitus.ExecutionLayer",
        "[POSITION SIZE FINAL] SBER BUY: requested=10 approved=8",
        logging.INFO,
    )

    assert diagnostic.filter(record)
    assert not execution.filter(record)


def test_paper_diagnostic_would_trigger_stays_out_of_execution_stream():
    diagnostic = DiagnosticLogFilter()
    execution = ThematicLogFilter("execution", diagnostic)
    record = _record(
        "Piluitus.RiskManager",
        "[PAPER DIAGNOSTIC WOULD-TRIGGER] protection=EQUITY_DRAWDOWN",
        logging.WARNING,
    )

    assert diagnostic.filter(record)
    assert not execution.filter(record)


def test_quality_diagnostics_remain_in_diagnostic_only():
    diagnostic = DiagnosticLogFilter()
    execution = ThematicLogFilter("execution", diagnostic)
    record = _record("Piluitus.Main", "[SIGNAL GUARD] evidence=weak")

    assert diagnostic.filter(record)
    assert not execution.filter(record)


def test_subsystem_logger_names_route_to_expected_theme():
    diagnostic = DiagnosticLogFilter()
    shadow = ThematicLogFilter("shadow", diagnostic)
    signal = ThematicLogFilter("signal", diagnostic)
    market = ThematicLogFilter("market", diagnostic)
    execution = ThematicLogFilter("execution", diagnostic)

    assert shadow.filter(_record("Piluitus.StrategyShadow", "outcome recorded"))
    assert signal.filter(_record("Piluitus.SignalEngine", "signal evaluation completed"))
    assert market.filter(_record("Piluitus.FinamGateway", "websocket reconnect"))
    assert execution.filter(_record("Piluitus.ExecutionLayer", "position updated"))
    assert execution.filter(_record("Piluitus.Main", "[PAPER FILL] ticker=SBER"))

    shadow_be = _record("Piluitus.ExecutionLayer", "[SHADOW BE ARMED] SBER BUY")
    assert shadow.filter(shadow_be)
    assert not execution.filter(shadow_be)


def test_general_session_excludes_diagnostic_and_thematic_records():
    diagnostic = DiagnosticLogFilter()
    themes = tuple(
        ThematicLogFilter(kind, diagnostic)
        for kind in ("shadow", "signal", "market", "execution")
    )
    session = SessionLogFilter(diagnostic, themes)

    assert session.filter(_record("Piluitus.Main", "PILUITUS startup complete"))
    assert not session.filter(_record("Piluitus.SignalEngine", "signal evaluation completed"))
    assert not session.filter(_record("Piluitus.Main", "[TRADE FLOW 60s] trades=10"))
    assert not session.filter(_record("Piluitus.Main", "[PAPER FILL] ticker=SBER"))


def test_verdict_and_error_streams_are_independent():
    verdicts = VerdictLogFilter()
    errors = ErrorLogFilter()

    assert verdicts.filter(_record("Piluitus.Verdicts", "verdict block"))
    assert not verdicts.filter(_record("Piluitus.Verdicts", "verdict persistence failed", logging.ERROR))
    assert not verdicts.filter(_record("Piluitus.Main", "ordinary message"))
    assert errors.filter(_record("Piluitus.SignalEngine", "request failed", logging.ERROR))
    verdict_error = _record("Piluitus.Verdicts", "verdict persistence failed", logging.ERROR)
    assert errors.filter(verdict_error)
    assert not verdicts.filter(verdict_error)
    assert not errors.filter(_record("Piluitus.Main", "warning", logging.WARNING))

def test_every_run_log_uses_the_shared_15_mib_rotation_limit():
    source = (Path(__file__).resolve().parents[1] / "monitoring" / "logging_setup.py").read_text(encoding="utf-8")

    assert "_RUN_LOG_MAX_BYTES = 15 * 1024 * 1024" in source
    assert "max_bytes=_RUN_LOG_MAX_BYTES" in source
    assert "PILUITUS_SESSION_LOG_MAX_BYTES" not in source
    for kind in ("session", "diagnostic", "errors", "shadow", "signal",
                 "market", "execution", "verdicts"):
        assert f'"{kind}"' in source


def test_repeat_info_messages_are_suppressed_but_distinct_records_are_kept():
    limiter = RepeatMessageFilter(interval_seconds=15.0)
    repeated = _record("Piluitus.Market", "websocket heartbeat ok")
    assert limiter.filter(repeated)
    assert not limiter.filter(repeated)
    assert limiter.filter(_record("Piluitus.Market", "websocket heartbeat ok; symbols=2"))


def test_repeat_filter_never_suppresses_warnings_errors_or_verdict_blocks():
    limiter = RepeatMessageFilter(interval_seconds=15.0)
    warning = _record("Piluitus.Market", "connection unstable", logging.WARNING)
    error = _record("Piluitus.Market", "connection lost", logging.ERROR)
    verdict = _record("Piluitus.Verdicts", "same verdict", logging.INFO)
    assert limiter.filter(warning) and limiter.filter(warning)
    assert limiter.filter(error) and limiter.filter(error)
    assert limiter.filter(verdict) and limiter.filter(verdict)


def test_repeat_filter_can_be_disabled():
    limiter = RepeatMessageFilter(interval_seconds=0.0)
    record = _record("Piluitus.Main", "same")
    assert limiter.filter(record) and limiter.filter(record)


def test_finam_status_snapshots_are_sampled_even_when_counters_change():
    limiter = RepeatMessageFilter(status_interval_seconds=60.0)
    first = _record("Piluitus.FinamGateway", "Поток Finam активен: DATA=100")
    second = _record("Piluitus.FinamGateway", "Поток Finam активен: DATA=200")
    assert limiter.filter(first)
    assert not limiter.filter(second)


def test_repeated_exception_tracebacks_are_rate_limited_but_plain_errors_are_kept():
    limiter = RepeatMessageFilter(error_interval_seconds=60.0)
    def exception_record():
        record = _record("Piluitus.ExecutionLayer", "position close failed", logging.ERROR)
        record.pathname = "execution/position_management.py"
        record.lineno = 100
        record.exc_info = (TypeError, TypeError("missing trade_dict"), None)
        return record
    assert limiter.filter(exception_record())
    assert not limiter.filter(exception_record())
    plain_error = _record("Piluitus.ExecutionLayer", "new invariant violation", logging.ERROR)
    assert limiter.filter(plain_error)
    assert limiter.filter(plain_error)


def test_periodic_market_summaries_are_sampled_per_position_and_subsystem():
    limiter = RepeatMessageFilter(summary_interval_seconds=300.0)
    first = _record("Piluitus.Main", "[OPEN POSITION BBO 60s] WUSH side=SELL bid=26.3")
    same_position = _record("Piluitus.Main", "[OPEN POSITION BBO 60s] WUSH side=SELL bid=26.2")
    other_position = _record("Piluitus.Main", "[OPEN POSITION BBO 60s] SBER side=BUY bid=300.0")
    assert limiter.filter(first)
    assert not limiter.filter(same_position)
    assert limiter.filter(other_position)


def test_periodic_order_book_summary_is_sampled_but_warnings_are_never_suppressed():
    limiter = RepeatMessageFilter(summary_interval_seconds=300.0)
    first = _record("Piluitus.FinamGateway", "[ORDER_BOOK 60s] messages=100 out_of_order=0")
    second = _record("Piluitus.FinamGateway", "[ORDER_BOOK 60s] messages=200 out_of_order=2")
    warning = _record("Piluitus.FinamGateway", "[ORDER_BOOK] invalid crossed book", logging.WARNING)
    assert limiter.filter(first)
    assert not limiter.filter(second)
    assert limiter.filter(warning)


def test_errors_are_written_only_to_dedicated_error_stream():
    diagnostic = DiagnosticLogFilter()
    execution = ThematicLogFilter("execution", diagnostic)
    errors = ErrorLogFilter()

    error = _record("Piluitus.ExecutionLayer", "position close failed", logging.ERROR)
    warning = _record("Piluitus.ExecutionLayer", "position close delayed", logging.WARNING)

    assert errors.filter(error)
    assert not execution.filter(error)
    assert execution.filter(warning)
    assert not errors.filter(warning)


def test_integrated_handlers_write_each_record_to_exactly_one_stream():
    from io import StringIO

    diagnostic = DiagnosticLogFilter()
    themes = {
        kind: ThematicLogFilter(kind, diagnostic)
        for kind in ("shadow", "signal", "market", "execution")
    }
    streams = {
        kind: StringIO()
        for kind in ("session", "diagnostic", "shadow", "signal", "market", "execution", "errors", "verdicts")
    }
    handlers = {
        "session": logging.StreamHandler(streams["session"]),
        "diagnostic": logging.StreamHandler(streams["diagnostic"]),
        "errors": logging.StreamHandler(streams["errors"]),
        "verdicts": logging.StreamHandler(streams["verdicts"]),
        **{
            kind: logging.StreamHandler(streams[kind])
            for kind in themes
        },
    }
    handlers["session"].addFilter(SessionLogFilter(diagnostic, tuple(themes.values())))
    handlers["diagnostic"].addFilter(diagnostic)
    handlers["errors"].addFilter(ErrorLogFilter())
    handlers["verdicts"].addFilter(VerdictLogFilter())
    for kind, handler in handlers.items():
        if kind in themes:
            handler.addFilter(themes[kind])

    logger = logging.Logger("piluitus-routing-integration", level=logging.INFO)
    logger.propagate = False
    for handler in handlers.values():
        handler.setFormatter(logging.Formatter("%(message)s"))
        logger.addHandler(handler)

    try:
        cases = (
            ("Piluitus.Main", "ordinary startup", "session", logging.INFO),
            ("Piluitus.ExecutionLayer", "[SIGNAL DECISION] ticker=SBER decision=REJECT", "signal", logging.INFO),
            ("Piluitus.SignalEngine", "[PAPER FILL] ticker=SBER qty=1", "execution", logging.INFO),
            ("Piluitus.ExecutionLayer", "[PAPER JOURNAL] trade=SBER net=+12.50", "execution", logging.WARNING),
            ("Piluitus.ExecutionLayer", "[PAPER PROFIT SCALE-OUT] SBER filled=10", "execution", logging.WARNING),
            ("Piluitus.ExecutionLayer", "[SHADOW BE ARMED] SBER BUY", "shadow", logging.INFO),
            ("Piluitus.ExecutionLayer", "position monitor resumed", "execution", logging.INFO),
            ("Piluitus.Main", "[SIGNAL GUARD] evidence=weak", "diagnostic", logging.INFO),
            ("Piluitus.ExecutionLayer", "fatal execution invariant", "errors", logging.ERROR),
            ("Piluitus.Verdicts", "verdict persisted", "verdicts", logging.INFO),
            ("Piluitus.Verdicts", "verdict persistence failed", "errors", logging.ERROR),
        )
        for logger_name, message, expected_stream, level in cases:
            record = _record(logger_name, message, level)
            for handler in handlers.values():
                handler.handle(record)
            for stream_name, stream in streams.items():
                lines = stream.getvalue().splitlines()
                expected = message in lines
                assert expected == (stream_name == expected_stream), (
                    f"{message!r} from {logger_name} routed to {stream_name}, "
                    f"expected {expected_stream}"
                )
    finally:
        for handler in handlers.values():
            logger.removeHandler(handler)
            handler.close()


def test_precomputed_marker_index_preserves_all_declared_owners():
    expected = {}
    for owner, rules in _THEMATIC_RULES.items():
        for marker in rules["markers"]:
            expected.setdefault(marker, set()).add(owner)

    assert _THEMATIC_MARKER_OWNERS == {
        marker: frozenset(owners)
        for marker, owners in expected.items()
    }


def test_explicit_event_marker_overrides_broad_subsystem_logger_name():
    diagnostic = DiagnosticLogFilter()
    signal = ThematicLogFilter("signal", diagnostic)
    execution = ThematicLogFilter("execution", diagnostic)

    # Cross-cutting events may be emitted by a generic or execution logger.
    signal_event = _record(
        "Piluitus.ExecutionLayer", "[SIGNAL DECISION] ticker=SBER decision=REJECT"
    )
    execution_event = _record(
        "Piluitus.SignalEngine", "[PAPER FILL] ticker=SBER qty=1"
    )

    assert signal.filter(signal_event)
    assert not execution.filter(signal_event)
    assert execution.filter(execution_event)
    assert not signal.filter(execution_event)



def test_run_log_handler_reuse_requires_one_complete_healthy_correlated_set(tmp_path):
    import io

    kinds = ("session", "diagnostic", "errors", "shadow",
             "signal", "market", "execution", "verdicts")
    handlers = []
    for kind in kinds:
        path = tmp_path / f"{kind}.log"
        path.touch()
        handler = logging.StreamHandler(io.StringIO())
        handler._piluitus_log_kind = kind
        handler._piluitus_run_id = "run-123"
        handler._piluitus_run_path = str(path)
        handlers.append(handler)

    reusable = _reusable_run_log_paths(handlers, kinds)
    assert reusable == (
        "run-123",
        {kind: str(tmp_path / f"{kind}.log") for kind in kinds},
    )

    # A duplicate kind must not hide a missing stream.
    duplicate_kind = logging.StreamHandler(io.StringIO())
    duplicate_kind._piluitus_log_kind = "session"
    duplicate_kind._piluitus_run_id = "run-123"
    duplicate_kind._piluitus_run_path = str(tmp_path / "session.log")
    assert _reusable_run_log_paths(handlers[:-1] + [duplicate_kind], kinds) is None

    # A missing backing file must not be mistaken for a healthy handler set.
    handlers[-1]._piluitus_run_path = str(tmp_path / "missing.log")
    assert _reusable_run_log_paths(handlers, kinds) is None
    handlers[-1]._piluitus_run_path = str(tmp_path / "verdicts.log")

    # Mixed run IDs and closed streams are also unsafe to reuse.
    handlers[-1]._piluitus_run_id = "another-run"
    assert _reusable_run_log_paths(handlers, kinds) is None
    handlers[-1]._piluitus_run_id = "run-123"
    handlers[0].stream.close()
    assert _reusable_run_log_paths(handlers, kinds) is None

    for handler in handlers:
        handler.close()
    duplicate_kind.close()



def test_durable_log_rotation_counts_windows_newline_expansion(tmp_path, monkeypatch):
    from monitoring import durable_file_handler

    path = tmp_path / "rotation.log"
    path.write_bytes(b"abc")
    monkeypatch.setattr(durable_file_handler.os, "linesep", "\\r\\n")

    handler = durable_file_handler.DurableFileHandler(
        path, mode="a", encoding="utf-8", max_bytes=7
    )
    try:
        record = _record("Piluitus.Test", "x\\ny")
        handler.emit(record)
        assert (tmp_path / "rotation_part02.log").is_file()
    finally:
        handler.close()
