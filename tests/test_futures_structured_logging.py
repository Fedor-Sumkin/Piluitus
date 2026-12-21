from __future__ import annotations
import json
import logging
from monitoring.durable_file_handler import DurableFileHandler
from monitoring.futures_logging import (
    LOG_FILE_BACKUP_COUNT, LOG_FILE_MAX_BYTES,
    FuturesOperationalFilter, FuturesTextFormatter, build_futures_file_handlers,
    futures_log_status,
)
from monitoring.jsonl_formatter import FuturesJsonFormatter

def test_jsonl_formatter_redacts_credentials_and_keeps_structured_fields():
    record = logging.LogRecord(
        "Piluitus.FuturesApp", logging.ERROR, "C:/private/project/runtime.py",
        42, "Finam request failed token=%s Authorization: Bearer %s",
        ("secret-token-value", "header-secret"), None,
    )
    record.run_id = "run-123"
    payload = json.loads(FuturesJsonFormatter().format(record))
    assert payload["level"] == "ERROR"
    assert payload["logger"] == "Piluitus.FuturesApp"
    assert payload["run_id"] == "run-123"
    assert "secret-token-value" not in payload["message"]
    assert "header-secret" not in payload["message"]
    assert "<REDACTED>" in payload["message"]
    assert "C:/private" not in json.dumps(payload)

def test_operational_filter_excludes_unrelated_vendor_chatter():
    log_filter = FuturesOperationalFilter()
    assert log_filter.filter(logging.LogRecord(
        "Piluitus.FuturesApp", logging.INFO, __file__, 1, "runtime cycle", (), None
    ))
    assert log_filter.filter(logging.LogRecord(
        "Piluitus.FinamGateway", logging.INFO, __file__, 1, "catalog enrichment progress", (), None
    ))
    assert log_filter.filter(logging.LogRecord(
        "FinamCore.Client", logging.WARNING, __file__, 1, "request retry", (), None
    ))
    assert not log_filter.filter(logging.LogRecord(
        "grpc._channel", logging.WARNING, __file__, 1, "channel chatter", (), None
    ))
    assert not log_filter.filter(logging.LogRecord(
        "httpx", logging.INFO, __file__, 1, "request", (), None
    ))

def test_futures_logging_builds_txt_and_jsonl_with_ten_mib_caps(tmp_path):
    text_handler, jsonl_handler = build_futures_file_handlers(tmp_path)
    try:
        assert isinstance(text_handler, DurableFileHandler)
        assert isinstance(jsonl_handler, DurableFileHandler)
        assert text_handler.max_bytes == LOG_FILE_MAX_BYTES == 10 * 1024 * 1024
        assert jsonl_handler.max_bytes == LOG_FILE_MAX_BYTES
        assert text_handler.backup_count == LOG_FILE_BACKUP_COUNT == 9
        assert jsonl_handler.backup_count == LOG_FILE_BACKUP_COUNT
        assert (tmp_path / "futures.log").exists()
        assert (tmp_path / "diagnostics.jsonl").exists()
    finally:
        text_handler.close()
        jsonl_handler.close()


def test_text_formatter_also_redacts_credentials_and_machine_paths():
    record = logging.LogRecord(
        "Piluitus.FuturesApp", logging.ERROR, "C:/private/Piluitus/runtime.py",
        9, "request failed access_token=%s; password=%s",
        ("secret-access-token", "secret-password"), None,
    )
    output = FuturesTextFormatter("%(message)s").format(record)
    assert "secret-access-token" not in output
    assert "secret-password" not in output
    assert "<REDACTED>" in output
    assert "C:/private" not in output



def test_futures_log_status_reports_both_streams_and_size_limits(tmp_path):
    text_handler, jsonl_handler = build_futures_file_handlers(tmp_path)
    try:
        status = futures_log_status((text_handler, jsonl_handler))
        assert status["configured"] is True
        assert status["healthy"] is True
        assert status["stream_count"] == 2
        by_name = {item["name"]: item for item in status["streams"]}
        assert by_name["futures.log"]["file_count"] == 1
        assert by_name["diagnostics.jsonl"]["file_count"] == 1
        assert by_name["futures.log"]["max_file_bytes"] == LOG_FILE_MAX_BYTES
        assert by_name["diagnostics.jsonl"]["max_file_bytes"] == LOG_FILE_MAX_BYTES
    finally:
        text_handler.close()
        jsonl_handler.close()


def test_futures_log_status_flags_any_oversized_retained_segment(tmp_path):
    text_handler, jsonl_handler = build_futures_file_handlers(tmp_path)
    try:
        target = tmp_path / "futures.log"
        with target.open("ab") as stream:
            stream.write(b"x" * (LOG_FILE_MAX_BYTES + 1))
        status = futures_log_status((text_handler, jsonl_handler))
        text_stream = next(item for item in status["streams"] if item["name"] == "futures.log")
        assert text_stream["healthy"] is False
        assert text_stream["oversized_files"] == ["futures.log"]
        assert status["healthy"] is False
    finally:
        text_handler.close()
        jsonl_handler.close()
