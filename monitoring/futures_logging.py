"""Futures operational logging sinks: readable TXT and structured JSONL."""
from __future__ import annotations
import logging
from pathlib import Path
from monitoring.durable_file_handler import DurableFileHandler
from monitoring.jsonl_formatter import FuturesJsonFormatter, _redact_message

LOG_FILE_MAX_BYTES = 10 * 1024 * 1024
LOG_FILE_BACKUP_COUNT = 9

class FuturesTextFormatter(logging.Formatter):
    """Readable formatter that applies the same secret/path redaction as JSONL."""

    def format(self, record: logging.LogRecord) -> str:
        return _redact_message(super().format(record))


class FuturesOperationalFilter(logging.Filter):
    _ALLOWED_WARNING_PREFIXES = ("Piluitus.", "FinamCore", "uvicorn.error")
    _ALLOWED_INFO_PREFIXES = ("Piluitus.FuturesApp", "Piluitus.FuturesDiagnostics", "uvicorn.error")

    def filter(self, record: logging.LogRecord) -> bool:
        if record.levelno >= logging.WARNING:
            return record.name.startswith(self._ALLOWED_WARNING_PREFIXES)
        if record.levelno >= logging.INFO:
            return record.name.startswith(self._ALLOWED_INFO_PREFIXES)
        return False

def build_futures_file_handlers(log_dir: str | Path) -> tuple[DurableFileHandler, DurableFileHandler]:
    directory = Path(log_dir)
    directory.mkdir(parents=True, exist_ok=True)
    operational_filter = FuturesOperationalFilter()
    text_handler = DurableFileHandler(
        directory / "futures.log", mode="a", encoding="utf-8",
        sync_interval_seconds=1.0, max_bytes=LOG_FILE_MAX_BYTES,
        backup_count=LOG_FILE_BACKUP_COUNT,
    )
    text_handler.setLevel(logging.INFO)
    text_handler.addFilter(operational_filter)
    text_handler.setFormatter(FuturesTextFormatter(
        "%(asctime)s %(levelname)s %(name)s: %(message)s"
    ))
    try:
        jsonl_handler = DurableFileHandler(
            directory / "diagnostics.jsonl", mode="a", encoding="utf-8",
            sync_interval_seconds=1.0, max_bytes=LOG_FILE_MAX_BYTES,
            backup_count=LOG_FILE_BACKUP_COUNT,
        )
    except OSError:
        text_handler.close()
        raise
    jsonl_handler.setLevel(logging.INFO)
    jsonl_handler.addFilter(operational_filter)
    jsonl_handler.setFormatter(FuturesJsonFormatter())
    return text_handler, jsonl_handler
