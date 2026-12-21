"""Futures operational logging sinks: readable TXT and structured JSONL."""
from __future__ import annotations
import logging
from pathlib import Path
from collections.abc import Iterable
from typing import Any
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
    _ALLOWED_INFO_PREFIXES = (
        "Piluitus.FuturesApp", "Piluitus.FuturesDiagnostics",
        "Piluitus.FinamGateway", "uvicorn.error",
    )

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



def futures_log_status(
    handlers: Iterable[logging.Handler] | None = None,
) -> dict[str, Any]:
    """Report retained Futures operational log sizes without exposing local paths."""
    candidates = (
        list(handlers)
        if handlers is not None
        else list(logging.getLogger().handlers)
    )
    selected = [
        handler for handler in candidates
        if (handlers is not None or getattr(handler, "_piluitus_futures_handler", False))
        and isinstance(getattr(handler, "baseFilename", None), str)
    ]
    streams: list[dict[str, Any]] = []
    for handler in selected:
        initial = Path(
            getattr(handler, "_initial_filename", handler.baseFilename)
        )
        files: set[Path] = {initial}
        try:
            files.update(
                path for path in initial.parent.glob(
                    f"{initial.stem}_part*{initial.suffix}"
                )
                if path.is_file()
            )
        except OSError:
            pass
        sizes: dict[str, int] = {}
        for path in files:
            try:
                if path.is_file():
                    sizes[path.name] = int(path.stat().st_size)
            except OSError:
                continue
        max_bytes = max(0, int(getattr(handler, "max_bytes", 0) or 0))
        oversized = sorted(
            name for name, size in sizes.items()
            if max_bytes > 0 and size > max_bytes
        )
        streams.append({
            "name": initial.name,
            "current_file": Path(handler.baseFilename).name,
            "file_count": len(sizes),
            "total_bytes": sum(sizes.values()),
            "max_file_bytes": max_bytes,
            "oversized_files": oversized,
            "healthy": bool(sizes) and max_bytes > 0 and not oversized,
        })

    streams.sort(key=lambda item: item["name"])
    names = {str(item["name"]) for item in streams}
    expected = {"futures.log", "diagnostics.jsonl"}
    configured = expected.issubset(names)
    return {
        "configured": configured,
        "healthy": configured and all(item["healthy"] for item in streams),
        "stream_count": len(streams),
        "expected_stream_count": len(expected),
        "streams": streams,
    }
