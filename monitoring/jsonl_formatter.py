"""One-record-per-line JSON formatter for operational Futures diagnostics."""
from __future__ import annotations
from datetime import datetime, timezone
import json
import logging
import re
from pathlib import Path

_SECRET_ASSIGNMENT = re.compile(
    r"(?i)\b(access[_ -]?token|refresh[_ -]?token|token|password|secret|api[_ -]?key|authorization)"
    r"(\s*[=:]\s*)(?:\"[^\"]*\"|'[^']*'|[^\s,;]+)"
)
_BEARER_VALUE = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/-]+=*")
_ABSOLUTE_PATH = re.compile(r"(?i)(?:[A-Z]:[\\/]|/(?:home|users|mnt|tmp)/)[^\s:]+")

def _redact_message(value: str) -> str:
    safe = _BEARER_VALUE.sub("Bearer <REDACTED>", str(value))
    safe = _SECRET_ASSIGNMENT.sub(
        lambda match: f"{match.group(1)}{match.group(2)}<REDACTED>", safe
    )
    return _ABSOLUTE_PATH.sub("<PATH>", safe)

class FuturesJsonFormatter(logging.Formatter):
    MAX_MESSAGE_CHARS = 32_768
    MAX_EXCEPTION_CHARS = 65_536

    def format(self, record: logging.LogRecord) -> str:
        try:
            message = record.getMessage()
        except Exception:
            message = "<LOG_MESSAGE_FORMAT_ERROR>"
        payload: dict[str, object] = {
            "timestamp": datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "level": record.levelname,
            "logger": record.name,
            "message": _redact_message(message)[:self.MAX_MESSAGE_CHARS],
            "process_id": record.process,
            "thread": record.threadName,
            "source": f"{Path(record.pathname).name}:{record.lineno}",
        }
        run_id = getattr(record, "run_id", None)
        if isinstance(run_id, str) and run_id:
            payload["run_id"] = run_id[:128]
        if record.exc_info:
            try:
                exception_text = self.formatException(record.exc_info)
            except Exception:
                exception_text = "<EXCEPTION_FORMAT_ERROR>"
            payload["exception"] = _redact_message(exception_text)[:self.MAX_EXCEPTION_CHARS]
        return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
