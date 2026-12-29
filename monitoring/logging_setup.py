"""Process logging setup: privacy redaction, run IDs and thematic file handlers."""
from __future__ import annotations

import logging
import math
import os
import re
from datetime import datetime
from pathlib import Path
from uuid import uuid4

from config import LOG_REDACT_PROJECT_PATH, LOG_REDACT_TELEGRAM_ID, PROJECT_ROOT, Settings
from monitoring.durable_file_handler import DurableFileHandler as _DurableFileHandler
from monitoring.log_routing import (
    DiagnosticLogFilter as _DiagnosticLogFilter,
    ErrorLogFilter as _ErrorLogFilter,
    SessionLogFilter as _SessionLogFilter,
    ThematicLogFilter as _ThematicLogFilter,
    VerdictLogFilter as _VerdictLogFilter,
    RepeatMessageFilter as _RepeatMessageFilter,
)

class _PrivacyFormatter(logging.Formatter):
    """Redact machine-specific paths and Telegram bot IDs from every log output."""

    _telegram_id_re = re.compile(r"(?i)(\bid\s*=\s*)\d+\b")

    @staticmethod
    def _redact_project_path(message: str) -> str:
        if not LOG_REDACT_PROJECT_PATH:
            return message
        root = str(PROJECT_ROOT).rstrip("\\/")
        if not root:
            return message
        variants = {
            root,
            root.replace("\\", "/"),
            root.replace("/", "\\"),
        }
        flags = re.IGNORECASE if os.name == "nt" else 0
        for candidate in sorted(variants, key=len, reverse=True):
            if candidate:
                message = re.sub(re.escape(candidate), "<PROJECT_ROOT>", message, flags=flags)
        return message

    def format(self, record: logging.LogRecord) -> str:
        rendered = super().format(record)
        if LOG_REDACT_TELEGRAM_ID and record.name.lower().startswith("aiogram"):
            rendered = self._telegram_id_re.sub(r"\1<REDACTED>", rendered)
        return self._redact_project_path(rendered)

logging.basicConfig(
    level=logging.WARNING,
    format="%(asctime)s - %(levelname)s - %(message)s",
)
# Earlier imports may have configured root logging at INFO; keep unclassified
# third-party chatter out of session_*.log and enable INFO only for named themes.
logging.getLogger().setLevel(logging.WARNING)
# basicConfig may be a no-op when a server has already installed handlers;
# replace the formatter on every existing root handler either way.
for _root_handler in logging.getLogger().handlers:
    _old_formatter = _root_handler.formatter
    _format = getattr(_old_formatter, "_fmt", "%(message)s")
    _datefmt = getattr(_old_formatter, "datefmt", None)
    _root_handler.setFormatter(_PrivacyFormatter(_format, datefmt=_datefmt))

logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
logging.getLogger("websockets").setLevel(logging.WARNING)

logger = logging.getLogger("Piluitus.Main")


def _parse_finite_float(value: object) -> float | None:
    """Convert an untrusted JSON scalar to a finite float."""
    if isinstance(value, bool):
        return None
    if isinstance(value, str):
        raw = value
    elif isinstance(value, (int, float)):
        raw = value
    else:
        return None
    try:
        number = float(raw)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None
logger.setLevel(logging.INFO)




_RUN_LOG_MAX_BYTES = 15 * 1024 * 1024
_THEMATIC_LOG_KINDS = ("shadow", "signal", "market", "execution")


def _log_fsync_interval_seconds() -> float:
    raw_value = str(Settings.LOG_FSYNC_INTERVAL_SECONDS)
    try:
        value = float(raw_value)
    except (TypeError, ValueError, OverflowError):
        return 1.0
    return value if math.isfinite(value) and value >= 0.0 else 1.0


def _reusable_run_log_paths(
    existing_handlers: list[logging.Handler],
    log_kinds: tuple[str, ...],
) -> tuple[str, dict[str, str]] | None:
    """Return a reusable run only when its handler set is complete and healthy."""
    handlers_by_kind: dict[str, list[logging.Handler]] = {}
    for handler in existing_handlers:
        kind = str(getattr(handler, "_piluitus_log_kind", ""))
        handlers_by_kind.setdefault(kind, []).append(handler)
    run_ids = {
        str(getattr(handler, "_piluitus_run_id", ""))
        for handler in existing_handlers
    }
    reusable = (
        len(existing_handlers) == len(log_kinds)
        and set(handlers_by_kind) == set(log_kinds)
        and all(len(items) == 1 for items in handlers_by_kind.values())
        and len(run_ids) == 1
        and bool(next(iter(run_ids), ""))
        and all(
            getattr(handler, "stream", None) is not None
            and not getattr(handler.stream, "closed", True)
            and Path(str(getattr(handler, "_piluitus_run_path", ""))).exists()
            for handler in existing_handlers
        )
    )
    if not reusable:
        return None
    paths = {
        kind: str(getattr(handlers_by_kind[kind][0], "_piluitus_run_path"))
        for kind in log_kinds
    }
    return next(iter(run_ids)), paths


class _RunIdFilter(logging.Filter):
    """Attach the current process run ID to every record written to a file."""

    def __init__(self, run_id: str):
        super().__init__()
        self.run_id = run_id

    def filter(self, record: logging.LogRecord) -> bool:
        setattr(record, "run_id", self.run_id)
        return True


def _log_dedup_interval_seconds() -> float:
    """Return the configured identical-message suppression interval."""
    raw_value = str(Settings.LOG_DEDUP_INTERVAL_SECONDS)
    try:
        value = float(raw_value)
    except (TypeError, ValueError, OverflowError):
        return 15.0
    return value if math.isfinite(value) and value >= 0.0 else 15.0


def _log_interval_setting(name: str, default: float) -> float:
    """Read a non-negative finite logging interval from operational settings."""
    try:
        value = float(getattr(Settings, name, default))
    except (TypeError, ValueError, OverflowError):
        return default
    return value if math.isfinite(value) and value >= 0.0 else default


def _configure_run_file_logging() -> tuple[str, dict[str, str]]:
    """Create correlated, size-limited files for each logging theme in this run."""
    root_logger = logging.getLogger()
    log_kinds = (
        "session", "diagnostic", "errors",
        *_THEMATIC_LOG_KINDS, "verdicts",
    )
    existing_handlers = [
        handler for handler in root_logger.handlers
        if getattr(handler, "_piluitus_run_log", False)
    ]
    reusable_run = _reusable_run_log_paths(existing_handlers, log_kinds)
    if reusable_run is not None:
        return reusable_run

    # Discard stale/partial handlers before creating a fresh, correlated set.
    # Closing handlers flushes their buffers; their files are deliberately kept.
    for handler in existing_handlers:
        root_logger.removeHandler(handler)
        try:
            handler.close()
        except Exception:
            pass

    now = datetime.now().astimezone()
    run_id = f"{now.strftime('%Y%m%d_%H%M%S')}_{os.getpid()}_{uuid4().hex[:8]}"
    filename_stamp = now.strftime("%d%m%Y_%H.%M")
    log_dir_value = str(Settings.LOG_DIR).strip() or "logs"
    log_dir = Path(log_dir_value).expanduser()
    if not log_dir.is_absolute():
        log_dir = PROJECT_ROOT / log_dir

    names = {
        "session": f"session_{filename_stamp}",
        "diagnostic": f"diagnostic_{filename_stamp}",
        "errors": f"errors_log_{filename_stamp}",
        "shadow": f"shadow_{filename_stamp}",
        "signal": f"signal_{filename_stamp}",
        "market": f"market_{filename_stamp}",
        "execution": f"execution_{filename_stamp}",
        "verdicts": f"verdicts_{filename_stamp}_{run_id}",
    }
    suffix_number = 1
    while True:
        suffix = "" if suffix_number == 1 else f"_{suffix_number:02d}"
        candidate_paths = {
            kind: log_dir / f"{stem}{suffix}.log"
            for kind, stem in names.items()
        }
        if not any(path.exists() for path in candidate_paths.values()):
            break
        suffix_number += 1

    diagnostic_filter = _DiagnosticLogFilter()
    thematic_filters = {
        kind: _ThematicLogFilter(kind, diagnostic_filter)
        for kind in _THEMATIC_LOG_KINDS
    }
    filters: dict[str, logging.Filter] = {
        "session": _SessionLogFilter(
            diagnostic_filter, tuple(thematic_filters.values())
        ),
        "diagnostic": diagnostic_filter,
        "errors": _ErrorLogFilter(),
        **thematic_filters,
        "verdicts": _VerdictLogFilter(),
    }

    created_handlers: list[logging.Handler] = []
    paths: dict[str, str] = {}
    try:
        log_dir.mkdir(parents=True, exist_ok=True)
        for kind in log_kinds:
            path = candidate_paths[kind]
            handler = _DurableFileHandler(
                path,
                mode="x",
                encoding="utf-8",
                sync_interval_seconds=(
                    0.0 if kind == "errors" else _log_fsync_interval_seconds()
                ),
                max_bytes=_RUN_LOG_MAX_BYTES,
            )
            created_handlers.append(handler)
            handler.setLevel(logging.INFO)
            if kind == "verdicts":
                handler.setFormatter(_PrivacyFormatter("%(message)s"))
            else:
                handler.setFormatter(_PrivacyFormatter(
                    "%(asctime)s,%(msecs)03d [%(levelname)s] [RUN=%(run_id)s] %(name)s: %(message)s",
                    datefmt="%Y-%m-%d %H:%M:%S",
                ))
            handler.addFilter(_RunIdFilter(run_id))
            handler.addFilter(filters[kind])
            handler.addFilter(_RepeatMessageFilter(
                interval_seconds=_log_dedup_interval_seconds(),
                error_interval_seconds=_log_interval_setting("LOG_ERROR_DEDUP_INTERVAL_SECONDS", 60.0),
                status_interval_seconds=_log_interval_setting("LOG_STATUS_SAMPLE_INTERVAL_SECONDS", 60.0),
                summary_interval_seconds=_log_interval_setting("LOG_MARKET_SUMMARY_INTERVAL_SECONDS", 300.0),
            ))
            setattr(handler, "_piluitus_run_log", True)
            setattr(handler, "_piluitus_log_kind", kind)
            setattr(handler, "_piluitus_run_id", run_id)
            setattr(handler, "_piluitus_run_path", str(path))
            root_logger.addHandler(handler)
            paths[kind] = str(path)
        return run_id, paths
    except Exception as exc:
        # Initialization is all-or-nothing: never leave a partial handler set
        # attached, because the next setup call must start from a clean state.
        for handler in created_handlers:
            root_logger.removeHandler(handler)
            try:
                handler.close()
            except Exception:
                pass
        logger.warning(
            "Не удалось создать тематические журналы запуска (каталог=%s): %s",
            log_dir.name, type(exc).__name__,
        )
        return run_id, {}


RUN_ID, RUN_LOG_PATHS = _configure_run_file_logging()
logging.getLogger("Piluitus.Verdicts").setLevel(logging.INFO)
# Keep subsystem INFO records available to their dedicated file handlers without
# enabling DEBUG-level market noise.
for _thematic_logger_name in (
    "Piluitus.StrategyShadow",
    "Piluitus.SignalEngine",
    "Piluitus.FinamGateway",
    "Piluitus.Screener",
    "Piluitus.Market",
    "FinamCore.MarketLogger",
    "Piluitus.ExecutionLayer",
    "Piluitus.RiskManager",
    "Piluitus.RealMarketSim",
    "Piluitus.NewsParser",
):
    logging.getLogger(_thematic_logger_name).setLevel(logging.INFO)
_LOG_KINDS_FOR_STARTUP = (
    "session", "diagnostic", "errors", "shadow",
    "signal", "market", "execution", "verdicts",
)
logger.info(
    "[RUN START] id=%s; " + "; ".join(f"{kind}=%s" for kind in _LOG_KINDS_FOR_STARTUP),
    RUN_ID,
    *[
        Path(RUN_LOG_PATHS[kind]).name if RUN_LOG_PATHS.get(kind) else "unavailable"
        for kind in _LOG_KINDS_FOR_STARTUP
    ],
)
logger.info(
    "[LOG DURABILITY] non-error logs fsync interval=%.2fs; errors=fsync per record",
    _log_fsync_interval_seconds(),
)
logger.info(
    "[LOG ROTATION] max_bytes=%d (15 MiB) for every run log",
    _RUN_LOG_MAX_BYTES,
)
logger.info(
    "[LOG DEDUP] identical INFO=%.1fs; repeated exceptions=%.1fs; Finam status snapshots=%.1fs; market/position summaries=%.1fs; warnings and verdict blocks are preserved",
    _log_dedup_interval_seconds(),
    _log_interval_setting("LOG_ERROR_DEDUP_INTERVAL_SECONDS", 60.0),
    _log_interval_setting("LOG_STATUS_SAMPLE_INTERVAL_SECONDS", 60.0),
    _log_interval_setting("LOG_MARKET_SUMMARY_INTERVAL_SECONDS", 300.0),
)
logger.info(
    "[DIAGNOSTIC LOGGER READY] path=%s",
    Path(RUN_LOG_PATHS["diagnostic"]).name if RUN_LOG_PATHS.get("diagnostic") else "unavailable",
)
