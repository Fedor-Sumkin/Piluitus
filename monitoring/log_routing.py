"""Deterministic routing of PILUITUS log records into thematic run files."""
from __future__ import annotations

import logging
import time
from collections import OrderedDict
from threading import Lock


def _record_message(record: logging.LogRecord) -> str | None:
    """Format a record once while several thematic handlers inspect it."""
    cached = record.__dict__.get("_piluitus_message_cache")
    if cached is not None or "_piluitus_message_cache" in record.__dict__:
        return cached
    try:
        message = record.getMessage()
    except Exception:
        message = None
    # The same LogRecord is synchronously offered to all root handlers. Keep the
    # rendered text only for its short dispatch lifetime; do not cache globally.
    record.__dict__["_piluitus_message_cache"] = message
    return message


DIAGNOSTIC_MARKERS = (
    # Strategy quality diagnostics retained in diagnostic_*.log.
    "[CANDIDATE TTL]",
    "[POSITION SIZE]",
    "[POSITION SIZE FINAL]",
    "[SIGNAL GUARD]",
    "[RISK FINAL GATE]",
    "[PAPER DIAGNOSTIC WOULD-TRIGGER]",
    "[M1 HISTORY WARMUP]",
    "[M1 PATTERN]",
    "[NUMPY ИМПУЛЬС]",
    "[DIAGNOSTIC LOGGER READY]",
)


class DiagnosticLogFilter(logging.Filter):
    """Preserve the established diagnostic stream without mixing it with themes."""

    def filter(self, record: logging.LogRecord) -> bool:
        if record.levelno >= logging.ERROR or record.name == "Piluitus.Verdicts":
            return False
        message = _record_message(record)
        if message is None:
            return False
        return any(marker in message for marker in DIAGNOSTIC_MARKERS)


_THEMATIC_RULES = {
    "shadow": {
        "prefixes": ("Piluitus.StrategyShadow", "Piluitus.Shadow"),
        "markers": (
            "[STRATEGY SHADOW", "[SHADOW OUTCOME", "[SHADOW VALIDATION",
            "[SHADOW BE ARMED]", "[SHADOW BE TRIGGERED]",
        ),
    },
    "signal": {
        "prefixes": ("Piluitus.SignalEngine",),
        "markers": (
            "[SIGNAL ENGINE]", "[SIGNAL RUNTIME]", "[SIGNAL DECISION]",
            "[SIGNAL VERDICT]", "[SIGNAL CANDIDATE]",
            # Legacy message markers remain routed while the file is renamed.
        ),
    },
    "market": {
        "prefixes": ("Piluitus.FinamGateway", "Piluitus.Screener",
                     "Piluitus.Market",
                     "FinamCore.MarketLogger"),
        "markers": (
            "[FINAM", "[ORDER_BOOK", "[TRADE FLOW", "[OPEN POSITION BBO",
            "[MARKET DATA", "[BBO ", "[QUOTE ", "[WS ПОТОК ФИНАМ]",
            "Поток Finam активен:", "Finam ORDER_BOOK подписки синхронизированы:",
        ),
    },
    "execution": {
        "prefixes": ("Piluitus.ExecutionLayer", "Piluitus.RiskManager",
                     "Piluitus.RealMarketSim"),
        "markers": (
            "[EXECUTION", "[PAPER", "[POSITION", "[PORTFOLIO",
            "[STOP COOLDOWN", "[ENTRY SESSION GUARD]",
        ),
    },
}


# Build the marker index once. Log filters run for every record and every
# thematic handler, so rebuilding this mapping in the hot path adds avoidable
# allocation overhead. Keep all owners if a marker is intentionally shared.
_THEMATIC_MARKER_OWNERS: dict[str, frozenset[str]] = {}
_marker_owner_lists: dict[str, set[str]] = {}
for _owner, _rules in _THEMATIC_RULES.items():
    for _marker in _rules["markers"]:
        _marker_owner_lists.setdefault(_marker, set()).add(_owner)
_THEMATIC_MARKER_OWNERS = {
    marker: frozenset(owners)
    for marker, owners in _marker_owner_lists.items()
}


class ThematicLogFilter(logging.Filter):
    """Select one subsystem while leaving diagnostic-only records in diagnostics."""

    def __init__(self, kind: str,
                 diagnostic_filter: DiagnosticLogFilter | None = None) -> None:
        super().__init__()
        if kind not in _THEMATIC_RULES:
            raise ValueError(f"Unknown thematic log kind: {kind}")
        self.kind = kind
        self.diagnostic_filter = diagnostic_filter
        self.prefixes = _THEMATIC_RULES[kind]["prefixes"]
        self.markers = _THEMATIC_RULES[kind]["markers"]

    def filter(self, record: logging.LogRecord) -> bool:
        # Errors and critical records have a dedicated errors_*.log stream.
        # Do not duplicate them into thematic files; warnings remain visible
        # in their owning subsystem stream and are never rate-limited.
        if record.levelno >= logging.ERROR or record.name == "Piluitus.Verdicts":
            return False
        if self.diagnostic_filter and self.diagnostic_filter.filter(record):
            return False
        message = _record_message(record)
        if message is None:
            return False
        # Explicit event markers take precedence over broad subsystem logger
        # names. A subsystem can emit cross-cutting events, but each marked
        # event must have one deterministic thematic owner.
        matched_owners = {
            owner
            for marker, owners in _THEMATIC_MARKER_OWNERS.items()
            if marker in message
            for owner in owners
        }
        if matched_owners:
            return self.kind in matched_owners
        if record.name.startswith(self.prefixes):
            return True
        return False


class SessionLogFilter(logging.Filter):
    """Keep only general run lifecycle and messages not owned by another stream."""

    def __init__(self, diagnostic_filter: DiagnosticLogFilter,
                 thematic_filters: tuple[ThematicLogFilter, ...]) -> None:
        super().__init__()
        self.diagnostic_filter = diagnostic_filter
        self.thematic_filters = thematic_filters

    def filter(self, record: logging.LogRecord) -> bool:
        if record.levelno >= logging.ERROR or record.name == "Piluitus.Verdicts":
            return False
        if self.diagnostic_filter.filter(record):
            return False
        return not any(item.filter(record) for item in self.thematic_filters)


class ErrorLogFilter(logging.Filter):
    """Collect all errors and critical events independently of thematic routing."""

    def filter(self, record: logging.LogRecord) -> bool:
        return record.levelno >= logging.ERROR


class VerdictLogFilter(logging.Filter):
    """Keep the original human-readable verdict blocks in their own file."""

    def filter(self, record: logging.LogRecord) -> bool:
        # ERROR+ records have one authoritative destination: errors_*.log.
        # Keep normal verdict blocks in verdicts_*.log without duplicating
        # failures emitted by the verdict subsystem.
        return record.name == "Piluitus.Verdicts" and record.levelno < logging.ERROR


class RepeatMessageFilter(logging.Filter):
    """Rate-limit repeated operational noise without hiding distinct diagnostics."""

    _STATUS_MARKERS = ("Поток Finam активен:",)
    _SUMMARY_MARKERS = ("[ORDER_BOOK 60s]", "[TRADE FLOW 60s]", "[OPEN POSITION BBO 60s]", "[FUNNEL TURNOVER]")

    def __init__(
        self,
        interval_seconds: float = 15.0,
        error_interval_seconds: float = 60.0,
        status_interval_seconds: float = 60.0,
        summary_interval_seconds: float = 300.0,
        max_entries: int = 4096,
    ) -> None:
        super().__init__()
        self.interval_seconds = max(0.0, float(interval_seconds))
        self.error_interval_seconds = max(0.0, float(error_interval_seconds))
        self.status_interval_seconds = max(0.0, float(status_interval_seconds))
        self.summary_interval_seconds = max(0.0, float(summary_interval_seconds))
        self.max_entries = max(128, int(max_entries))
        self._seen: OrderedDict[tuple[object, ...], float] = OrderedDict()
        self._lock = Lock()

    def filter(self, record: logging.LogRecord) -> bool:
        if record.name == "Piluitus.Verdicts":
            return True

        interval = 0.0
        message = _record_message(record) or str(record.msg)
        status_marker = next(
            (marker for marker in self._STATUS_MARKERS if marker in message), None
        )
        if status_marker is not None and record.levelno == logging.INFO:
            interval = self.status_interval_seconds
            key = ("status", record.name, status_marker)
        elif record.levelno == logging.INFO and any(marker in message for marker in self._SUMMARY_MARKERS):
            marker = next(marker for marker in self._SUMMARY_MARKERS if marker in message)
            interval = self.summary_interval_seconds
            suffix = message.split(marker, 1)[1].strip()
            scope = suffix.split(None, 1)[0].strip(" ,;:") if marker == "[OPEN POSITION BBO 60s]" else "global"
            key = ("summary", record.name, marker, scope)
        elif record.levelno == logging.INFO:
            interval = self.interval_seconds
            key = ("info", record.name, record.levelno, message, repr(record.args))
        elif record.levelno >= logging.ERROR and record.exc_info:
            # Keep the first full traceback and a periodic recurrence marker;
            # plain errors and all warnings remain untouched.
            interval = self.error_interval_seconds
            exc_type, exc_value, _ = record.exc_info
            key = (
                "exception", record.name, record.pathname, record.lineno,
                message, repr(record.args),
                getattr(exc_type, "__name__", str(exc_type)), str(exc_value),
            )
        else:
            return True

        if interval <= 0.0:
            return True
        now = time.monotonic()
        with self._lock:
            previous = self._seen.get(key)
            if previous is not None and now - previous < interval:
                self._seen.move_to_end(key)
                return False
            self._seen[key] = now
            self._seen.move_to_end(key)
            while len(self._seen) > self.max_entries:
                self._seen.popitem(last=False)
        return True


def reusable_run_log_paths(
    existing_handlers: list[logging.Handler],
    log_kinds: tuple[str, ...],
) -> tuple[str, dict[str, str]] | None:
    """Return a reusable run only when its handler set is complete and healthy."""
    from pathlib import Path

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
            and bool(getattr(handler, "_piluitus_run_path", ""))
            and Path(str(getattr(handler, "_piluitus_run_path"))).is_file()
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
