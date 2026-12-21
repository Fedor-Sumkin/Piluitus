"""Bounded asynchronous SQLite research journal with 10 MiB rotating shards."""
from __future__ import annotations

from collections import Counter, deque
from datetime import datetime, timezone
import heapq
import json
import logging
import math
from pathlib import Path
import queue
import re
import sqlite3
import threading
import time
from typing import Any, Mapping

logger = logging.getLogger("Piluitus.FuturesDiagnostics")
_SECRET_PARTS = ("token", "secret", "password", "authorization", "api_key", "private_key")
_DEFAULT_MAX_FILE_BYTES = 10 * 1024 * 1024
_SQLITE_PAGE_BYTES = 4096
_HIGH_VOLUME_SEQUENCE_KEYS = {
    "bid_levels", "ask_levels", "bids", "asks", "depth_levels",
    "trade_prints", "raw_market_events", "ticks", "levels",
}
_SECRET_ASSIGNMENT = re.compile(
    r"""(?i)(["']?(?:access[_ -]?token|refresh[_ -]?token|token|password|secret|api[_ -]?key|authorization)["']?\s*[=:]\s*)(?:"[^"]*"|'[^']*'|[^\s,;}\]]+)"""
)
_BEARER_VALUE = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/-]+=*")
_ABSOLUTE_PATH = re.compile(r"(?i)(?:[A-Z]:[\\/]|/(?:home|users|mnt|tmp)/)[^\s:]+")
def _redact_diagnostic_text(value: str) -> str:
    safe = _BEARER_VALUE.sub("Bearer <REDACTED>", value)
    safe = _SECRET_ASSIGNMENT.sub(r"\1<REDACTED>", safe)
    return _ABSOLUTE_PATH.sub("<PATH>", safe)



def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _json_safe(value: Any, *, depth: int = 0) -> Any:
    if depth > 12:
        return "<max-depth>"
    if value is None or isinstance(value, (bool, int)):
        return value
    if isinstance(value, str):
        return _redact_diagnostic_text(value)[:2000]
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, Mapping):
        result = {}
        for key, item in value.items():
            name = str(key)
            lowered = name.lower()
            if any(part in lowered for part in _SECRET_PARTS):
                result[name] = "<redacted>"
            elif lowered in _HIGH_VOLUME_SEQUENCE_KEYS and isinstance(item, (list, tuple, deque)):
                result[name] = {
                    "omitted": True,
                    "item_count": len(item),
                    "reason": "HIGH_VOLUME_RAW_MARKET_DATA",
                }
            else:
                result[name] = _json_safe(item, depth=depth + 1)
        return result
    if isinstance(value, (list, tuple, deque)):
        return [_json_safe(item, depth=depth + 1) for item in list(value)[:256]]
    if hasattr(value, "isoformat") and callable(value.isoformat):
        try:
            return value.isoformat()
        except Exception:
            pass
    return str(value)[:2000]


class FuturesResearchJournal:
    """Append-only diagnostic journal split into strictly size-bounded SQLite files.

    Files are named research_000001.sqlite3, research_000002.sqlite3, etc.
    Existing unsplit research.sqlite3 databases are migrated before new writes.
    """

    TABLES = {
        "market_events": """CREATE TABLE IF NOT EXISTS market_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT, recorded_at TEXT NOT NULL,
            event_at TEXT, symbol TEXT NOT NULL, event_type TEXT NOT NULL,
            outcome TEXT NOT NULL, payload_json TEXT NOT NULL
        )""",
        "strategy_decisions": """CREATE TABLE IF NOT EXISTS strategy_decisions (
            id INTEGER PRIMARY KEY AUTOINCREMENT, recorded_at TEXT NOT NULL,
            symbol TEXT NOT NULL, status TEXT NOT NULL, reason TEXT,
            payload_json TEXT NOT NULL
        )""",
        "paper_events": """CREATE TABLE IF NOT EXISTS paper_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT, recorded_at TEXT NOT NULL,
            symbol TEXT, event_type TEXT NOT NULL, payload_json TEXT NOT NULL
        )""",
        "system_metrics": """CREATE TABLE IF NOT EXISTS system_metrics (
            id INTEGER PRIMARY KEY AUTOINCREMENT, recorded_at TEXT NOT NULL,
            component TEXT NOT NULL, payload_json TEXT NOT NULL
        )""",
        "runtime_events": """CREATE TABLE IF NOT EXISTS runtime_events (
            id INTEGER PRIMARY KEY AUTOINCREMENT, recorded_at TEXT NOT NULL,
            level TEXT NOT NULL, event_type TEXT NOT NULL, payload_json TEXT NOT NULL
        )""",
    }
    INDEXES = (
        "CREATE INDEX IF NOT EXISTS idx_market_symbol_time ON market_events(symbol,recorded_at)",
        "CREATE INDEX IF NOT EXISTS idx_market_type_time ON market_events(event_type,recorded_at)",
        "CREATE INDEX IF NOT EXISTS idx_decisions_symbol_time ON strategy_decisions(symbol,recorded_at)",
        "CREATE INDEX IF NOT EXISTS idx_decisions_status_time ON strategy_decisions(status,recorded_at)",
        "CREATE INDEX IF NOT EXISTS idx_paper_symbol_time ON paper_events(symbol,recorded_at)",
        "CREATE INDEX IF NOT EXISTS idx_metrics_component_time ON system_metrics(component,recorded_at)",
    )

    def __init__(
        self, storage_path: str | Path = "logs/futures/research.sqlite3", *,
        queue_capacity: int = 20000, batch_size: int = 250,
        flush_interval_sec: float = 1.0, retention_days: int = 30,
        max_file_bytes: int = _DEFAULT_MAX_FILE_BYTES,
        market_event_aggregation_interval_sec: float = 15.0,
    ) -> None:
        if isinstance(queue_capacity, bool) or not isinstance(queue_capacity, int) or queue_capacity < 1:
            raise ValueError("queue_capacity must be a positive integer")
        if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size < 1:
            raise ValueError("batch_size must be a positive integer")
        if not math.isfinite(float(flush_interval_sec)) or float(flush_interval_sec) <= 0:
            raise ValueError("flush_interval_sec must be finite and positive")
        if isinstance(retention_days, bool) or not isinstance(retention_days, int) or retention_days < 1:
            raise ValueError("retention_days must be a positive integer")
        if isinstance(max_file_bytes, bool) or not isinstance(max_file_bytes, int) or max_file_bytes < 65536:
            raise ValueError("max_file_bytes must be an integer of at least 65536 bytes")
        try:
            event_aggregation_interval = float(market_event_aggregation_interval_sec)
        except (TypeError, ValueError, OverflowError):
            raise ValueError("market_event_aggregation_interval_sec must be finite and positive") from None
        if not math.isfinite(event_aggregation_interval) or event_aggregation_interval <= 0:
            raise ValueError("market_event_aggregation_interval_sec must be finite and positive")
        self.market_event_aggregation_interval_sec = event_aggregation_interval
        # Strategy observations are emitted on the same high-frequency feed path;
        # coalesce repeated equivalent decisions on the same window as feed events.
        self.strategy_decision_aggregation_interval_sec = event_aggregation_interval
        self.path = Path(storage_path).expanduser()
        self.max_file_bytes = max_file_bytes
        self.max_pages = max_file_bytes // _SQLITE_PAGE_BYTES
        self.queue: queue.Queue = queue.Queue(maxsize=queue_capacity)
        self.batch_size = batch_size
        self.flush_interval_sec = float(flush_interval_sec)
        self.retention_days = retention_days
        self._lock = threading.Lock()
        self._counts: Counter[str] = Counter()
        self._latencies_ms: deque[float] = deque(maxlen=10000)
        self._event_latencies_ms: deque[float] = deque(maxlen=10000)
        self._last_error: str | None = None
        self._last_write_at: str | None = None
        self._started = False
        self._stopping = threading.Event()
        self._thread: threading.Thread | None = None
        self._connection: sqlite3.Connection | None = None
        self._active_index = 0
        self._active_row_count = 0
        self._market_event_aggregates: dict[tuple[str, str, str], dict[str, Any]] = {}
        self._market_event_last_flush: dict[tuple[str, str, str], float] = {}
        self._strategy_decision_aggregates: dict[tuple[Any, ...], dict[str, Any]] = {}

    def _shard_path(self, index: int) -> Path:
        return self.path.with_name(f"{self.path.stem}_{index:06d}{self.path.suffix or '.sqlite3'}")

    def _list_shards(self) -> list[tuple[int, Path]]:
        pattern = re.compile(
            rf"^{re.escape(self.path.stem)}_(\d{{6}}){re.escape(self.path.suffix or '.sqlite3')}$"
        )
        found = []
        if self.path.parent.exists():
            for candidate in self.path.parent.iterdir():
                match = pattern.match(candidate.name)
                if match and candidate.is_file():
                    found.append((int(match.group(1)), candidate))
        return sorted(found)

    def start(self) -> None:
        with self._lock:
            if self._started:
                if self._thread is not None and not self._thread.is_alive():
                    raise RuntimeError("RESEARCH_JOURNAL_WRITER_STOPPED_UNEXPECTEDLY")
                return
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._started = True
            self._thread = threading.Thread(
                target=self._writer_loop, name="futures-diagnostics-writer", daemon=True,
            )
            self._thread.start()
        self.record_runtime_event("INFO", "JOURNAL_STARTED", {
            "database_pattern": str(self._shard_path(1)),
            "max_file_bytes": self.max_file_bytes,
            "retention_days": self.retention_days,
            "queue_capacity": self.queue.maxsize,
        })

    def _writer_accepting(self) -> bool:
        """Return false once a started writer has exited; never queue into a dead worker."""
        thread = self._thread
        return bool(
            self._started
            and not self._stopping.is_set()
            and (thread is None or thread.is_alive())
        )

    def _submit(self, table: str, values: tuple[Any, ...]) -> bool:
        if not self._writer_accepting():
            with self._lock:
                self._counts["not_running"] += 1
            return False
        try:
            self.queue.put_nowait((table, values))
            with self._lock:
                self._counts["enqueued"] += 1
            return True
        except queue.Full:
            with self._lock:
                self._counts["queue_dropped"] += 1
            return False

    @staticmethod
    def _event_timestamp(event: Mapping[str, Any], kind: str) -> str | None:
        value = event.get("timestamp") or event.get("datetime") or event.get("time")
        if value in (None, "") and kind == "ORDER_BOOK":
            value = event.get("order_book_timestamp")
        if value in (None, ""):
            return None
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            try:
                if math.isfinite(float(value)) and float(value) > 0:
                    return datetime.fromtimestamp(float(value), timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
            except (OverflowError, OSError, ValueError):
                return None
        return str(value)

    @staticmethod
    def _event_summary_features(event: Mapping[str, Any], kind: str) -> dict[str, Any]:
        """Extract only small, useful top-of-book or last-trade fields."""
        def scalar(value: Any) -> str | None:
            if value is None:
                return None
            try:
                rendered = str(value).strip()
            except Exception:
                return None
            return rendered[:64] if rendered else None

        def first_level(levels: Any) -> tuple[Any, Any]:
            if not isinstance(levels, (list, tuple)) or not levels:
                return None, None
            level = levels[0]
            if isinstance(level, Mapping):
                return level.get("price"), level.get("size", level.get("quantity", level.get("volume")))
            if isinstance(level, (list, tuple)) and len(level) >= 2:
                return level[0], level[1]
            return getattr(level, "price", None), getattr(
                level, "size", getattr(level, "quantity", getattr(level, "volume", None))
            )

        features: dict[str, Any] = {}
        if kind == "ORDER_BOOK":
            bid_price, bid_quantity = first_level(event.get("bid_levels"))
            ask_price, ask_quantity = first_level(event.get("ask_levels"))
            features = {
                "best_bid_price": scalar(bid_price),
                "best_bid_quantity": scalar(bid_quantity),
                "best_ask_price": scalar(ask_price),
                "best_ask_quantity": scalar(ask_quantity),
            }
        elif kind in {"INSTRUMENT_TRADE", "INSTRUMENT_TRADES"}:
            features = {
                "trade_price": scalar(event.get("price")),
                "trade_quantity": scalar(
                    event.get("size", event.get("quantity", event.get("volume")))
                ),
                "trade_side": scalar(event.get("side")),
            }

        raw_reason = event.get("_diagnostic_rejection_reason")
        if raw_reason not in (None, ""):
            # Persist a stable, bounded reason code only. Never copy exception
            # text, IDs, provider payloads, paths, or credentials into Research.
            parts = [
                part.strip().upper()
                for part in str(raw_reason).strip().split(":")
                if part.strip()
            ]
            reason = parts[0][:64] if parts else ""
            # Preserve compact, stable provider/validator sub-reasons; discard
            # exception descriptions and arbitrary details after MALFORMED_EVENT.
            if reason == "INVALID_PROVIDER_BOOK" and len(parts) > 1:
                subreason = re.sub(r"[^A-Z0-9_]", "_", parts[1])[:48].strip("_")
                if subreason:
                    reason = f"{reason}:{subreason}"
            if reason:
                features["rejection_reason"] = reason
        return features

    def _market_event_row(
        self, key: tuple[str, str, str], aggregate: Mapping[str, Any]
    ) -> tuple[Any, ...]:
        symbol, kind, outcome = key
        latency_count = int(aggregate.get("latency_count", 0))
        latency_sum = float(aggregate.get("latency_sum", 0.0))
        latency_summary = {
            "count": latency_count,
            "min_ms": aggregate.get("min_processing_latency_ms"),
            "max_ms": aggregate.get("max_processing_latency_ms"),
            "mean_ms": round(latency_sum / latency_count, 3) if latency_count else None,
        }
        payload = {
            "aggregated": True,
            "sample_count": int(aggregate.get("count", 0)),
            "first_seen_at": aggregate.get("first_seen_at"),
            "last_seen_at": aggregate.get("last_seen_at"),
            "processing_latency_ms": latency_summary,
            "last_processing_latency_ms": aggregate.get("last_processing_latency_ms"),
            "last_exchange_event_age_sec": aggregate.get("last_exchange_event_age_sec"),
            "last_event_metrics": dict(aggregate.get("last_event_metrics", {})),
            "rejection_reason_counts": dict(aggregate.get("rejection_reason_counts", {})),
            "raw_event_payload_stored": False,
        }
        if "legacy_source_rows" in aggregate:
            payload["legacy_source_rows"] = int(aggregate["legacy_source_rows"])
            payload["legacy_payload_compacted"] = True
        return (
            str(aggregate.get("last_seen_at") or _utc_now()),
            aggregate.get("event_at"), symbol[:128], kind[:64], outcome[:64],
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
        )

    def record_market_event(
        self, event: Mapping[str, Any], outcome: str = "CONSUMER_RECEIVED"
    ) -> bool:
        """Aggregate accepted and rejected feed events; never persist raw depth payloads."""
        if not isinstance(event, Mapping):
            return False
        if not self._writer_accepting():
            with self._lock:
                self._counts["not_running"] += 1
            return False

        raw_latency = event.get("_processing_latency_ms")
        latency: float | None = None
        try:
            candidate = float(raw_latency)
            if math.isfinite(candidate) and candidate >= 0:
                latency = candidate
        except (TypeError, ValueError, OverflowError):
            pass
        try:
            age_candidate = float(event.get("_exchange_event_age_sec"))
            age = age_candidate if math.isfinite(age_candidate) else None
        except (TypeError, ValueError, OverflowError):
            age = None

        symbol = str(event.get("symbol") or event.get("ticker") or event.get("security_code") or "").strip().upper()
        kind = str(event.get("event_type") or "UNKNOWN").strip().upper()
        outcome_key = str(outcome or "UNKNOWN").strip().upper()
        event_at = self._event_timestamp(event, kind)
        observed_at = _utc_now()
        features = self._event_summary_features(event, kind)

        with self._lock:
            if latency is not None:
                self._event_latencies_ms.append(latency)
            self._counts["market_events_seen"] += 1
            if outcome_key == "ACCEPTED":
                self._counts["market_events_accepted"] += 1
            else:
                self._counts["market_events_nonaccepted"] += 1

            key = (symbol, kind, outcome_key)
            aggregate = self._market_event_aggregates.get(key)
            if aggregate is None:
                aggregate = {
                    "count": 0, "first_seen_at": observed_at,
                    "last_seen_at": observed_at, "event_at": event_at,
                    "last_processing_latency_ms": None,
                    "last_exchange_event_age_sec": None,
                    "latency_count": 0, "latency_sum": 0.0,
                    "min_processing_latency_ms": None,
                    "max_processing_latency_ms": None,
                    "last_event_metrics": {},
                    "rejection_reason_counts": {},
                }
                self._market_event_aggregates[key] = aggregate
            aggregate["count"] += 1
            aggregate["last_seen_at"] = observed_at
            aggregate["event_at"] = event_at
            if latency is not None:
                aggregate["latency_count"] += 1
                aggregate["latency_sum"] += latency
                aggregate["last_processing_latency_ms"] = latency
                minimum = aggregate["min_processing_latency_ms"]
                maximum = aggregate["max_processing_latency_ms"]
                aggregate["min_processing_latency_ms"] = latency if minimum is None else min(minimum, latency)
                aggregate["max_processing_latency_ms"] = latency if maximum is None else max(maximum, latency)
            if age is not None:
                aggregate["last_exchange_event_age_sec"] = age
            if features:
                aggregate["last_event_metrics"] = features
            rejection_reason = features.get("rejection_reason")
            if rejection_reason:
                reason_counts = aggregate.setdefault("rejection_reason_counts", {})
                reason_counts[rejection_reason] = int(
                    reason_counts.get(rejection_reason, 0) or 0
                ) + 1

            now = time.monotonic()
            last_flush = self._market_event_last_flush.get(key)
            if last_flush is None or now - last_flush >= self.market_event_aggregation_interval_sec:
                flushed = dict(aggregate)
                self._market_event_aggregates.pop(key, None)
                self._market_event_last_flush[key] = now
            else:
                flushed = None

        if flushed is None:
            return True
        return self._submit("market_events", self._market_event_row(key, flushed))

    def _flush_pending_market_event_aggregates(self) -> None:
        """Persist the final compact anomaly summaries during orderly shutdown."""
        with self._lock:
            pending = list(self._market_event_aggregates.items())
            self._market_event_aggregates.clear()
        for key, aggregate in pending:
            self._submit("market_events", self._market_event_row(key, aggregate))

    def _strategy_decision_row(
        self, key: tuple[Any, ...], aggregate: Mapping[str, Any]
    ) -> tuple[Any, ...]:
        symbol, status, reason = key[:3]
        payload = dict(aggregate.get("last_observation", {}))
        payload.update({
            "aggregated": True,
            "sample_count": int(aggregate.get("sample_count", 0)),
            "first_seen_at": aggregate.get("first_seen_at"),
            "last_seen_at": aggregate.get("last_seen_at"),
            "metric_ranges": dict(aggregate.get("metric_ranges", {})),
        })
        return (
            str(aggregate.get("last_seen_at") or _utc_now()),
            str(symbol)[:128], str(status)[:64], str(reason)[:256],
            json.dumps(_json_safe(payload), ensure_ascii=False, separators=(",", ":")),
        )

    def record_strategy_decision(self, observation: Any) -> bool:
        """Coalesce repeated equivalent observations while preserving decision changes."""
        if not self._started or self._stopping.is_set():
            with self._lock:
                self._counts["not_running"] += 1
            return False

        scenario = getattr(observation, "scenario", None)
        flow = getattr(observation, "order_flow", None)
        structure = getattr(observation, "structure", None)
        row = {
            "closed_bar_count": getattr(observation, "closed_bar_count", None),
            "setup": getattr(scenario, "setup", None),
            "direction": getattr(scenario, "direction", None),
            "evidence": list(getattr(scenario, "evidence", ()) or ()),
            "blockers": list(getattr(scenario, "blockers", ()) or ()),
            "structure_reason": getattr(structure, "reason", None),
            "structure_age_sec": getattr(
                getattr(structure, "context", None), "structure_age_sec", None
            ),
            "flow_valid": bool(getattr(flow, "valid", False)),
            "book_quantity_unit": getattr(flow, "quantity_unit", None),
            "trade_quantity_unit": getattr(flow, "trade_quantity_unit", None),
            "book_age_sec": getattr(flow, "book_age_sec", None),
            "trade_age_sec": getattr(flow, "trade_age_sec", None),
            "stale_trade_count": getattr(flow, "stale_trade_count", None),
            "trade_data_available": bool(getattr(flow, "trade_data_available", False)),
            "trade_data_fresh": bool(getattr(flow, "trade_data_fresh", False)),
            "spread_ticks": getattr(flow, "spread_ticks", None),
            "queue_imbalance": getattr(flow, "queue_imbalance", None),
            "order_flow_imbalance": getattr(flow, "order_flow_imbalance", None),
            "normalized_order_flow_imbalance": getattr(
                flow, "normalized_order_flow_imbalance", None
            ),
            "book_depth_bid": str(getattr(flow, "depth_bid", "")) if flow is not None else None,
            "book_depth_ask": str(getattr(flow, "depth_ask", "")) if flow is not None else None,
            "trade_delta": str(getattr(flow, "trade_delta", "")) if flow is not None else None,
            "trade_imbalance": getattr(flow, "trade_imbalance", None),
            "classified_trade_ratio": getattr(flow, "classified_trade_ratio", None),
        }
        symbol = str(getattr(observation, "symbol", "") or "").upper()[:128]
        status = str(getattr(observation, "status", "UNKNOWN"))[:64]
        reason = str(getattr(observation, "reason", "") or "")[:256]
        key = (
            symbol, status, reason, str(row["setup"] or ""),
            str(row["direction"] or ""),
            tuple(str(item) for item in row["evidence"]),
            tuple(str(item) for item in row["blockers"]),
            str(row["structure_reason"] or ""), bool(row["flow_valid"]),
            str(row["book_quantity_unit"] or ""), str(row["trade_quantity_unit"] or ""),
        )
        observed_at = _utc_now()
        now = time.monotonic()
        metric_names = (
            "structure_age_sec", "book_age_sec", "trade_age_sec",
            "stale_trade_count", "spread_ticks", "queue_imbalance",
            "order_flow_imbalance", "normalized_order_flow_imbalance",
            "trade_imbalance", "classified_trade_ratio",
        )
        with self._lock:
            self._counts["strategy_decisions_seen"] += 1
            aggregate = self._strategy_decision_aggregates.get(key)
            if aggregate is None:
                aggregate = {
                    "sample_count": 0,
                    "first_seen_at": observed_at,
                    "last_seen_at": observed_at,
                    "window_started_monotonic": now,
                    "last_observation": {},
                    "metric_ranges": {},
                }
                self._strategy_decision_aggregates[key] = aggregate
            else:
                self._counts["strategy_decisions_compacted"] += 1

            aggregate["sample_count"] += 1
            aggregate["last_seen_at"] = observed_at
            aggregate["last_observation"] = row
            for name in metric_names:
                try:
                    value = float(row[name])
                    if not math.isfinite(value):
                        continue
                except (TypeError, ValueError, OverflowError):
                    continue
                metric = aggregate["metric_ranges"].get(name)
                if metric is None:
                    aggregate["metric_ranges"][name] = {
                        "min": value, "max": value, "last": value,
                        "sum": value, "count": 1,
                    }
                else:
                    metric["min"] = min(float(metric["min"]), value)
                    metric["max"] = max(float(metric["max"]), value)
                    metric["last"] = value
                    metric["sum"] = float(metric.get("sum", 0.0)) + value
                    metric["count"] = int(metric.get("count", 0) or 0) + 1
        return True

    def _flush_strategy_decision_aggregates(self, *, force: bool = False) -> int:
        """Persist expired decision aggregates; close() forces the final partial window."""
        now = time.monotonic()
        ready: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
        with self._lock:
            for key, aggregate in list(self._strategy_decision_aggregates.items()):
                age = now - float(aggregate.get("window_started_monotonic", now))
                if force or age >= self.strategy_decision_aggregation_interval_sec:
                    ready.append((key, self._strategy_decision_aggregates.pop(key)))
        submitted = 0
        for key, aggregate in ready:
            if self._submit("strategy_decisions", self._strategy_decision_row(key, aggregate)):
                submitted += 1
        return submitted

    def record_paper_event(self, event_type: str, payload: Mapping[str, Any]) -> bool:
        safe = _json_safe(dict(payload))
        symbol = str(safe.get("symbol") or "").upper() if isinstance(safe, dict) else ""
        return self._submit("paper_events", (
            _utc_now(), symbol[:128], str(event_type)[:64],
            json.dumps(safe, ensure_ascii=False, separators=(",", ":")),
        ))

    def record_system_metrics(self, component: str, payload: Mapping[str, Any]) -> bool:
        safe = _json_safe(dict(payload))
        return self._submit("system_metrics", (
            _utc_now(), str(component)[:64],
            json.dumps(safe, ensure_ascii=False, separators=(",", ":")),
        ))

    def record_runtime_event(self, level: str, event_type: str, payload: Mapping[str, Any]) -> bool:
        safe = _json_safe(dict(payload))
        return self._submit("runtime_events", (
            _utc_now(), str(level).upper()[:16], str(event_type)[:96],
            json.dumps(safe, ensure_ascii=False, separators=(",", ":")),
        ))

    COLUMN_NAMES = {
        "market_events": ("id", "recorded_at", "event_at", "symbol", "event_type", "outcome", "payload_json"),
        "strategy_decisions": ("id", "recorded_at", "symbol", "status", "reason", "payload_json"),
        "paper_events": ("id", "recorded_at", "symbol", "event_type", "payload_json"),
        "system_metrics": ("id", "recorded_at", "component", "payload_json"),
        "runtime_events": ("id", "recorded_at", "level", "event_type", "payload_json"),
    }

    @classmethod
    def _insert(cls, connection: sqlite3.Connection, table: str, rows: list[tuple[Any, ...]]) -> None:
        columns = cls.COLUMN_NAMES[table]
        value_count = len(rows[0])
        if value_count == len(columns) - 1:
            # Live records omit the AUTOINCREMENT primary key.
            columns = columns[1:]
        elif value_count != len(columns):
            raise ValueError(f"Invalid {table} journal row width: {value_count}")
        column_sql = ",".join(f'"{column}"' for column in columns)
        placeholders = ",".join("?" for _ in columns)
        connection.executemany(
            f'INSERT INTO "{table}" ({column_sql}) VALUES ({placeholders})',
            rows,
        )

    def _open_shard(self, index: int, *, create: bool) -> sqlite3.Connection:
        path = self._shard_path(index)
        exists = path.exists()
        if create and exists:
            raise FileExistsError(path)
        connection = sqlite3.connect(str(path), timeout=10.0)
        try:
            if not exists:
                connection.execute(f"PRAGMA page_size={_SQLITE_PAGE_BYTES}")
            connection.execute("PRAGMA journal_mode=DELETE")
            connection.execute("PRAGMA synchronous=NORMAL")
            connection.execute("PRAGMA busy_timeout=10000")
            actual_page_size = int(connection.execute("PRAGMA page_size").fetchone()[0])
            limit_pages = max(1, self.max_file_bytes // actual_page_size)
            current_pages = int(connection.execute("PRAGMA page_count").fetchone()[0])
            if current_pages > limit_pages:
                raise RuntimeError("EXISTING_RESEARCH_SHARD_EXCEEDS_CONFIGURED_SIZE_LIMIT")
            connection.execute(f"PRAGMA max_page_count={limit_pages}")
            for statement in self.TABLES.values():
                connection.execute(statement)
            for statement in self.INDEXES:
                connection.execute(statement)
            connection.commit()
            if path.stat().st_size > self.max_file_bytes:
                raise RuntimeError("RESEARCH_SHARD_SIZE_LIMIT_EXCEEDED")
            return connection
        except Exception:
            connection.close()
            raise

    def _set_active(self, connection: sqlite3.Connection, index: int) -> None:
        self._connection = connection
        self._active_index = index
        self._active_row_count = sum(
            int(connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0])
            for table in self.TABLES
        )

    def _rotate(self) -> None:
        if self._connection is not None:
            self._connection.commit()
            self._connection.close()
        next_index = self._active_index + 1
        while self._shard_path(next_index).exists():
            next_index += 1
        connection = self._open_shard(next_index, create=True)
        self._set_active(connection, next_index)
        with self._lock:
            self._counts["rotations"] += 1
        logger.info(
            "Futures research journal rotated: shard=%s max_bytes=%d",
            self._shard_path(next_index).name, self.max_file_bytes,
        )

    @staticmethod
    def _is_database_full(exc: sqlite3.Error) -> bool:
        code = getattr(exc, "sqlite_errorcode", None)
        return code == sqlite3.SQLITE_FULL or "database or disk is full" in str(exc).lower()

    def _append_entries(self, entries: list[tuple[str, tuple[Any, ...]]]) -> None:
        if not entries:
            return
        if self._connection is None:
            raise RuntimeError("RESEARCH_JOURNAL_STORAGE_NOT_OPEN")
        grouped: dict[str, list[tuple[Any, ...]]] = {}
        for table, row in entries:
            grouped.setdefault(table, []).append(row)
        try:
            self._connection.execute("BEGIN")
            for table, rows in grouped.items():
                self._insert(self._connection, table, rows)
            self._connection.commit()
            self._active_row_count += len(entries)
        except sqlite3.Error as exc:
            self._connection.rollback()
            if not self._is_database_full(exc):
                raise
            if self._active_row_count > 0:
                self._rotate()
                self._append_entries(entries)
                return
            if len(entries) > 1:
                midpoint = len(entries) // 2
                self._append_entries(entries[:midpoint])
                self._append_entries(entries[midpoint:])
                return
            raise RuntimeError("ONE_RESEARCH_EVENT_EXCEEDS_MAX_FILE_SIZE") from exc

    def _compact_legacy_market_rows(self, source: sqlite3.Connection):
        """Stream old raw market rows into the current compact 15-second summaries."""
        cursor = source.execute(
            "SELECT id,recorded_at,event_at,symbol,event_type,outcome,payload_json "
            "FROM market_events ORDER BY recorded_at,id"
        )
        pending: dict[tuple[str, str, str], dict[str, Any]] = {}
        current_bucket: Any = None

        def flush():
            ordered = sorted(
                pending.items(),
                key=lambda item: (
                    str(item[1].get("last_seen_at") or ""),
                    item[0],
                ),
            )
            for key, aggregate in ordered:
                yield (
                    str(aggregate.get("last_seen_at") or _utc_now()),
                    "market_events",
                    self._market_event_row(key, aggregate),
                )

        for row_id, recorded_at, event_at, symbol, kind, outcome, payload_json in cursor:
            observed = str(recorded_at or _utc_now())
            try:
                parsed = datetime.fromisoformat(observed.replace("Z", "+00:00"))
                if parsed.tzinfo is None:
                    parsed = parsed.replace(tzinfo=timezone.utc)
                bucket: Any = int(
                    parsed.timestamp() // self.market_event_aggregation_interval_sec
                )
            except (TypeError, ValueError, OverflowError):
                bucket = ("unbucketed", int(row_id))

            if current_bucket is not None and bucket != current_bucket:
                yield from flush()
                pending.clear()
            current_bucket = bucket

            key = (
                str(symbol or "").strip().upper(),
                str(kind or "UNKNOWN").strip().upper(),
                str(outcome or "UNKNOWN").strip().upper(),
            )
            try:
                decoded = json.loads(payload_json or "{}")
            except (TypeError, ValueError):
                decoded = {}
            payload = decoded if isinstance(decoded, Mapping) else {}
            aggregate = pending.get(key)
            if aggregate is None:
                aggregate = {
                    "count": 0,
                    "legacy_source_rows": 0,
                    "first_seen_at": str(payload.get("first_seen_at") or observed),
                    "last_seen_at": observed,
                    "event_at": event_at,
                    "last_processing_latency_ms": None,
                    "last_exchange_event_age_sec": None,
                    "latency_count": 0,
                    "latency_sum": 0.0,
                    "min_processing_latency_ms": None,
                    "max_processing_latency_ms": None,
                    "last_event_metrics": {},
                }
                pending[key] = aggregate

            try:
                sample_count = int(payload.get("sample_count", 1))
            except (TypeError, ValueError, OverflowError):
                sample_count = 1
            if sample_count < 1:
                sample_count = 1
            aggregate["count"] += sample_count
            aggregate["legacy_source_rows"] += 1
            aggregate["last_seen_at"] = str(payload.get("last_seen_at") or observed)
            aggregate["event_at"] = event_at

            metrics = payload.get("last_event_metrics")
            if isinstance(metrics, Mapping):
                allowed_metrics = (
                    "best_bid_price", "best_bid_quantity",
                    "best_ask_price", "best_ask_quantity",
                    "trade_price", "trade_quantity", "trade_side",
                )
                aggregate["last_event_metrics"] = {
                    name: str(metrics[name])[:64]
                    for name in allowed_metrics if metrics.get(name) is not None
                }
            else:
                event_fields: dict[str, Any] = {}
                for nested_key in ("event", "data", "payload", "raw_event", "market_event"):
                    nested = payload.get(nested_key)
                    if isinstance(nested, Mapping):
                        event_fields.update(nested)
                event_fields.update(payload)
                features = self._event_summary_features(event_fields, key[1])
                if features:
                    aggregate["last_event_metrics"] = features

            latency_block = payload.get("processing_latency_ms")
            latency_value = None
            latency_samples = 0
            latency_min = None
            latency_max = None
            if isinstance(latency_block, Mapping):
                try:
                    latency_samples = max(0, int(latency_block.get("count", 0) or 0))
                except (TypeError, ValueError, OverflowError):
                    latency_samples = 0
                try:
                    latency_value = float(latency_block.get("mean_ms"))
                except (TypeError, ValueError, OverflowError):
                    latency_value = None
                latency_min = latency_block.get("min_ms")
                latency_max = latency_block.get("max_ms")
            else:
                raw_latency = payload.get(
                    "last_processing_latency_ms",
                    payload.get("_processing_latency_ms", latency_block),
                )
                try:
                    latency_value = float(raw_latency)
                    latency_samples = 1
                except (TypeError, ValueError, OverflowError):
                    latency_value = None
            if latency_value is not None and math.isfinite(latency_value) and latency_samples > 0:
                aggregate["latency_count"] += latency_samples
                aggregate["latency_sum"] += latency_value * latency_samples
                aggregate["last_processing_latency_ms"] = latency_value
                try:
                    minimum = float(latency_min) if latency_min is not None else latency_value
                    maximum = float(latency_max) if latency_max is not None else latency_value
                    if not math.isfinite(minimum) or not math.isfinite(maximum):
                        raise ValueError
                except (TypeError, ValueError, OverflowError):
                    minimum = maximum = latency_value
                old_min = aggregate["min_processing_latency_ms"]
                old_max = aggregate["max_processing_latency_ms"]
                aggregate["min_processing_latency_ms"] = (
                    minimum if old_min is None else min(old_min, minimum)
                )
                aggregate["max_processing_latency_ms"] = (
                    maximum if old_max is None else max(old_max, maximum)
                )

            raw_age = payload.get(
                "last_exchange_event_age_sec", payload.get("_exchange_event_age_sec")
            )
            try:
                parsed_age = float(raw_age)
                if math.isfinite(parsed_age):
                    aggregate["last_exchange_event_age_sec"] = parsed_age
            except (TypeError, ValueError, OverflowError):
                pass

        if pending:
            yield from flush()

    def _migrate_legacy_database(self) -> None:
        if not self.path.exists():
            return
        if self._list_shards():
            # A prior interrupted migration is handled by the explicit marker below.
            marker = self.path.with_suffix(self.path.suffix + ".migration")
            if not marker.exists():
                raise RuntimeError("LEGACY_AND_ROTATED_RESEARCH_DATABASES_BOTH_EXIST")
        else:
            marker = self.path.with_suffix(self.path.suffix + ".migration")

        if marker.exists():
            try:
                start_index = int(marker.read_text(encoding="ascii").strip())
            except (OSError, ValueError):
                start_index = (self._list_shards()[-1][0] + 1) if self._list_shards() else 1
            for index, shard in self._list_shards():
                if index >= start_index:
                    shard.unlink(missing_ok=True)
        else:
            existing = self._list_shards()
            start_index = existing[-1][0] + 1 if existing else 1
            marker.write_text(str(start_index), encoding="ascii")

        source = sqlite3.connect(f"file:{self.path}?mode=ro", uri=True, timeout=30.0)
        try:
            check = source.execute("PRAGMA quick_check").fetchone()
            if not check or check[0] != "ok":
                raise RuntimeError("LEGACY_RESEARCH_DATABASE_INTEGRITY_CHECK_FAILED")
            source_tables = {
                row[0] for row in source.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )
            }
            counts = {
                table: int(source.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0])
                for table in self.TABLES if table in source_tables
            }
            streams = []
            for table, expected_schema in self.TABLES.items():
                if table not in source_tables:
                    continue
                if table == "market_events":
                    streams.append(self._compact_legacy_market_rows(source))
                    continue
                def rows_for_table(table_name: str = table):
                    cursor = source.execute(f'SELECT * FROM "{table_name}" ORDER BY recorded_at,id')
                    for row in cursor:
                        yield (str(row[1]), table_name, tuple(row))
                streams.append(rows_for_table())

            if not self._list_shards():
                connection = self._open_shard(start_index, create=True)
                self._set_active(connection, start_index)
            batch: list[tuple[str, tuple[Any, ...]]] = []
            for _, table, row in heapq.merge(*streams, key=lambda item: item[0]):
                batch.append((table, row))
                if len(batch) >= self.batch_size:
                    self._append_entries(batch)
                    batch = []
            if batch:
                self._append_entries(batch)
        except Exception:
            for index, shard in self._list_shards():
                if index >= start_index:
                    try:
                        shard.unlink(missing_ok=True)
                    except OSError:
                        pass
            raise
        finally:
            source.close()

        copied = {table: 0 for table in counts}
        for _, shard in self._list_shards():
            db = sqlite3.connect(f"file:{shard}?mode=ro", uri=True)
            try:
                for table in counts:
                    if table == "market_events":
                        for (payload_json,) in db.execute(
                            "SELECT payload_json FROM market_events"
                        ):
                            try:
                                payload = json.loads(payload_json or "{}")
                            except (TypeError, ValueError):
                                payload = {}
                            source_rows = (
                                payload.get("legacy_source_rows", 1)
                                if isinstance(payload, Mapping) else 1
                            )
                            try:
                                copied[table] += max(1, int(source_rows))
                            except (TypeError, ValueError, OverflowError):
                                copied[table] += 1
                    else:
                        copied[table] += int(
                            db.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
                        )
            finally:
                db.close()
        if copied != counts:
            for index, shard in self._list_shards():
                if index >= start_index:
                    shard.unlink(missing_ok=True)
            raise RuntimeError("LEGACY_RESEARCH_MIGRATION_ROW_COUNT_MISMATCH")

        # Delete the original only after every table count is verified in its shards.
        self.path.unlink()
        Path(str(self.path) + "-wal").unlink(missing_ok=True)
        Path(str(self.path) + "-shm").unlink(missing_ok=True)
        marker.unlink(missing_ok=True)
        with self._lock:
            self._counts["legacy_rows_migrated"] += sum(counts.values())
        logger.info(
            "Legacy Futures research database split into %d shards; rows=%s",
            len(self._list_shards()), counts,
        )

    def _prepare_storage(self) -> None:
        self._migrate_legacy_database()
        shards = self._list_shards()
        if not shards:
            connection = self._open_shard(1, create=True)
            self._set_active(connection, 1)
            return
        index, path = shards[-1]
        if path.stat().st_size >= self.max_file_bytes:
            index += 1
            connection = self._open_shard(index, create=True)
            self._set_active(connection, index)
            return
        connection = self._open_shard(index, create=False)
        self._set_active(connection, index)

    def _prune_retention(self, cutoff: str) -> None:
        active_path = self._shard_path(self._active_index)
        for _, path in self._list_shards():
            connection = self._connection if path == active_path else sqlite3.connect(str(path), timeout=10.0)
            close_after = path != active_path
            try:
                connection.execute("BEGIN")
                for table in self.TABLES:
                    connection.execute(f'DELETE FROM "{table}" WHERE recorded_at < ?', (cutoff,))
                connection.commit()
                remaining = sum(
                    int(connection.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0])
                    for table in self.TABLES
                )
                if remaining == 0 and not close_after:
                    continue
                if remaining == 0 and close_after:
                    connection.close()
                    close_after = False
                    path.unlink(missing_ok=True)
                elif close_after and int(connection.execute("PRAGMA freelist_count").fetchone()[0]) > 0:
                    connection.execute("VACUUM")
            finally:
                if close_after:
                    connection.close()
            if path == active_path:
                self._active_row_count = remaining

    def _writer_loop(self) -> None:
        try:
            self._prepare_storage()
            last_retention = time.monotonic()
            while not self._stopping.is_set() or not self.queue.empty():
                try:
                    first = self.queue.get(timeout=self.flush_interval_sec)
                except queue.Empty:
                    first = None
                # Flush quiet symbols too; otherwise their last partial decision
                # aggregate would remain in memory until another feed event arrives.
                self._flush_strategy_decision_aggregates()
                batch: dict[str, list[tuple[Any, ...]]] = {}
                if first is not None:
                    batch.setdefault(first[0], []).append(first[1])
                while sum(map(len, batch.values())) < self.batch_size:
                    try:
                        item = self.queue.get_nowait()
                    except queue.Empty:
                        break
                    batch.setdefault(item[0], []).append(item[1])
                if batch:
                    started = time.perf_counter()
                    row_count = sum(map(len, batch.values()))
                    try:
                        entries = [
                            (table, row)
                            for table, rows in batch.items()
                            for row in rows
                        ]
                        self._append_entries(entries)
                        elapsed = (time.perf_counter() - started) * 1000.0
                        with self._lock:
                            self._counts["written"] += row_count
                            self._counts["batches"] += 1
                            for table, rows in batch.items():
                                self._counts[f"written_{table}"] += len(rows)
                                self._counts[f"payload_bytes_{table}"] += sum(
                                    len(str(row[-1]).encode("utf-8")) for row in rows
                                )
                            self._latencies_ms.append(elapsed)
                            self._last_write_at = _utc_now()
                            self._last_error = None
                    except Exception as exc:
                        with self._lock:
                            self._counts["write_errors"] += row_count
                            self._last_error = type(exc).__name__
                        logger.exception("Futures diagnostics batch write failed")
                    finally:
                        for _ in range(row_count):
                            self.queue.task_done()
                if time.monotonic() - last_retention >= 3600:
                    cutoff = datetime.fromtimestamp(
                        time.time() - self.retention_days * 86400, timezone.utc
                    ).isoformat(timespec="milliseconds").replace("+00:00", "Z")
                    self._prune_retention(cutoff)
                    last_retention = time.monotonic()
        except Exception as exc:
            with self._lock:
                self._last_error = type(exc).__name__
            logger.exception("Futures diagnostics writer stopped unexpectedly")
        finally:
            if self._connection is not None:
                self._connection.close()
                self._connection = None

    def status(self) -> dict[str, Any]:
        with self._lock:
            samples = sorted(self._latencies_ms)
            event_samples = sorted(self._event_latencies_ms)

            def percentile(values: list[float], p: float) -> float | None:
                if not values:
                    return None
                return round(values[min(len(values) - 1, int(math.ceil(p * len(values)) - 1))], 3)

            shards = self._list_shards()
            active_path = self._shard_path(self._active_index) if self._active_index else None
            try:
                active_bytes = active_path.stat().st_size if active_path and active_path.exists() else 0
            except OSError:
                active_bytes = 0
            shard_sizes = []
            oversized_legacy_shards = []
            for _, shard_path in shards:
                try:
                    shard_size = shard_path.stat().st_size
                    shard_sizes.append(shard_size)
                    if shard_size > self.max_file_bytes:
                        oversized_legacy_shards.append(shard_path.name)
                except OSError:
                    continue
            return {
                "running": bool(self._started and self._thread and self._thread.is_alive()),
                "database_pattern": str(self._shard_path(1)),
                "active_database": str(active_path) if active_path else None,
                "active_file_bytes": active_bytes,
                "max_file_bytes": self.max_file_bytes,
                "shard_count": len(shards),
                "total_storage_bytes": sum(shard_sizes),
                "largest_shard_bytes": max(shard_sizes, default=0),
                "oversized_legacy_shards": oversized_legacy_shards,
                "written_by_table": {
                    table: int(self._counts.get(f"written_{table}", 0))
                    for table in self.TABLES
                },
                "payload_bytes_by_table": {
                    table: int(self._counts.get(f"payload_bytes_{table}", 0))
                    for table in self.TABLES
                },
                "queue_depth": self.queue.qsize(),
                "queue_capacity": self.queue.maxsize,
                "pending_strategy_aggregates": len(self._strategy_decision_aggregates),
                "counts": dict(self._counts),
                "write_batch_ms": {
                    "p50": percentile(samples, .50),
                    "p95": percentile(samples, .95),
                    "p99": percentile(samples, .99),
                },
                "event_processing_ms": {
                    "p50": percentile(event_samples, .50),
                    "p95": percentile(event_samples, .95),
                    "p99": percentile(event_samples, .99),
                },
                "last_write_at": self._last_write_at,
                "last_error": self._last_error,
            }

    def close(self, timeout_sec: float = 10.0) -> dict[str, Any]:
        self._flush_pending_market_event_aggregates()
        self._flush_strategy_decision_aggregates(force=True)
        self._stopping.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout=max(0.1, float(timeout_sec)))
        status = self.status()
        if thread is not None and thread.is_alive():
            with self._lock:
                self._last_error = self._last_error or "SHUTDOWN_FLUSH_TIMEOUT"
        return status
