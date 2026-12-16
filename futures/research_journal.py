"""Durable, non-blocking research journal for the isolated Futures runtime.

The market-data path only performs a bounded queue put. SQLite serialization and
writes happen on a dedicated worker thread in batched transactions.
"""
from __future__ import annotations

from collections import Counter, deque
from datetime import datetime, timezone
import json
import logging
import math
import os
from pathlib import Path
import queue
import sqlite3
import threading
import time
from typing import Any, Mapping

logger = logging.getLogger("Piluitus.FuturesDiagnostics")
_SECRET_PARTS = ("token", "secret", "password", "authorization", "api_key", "private_key")


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _json_safe(value: Any, *, depth: int = 0) -> Any:
    if depth > 12:
        return "<max-depth>"
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else str(value)
    if isinstance(value, Mapping):
        result = {}
        for key, item in value.items():
            name = str(key)
            if any(part in name.lower() for part in _SECRET_PARTS):
                result[name] = "<redacted>"
            else:
                result[name] = _json_safe(item, depth=depth + 1)
        return result
    if isinstance(value, (list, tuple, deque)):
        return [_json_safe(item, depth=depth + 1) for item in list(value)[:10000]]
    if hasattr(value, "isoformat") and callable(value.isoformat):
        try:
            return value.isoformat()
        except Exception:
            pass
    return str(value)[:2000]


class FuturesResearchJournal:
    """Bounded asynchronous SQLite journal with explicit loss accounting."""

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

    def __init__(
        self, storage_path: str | Path = "logs/futures/research.sqlite3", *,
        queue_capacity: int = 20000, batch_size: int = 250,
        flush_interval_sec: float = 1.0, retention_days: int = 30,
    ) -> None:
        if isinstance(queue_capacity, bool) or not isinstance(queue_capacity, int) or queue_capacity < 1:
            raise ValueError("queue_capacity must be a positive integer")
        if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size < 1:
            raise ValueError("batch_size must be a positive integer")
        if not math.isfinite(float(flush_interval_sec)) or float(flush_interval_sec) <= 0:
            raise ValueError("flush_interval_sec must be finite and positive")
        if isinstance(retention_days, bool) or not isinstance(retention_days, int) or retention_days < 1:
            raise ValueError("retention_days must be a positive integer")
        self.path = Path(storage_path).expanduser()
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

    def start(self) -> None:
        with self._lock:
            if self._started:
                return
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._started = True
            self._thread = threading.Thread(
                target=self._writer_loop, name="futures-diagnostics-writer", daemon=True,
            )
            self._thread.start()
        self.record_runtime_event("INFO", "JOURNAL_STARTED", {
            "database": str(self.path), "retention_days": self.retention_days,
            "queue_capacity": self.queue.maxsize,
        })

    def _submit(self, table: str, values: tuple[Any, ...]) -> bool:
        if not self._started or self._stopping.is_set():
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

    def record_market_event(self, event: Mapping[str, Any], outcome: str = "CONSUMER_RECEIVED") -> bool:
        if not isinstance(event, Mapping):
            return False
        payload = _json_safe(dict(event))
        raw_latency = event.get("_processing_latency_ms")
        try:
            latency = float(raw_latency)
            if math.isfinite(latency) and latency >= 0:
                with self._lock:
                    self._event_latencies_ms.append(latency)
        except (TypeError, ValueError, OverflowError):
            pass
        symbol = str(event.get("symbol") or event.get("ticker") or event.get("security_code") or "").upper()
        kind = str(event.get("event_type") or "UNKNOWN").upper()
        event_at = event.get("timestamp") or event.get("datetime") or event.get("time")
        values = (_utc_now(), str(event_at) if event_at is not None else None,
                  symbol[:128], kind[:64], str(outcome)[:64],
                  json.dumps(payload, ensure_ascii=False, separators=(",", ":")))
        return self._submit("market_events", values)

    def record_strategy_decision(self, observation: Any) -> bool:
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
            "flow_valid": bool(getattr(flow, "valid", False)),
            "spread_ticks": getattr(flow, "spread_ticks", None),
            "queue_imbalance": getattr(flow, "queue_imbalance", None),
            "order_flow_imbalance": getattr(flow, "order_flow_imbalance", None),
            "trade_imbalance": getattr(flow, "trade_imbalance", None),
            "classified_trade_ratio": getattr(flow, "classified_trade_ratio", None),
        }
        symbol = str(getattr(observation, "symbol", "") or "").upper()
        status = str(getattr(observation, "status", "UNKNOWN"))
        reason = str(getattr(observation, "reason", "") or "")
        return self._submit("strategy_decisions", (
            _utc_now(), symbol[:128], status[:64], reason[:256],
            json.dumps(_json_safe(row), ensure_ascii=False, separators=(",", ":")),
        ))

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

    @staticmethod
    def _insert(connection: sqlite3.Connection, table: str, rows: list[tuple[Any, ...]]) -> None:
        if table == "market_events":
            connection.executemany(
                "INSERT INTO market_events(recorded_at,event_at,symbol,event_type,outcome,payload_json) VALUES(?,?,?,?,?,?)", rows)
        elif table == "strategy_decisions":
            connection.executemany(
                "INSERT INTO strategy_decisions(recorded_at,symbol,status,reason,payload_json) VALUES(?,?,?,?,?)", rows)
        elif table == "paper_events":
            connection.executemany(
                "INSERT INTO paper_events(recorded_at,symbol,event_type,payload_json) VALUES(?,?,?,?)", rows)
        elif table == "system_metrics":
            connection.executemany(
                "INSERT INTO system_metrics(recorded_at,component,payload_json) VALUES(?,?,?)", rows)
        elif table == "runtime_events":
            connection.executemany(
                "INSERT INTO runtime_events(recorded_at,level,event_type,payload_json) VALUES(?,?,?,?)", rows)

    def _writer_loop(self) -> None:
        connection = None
        try:
            connection = sqlite3.connect(str(self.path), timeout=10.0)
            connection.execute("PRAGMA journal_mode=WAL")
            connection.execute("PRAGMA synchronous=NORMAL")
            connection.execute("PRAGMA busy_timeout=10000")
            for statement in self.TABLES.values():
                connection.execute(statement)
            for index in (
                "CREATE INDEX IF NOT EXISTS idx_market_symbol_time ON market_events(symbol,recorded_at)",
                "CREATE INDEX IF NOT EXISTS idx_market_type_time ON market_events(event_type,recorded_at)",
                "CREATE INDEX IF NOT EXISTS idx_decisions_symbol_time ON strategy_decisions(symbol,recorded_at)",
                "CREATE INDEX IF NOT EXISTS idx_decisions_status_time ON strategy_decisions(status,recorded_at)",
                "CREATE INDEX IF NOT EXISTS idx_paper_symbol_time ON paper_events(symbol,recorded_at)",
                "CREATE INDEX IF NOT EXISTS idx_metrics_component_time ON system_metrics(component,recorded_at)",
            ):
                connection.execute(index)
            connection.commit()
            last_retention = time.monotonic()
            while not self._stopping.is_set() or not self.queue.empty():
                try:
                    first = self.queue.get(timeout=self.flush_interval_sec)
                except queue.Empty:
                    first = None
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
                    try:
                        connection.execute("BEGIN")
                        for table, rows in batch.items():
                            self._insert(connection, table, rows)
                        connection.commit()
                        elapsed = (time.perf_counter() - started) * 1000.0
                        with self._lock:
                            self._counts["written"] += sum(map(len, batch.values()))
                            self._counts["batches"] += 1
                            self._latencies_ms.append(elapsed)
                            self._last_write_at = _utc_now()
                            self._last_error = None
                    except sqlite3.Error as exc:
                        connection.rollback()
                        with self._lock:
                            self._counts["write_errors"] += sum(map(len, batch.values()))
                            self._last_error = type(exc).__name__
                        logger.exception("Futures diagnostics batch write failed")
                    finally:
                        for _ in range(sum(map(len, batch.values()))):
                            self.queue.task_done()
                if time.monotonic() - last_retention >= 3600:
                    cutoff = datetime.fromtimestamp(
                        time.time() - self.retention_days * 86400, timezone.utc
                    ).isoformat(timespec="milliseconds").replace("+00:00", "Z")
                    for table in self.TABLES:
                        connection.execute(f"DELETE FROM {table} WHERE recorded_at < ?", (cutoff,))
                    connection.commit()
                    last_retention = time.monotonic()
        except Exception as exc:
            with self._lock:
                self._last_error = type(exc).__name__
            logger.exception("Futures diagnostics writer stopped unexpectedly")
        finally:
            if connection is not None:
                connection.close()

    def status(self) -> dict[str, Any]:
        with self._lock:
            samples = sorted(self._latencies_ms)
            event_samples = sorted(self._event_latencies_ms)
            def percentile(values: list[float], p: float) -> float | None:
                if not values:
                    return None
                return round(values[min(len(values) - 1, int(math.ceil(p * len(values)) - 1))], 3)
            return {
                "running": bool(self._started and self._thread and self._thread.is_alive()),
                "database": str(self.path),
                "queue_depth": self.queue.qsize(),
                "queue_capacity": self.queue.maxsize,
                "counts": dict(self._counts),
                "write_batch_ms": {"p50": percentile(samples, .50), "p95": percentile(samples, .95), "p99": percentile(samples, .99)},
                "event_processing_ms": {"p50": percentile(event_samples, .50), "p95": percentile(event_samples, .95), "p99": percentile(event_samples, .99)},
                "last_write_at": self._last_write_at,
                "last_error": self._last_error,
            }

    def close(self, timeout_sec: float = 10.0) -> dict[str, Any]:
        self._stopping.set()
        thread = self._thread
        if thread is not None:
            thread.join(timeout=max(0.1, float(timeout_sec)))
        status = self.status()
        if thread is not None and thread.is_alive():
            with self._lock:
                self._last_error = self._last_error or "SHUTDOWN_FLUSH_TIMEOUT"
        return status
