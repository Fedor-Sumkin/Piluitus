"""Metadata-only audit history for read-only futures broker snapshots.

This database is deliberately separate from the futures PAPER ledger. It stores
snapshot health/counts and reason codes only, never account IDs, order IDs,
positions, prices, tokens, or raw provider payloads.
"""
from __future__ import annotations

import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable


class FuturesBrokerAuditError(ValueError):
    """Raised when an audit observation is invalid."""


class FuturesBrokerAuditStore:
    STATUSES = frozenset({
        "READY", "INCOMPLETE", "NOT_CONFIGURED", "NOT_CONNECTED", "ERROR",
    })

    def __init__(self, database_path: str | Path) -> None:
        if str(database_path) == ":memory:":
            raise FuturesBrokerAuditError("a durable file-backed database path is required")
        self.database_path = str(Path(database_path).expanduser())
        Path(self.database_path).resolve().parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("""
                CREATE TABLE IF NOT EXISTS broker_snapshot_audit (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    fetched_at TEXT NOT NULL,
                    observed_at TEXT,
                    source TEXT NOT NULL,
                    status TEXT NOT NULL,
                    complete INTEGER NOT NULL CHECK(complete IN (0,1)),
                    positions_count INTEGER NOT NULL CHECK(positions_count >= 0),
                    orders_count INTEGER NOT NULL CHECK(orders_count >= 0),
                    reasons_json TEXT NOT NULL
                )
            """)
            db.execute("""
                CREATE INDEX IF NOT EXISTS idx_broker_snapshot_audit_fetched
                ON broker_snapshot_audit(fetched_at DESC, id DESC)
            """)

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.database_path, timeout=10.0)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA busy_timeout=10000")
        return db

    @staticmethod
    def _timestamp(value: datetime | None, name: str, *, optional: bool = False) -> str | None:
        if value is None and optional:
            return None
        if value is None or value.tzinfo is None or value.utcoffset() is None:
            raise FuturesBrokerAuditError(f"{name} must be timezone-aware")
        return value.astimezone(timezone.utc).isoformat()

    def record_observation(
        self,
        *,
        status: str,
        complete: bool,
        positions_count: int = 0,
        orders_count: int = 0,
        reasons: Iterable[str] = (),
        observed_at: datetime | None = None,
        fetched_at: datetime | None = None,
        source: str = "FINAM_READ_ONLY",
    ) -> int:
        normalized_status = str(status or "").strip().upper()
        if normalized_status not in self.STATUSES:
            raise FuturesBrokerAuditError("unsupported broker snapshot status")
        if not isinstance(complete, bool):
            raise FuturesBrokerAuditError("complete must be boolean")
        for value, name in ((positions_count, "positions_count"), (orders_count, "orders_count")):
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise FuturesBrokerAuditError(f"{name} must be a non-negative integer")
        fetched = self._timestamp(fetched_at or datetime.now(timezone.utc), "fetched_at")
        observed = self._timestamp(observed_at, "observed_at", optional=True)
        safe_source = str(source or "UNKNOWN").strip().upper()[:64]
        safe_reasons = [str(reason).strip()[:256] for reason in reasons if str(reason).strip()]
        if len(safe_reasons) > 50:
            safe_reasons = safe_reasons[:50]
        with self._connect() as db:
            cursor = db.execute(
                """INSERT INTO broker_snapshot_audit
                   (fetched_at, observed_at, source, status, complete,
                    positions_count, orders_count, reasons_json)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                (fetched, observed, safe_source, normalized_status, int(complete),
                 positions_count, orders_count,
                 json.dumps(safe_reasons, ensure_ascii=False)),
            )
            return int(cursor.lastrowid)

    def history(self, *, limit: int = 20) -> tuple[dict[str, Any], ...]:
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 100:
            raise FuturesBrokerAuditError("history limit must be between 1 and 100")
        with self._connect() as db:
            rows = db.execute(
                """SELECT id, fetched_at, observed_at, source, status, complete,
                          positions_count, orders_count, reasons_json
                   FROM broker_snapshot_audit
                   ORDER BY id DESC LIMIT ?""",
                (limit,),
            ).fetchall()
        return tuple({
            "id": int(row["id"]),
            "fetched_at": row["fetched_at"],
            "observed_at": row["observed_at"],
            "source": row["source"],
            "status": row["status"],
            "complete": bool(row["complete"]),
            "positions_count": int(row["positions_count"]),
            "orders_count": int(row["orders_count"]),
            "reasons": tuple(json.loads(row["reasons_json"])),
        } for row in rows)
