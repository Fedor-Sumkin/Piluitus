"""Durable Guardian-owned SQLite event journal and key/value state."""
from __future__ import annotations

from datetime import datetime, timezone
import json
from contextlib import closing
from pathlib import Path
import sqlite3
from typing import Any


_SCHEMA = """
CREATE TABLE IF NOT EXISTS guardian_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_type TEXT NOT NULL,
    occurred_at TEXT NOT NULL,
    incident_id TEXT,
    payload_json TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_guardian_events_incident
    ON guardian_events(incident_id, id);
CREATE TABLE IF NOT EXISTS guardian_state (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
"""


class GuardianStateStore:
    """Owns only Guardian data; it never opens or mutates Piluitus databases."""

    def __init__(self, database_path: str | Path) -> None:
        self.database_path = Path(database_path).expanduser().resolve()
        self.database_path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.database_path, timeout=10.0)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA busy_timeout = 10000")
        return connection

    def _initialize(self) -> None:
        with closing(self._connect()) as connection, connection:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.executescript(_SCHEMA)

    @staticmethod
    def _now() -> str:
        return datetime.now(timezone.utc).isoformat()

    def append_event(
        self,
        event_type: str,
        payload: dict[str, Any],
        incident_id: str | None = None,
        occurred_at: str | None = None,
    ) -> int:
        if not event_type or not isinstance(event_type, str):
            raise ValueError("event_type must be a non-empty string")
        if not isinstance(payload, dict):
            raise TypeError("payload must be a dictionary")
        encoded = json.dumps(payload, ensure_ascii=False, allow_nan=False, sort_keys=True)
        with self._connect() as connection:
            cursor = connection.execute(
                """INSERT INTO guardian_events
                   (event_type, occurred_at, incident_id, payload_json)
                   VALUES (?, ?, ?, ?)""",
                (event_type, occurred_at or self._now(), incident_id, encoded),
            )
            return int(cursor.lastrowid)

    def set_value(self, key: str, value: Any) -> None:
        if not key:
            raise ValueError("state key must not be empty")
        encoded = json.dumps(value, ensure_ascii=False, allow_nan=False, sort_keys=True)
        with self._connect() as connection:
            connection.execute(
                """INSERT INTO guardian_state(key, value_json, updated_at)
                   VALUES (?, ?, ?)
                   ON CONFLICT(key) DO UPDATE SET
                     value_json=excluded.value_json,
                     updated_at=excluded.updated_at""",
                (key, encoded, self._now()),
            )

    def get_value(self, key: str, default: Any = None) -> Any:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT value_json FROM guardian_state WHERE key = ?", (key,)
            ).fetchone()
        return default if row is None else json.loads(row["value_json"])

    def list_events(self, *, limit: int = 100, incident_id: str | None = None) -> list[dict[str, Any]]:
        if isinstance(limit, bool) or limit < 1:
            raise ValueError("limit must be >= 1")
        with self._connect() as connection:
            if incident_id is None:
                rows = connection.execute(
                    "SELECT * FROM guardian_events ORDER BY id DESC LIMIT ?", (limit,)
                ).fetchall()
            else:
                rows = connection.execute(
                    """SELECT * FROM guardian_events WHERE incident_id = ?
                       ORDER BY id DESC LIMIT ?""",
                    (incident_id, limit),
                ).fetchall()
        return [
            {
                "id": row["id"],
                "event_type": row["event_type"],
                "occurred_at": row["occurred_at"],
                "incident_id": row["incident_id"],
                "payload": json.loads(row["payload_json"]),
            }
            for row in rows
        ]
