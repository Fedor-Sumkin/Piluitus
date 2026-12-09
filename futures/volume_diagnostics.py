"""Bounded diagnostics for raw Finam Futures volume fields.

Values are recorded exactly as received and are never assigned a unit or
converted. This is observation evidence for later controlled reconciliation,
not input to Research, risk, sizing, or PAPER execution.
"""
from __future__ import annotations

from collections import deque
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from threading import Lock
import json
import sqlite3
from pathlib import Path
from typing import Any, Mapping


class FuturesFeedVolumeDiagnostics:
    """Keep compact raw-size samples by exact contract and feed event type."""

    MAX_FEED_ALIGNMENT_GAP_SECONDS = 5.0

    def __init__(self, *, history_limit: int = 20, contract_symbols: Mapping[str, str] | None = None, storage_path: str | None = None, max_contract_event_rows: int = 100) -> None:
        if isinstance(history_limit, bool) or not isinstance(history_limit, int) or history_limit < 1:
            raise ValueError("history_limit must be a positive integer")
        self._history_limit = history_limit
        self._contract_symbols = {
            str(root).strip().upper(): str(symbol).strip().upper()
            for root, symbol in (contract_symbols or {}).items()
            if str(root).strip() and str(symbol).strip()
        }
        if isinstance(max_contract_event_rows, bool) or not isinstance(max_contract_event_rows, int) or max_contract_event_rows < 1:
            raise ValueError("max_contract_event_rows must be a positive integer")
        self._max_contract_event_rows = max_contract_event_rows
        self._storage_path = str(storage_path or "").strip()
        self._storage_error: str | None = None
        self._db: sqlite3.Connection | None = None
        self._rows: dict[tuple[str, str], dict[str, Any]] = {}
        self._lock = Lock()
        if self._storage_path:
            self._open_storage()

    def _open_storage(self) -> None:
        try:
            path = Path(self._storage_path).expanduser()
            path.parent.mkdir(parents=True, exist_ok=True)
            self._db = sqlite3.connect(str(path), timeout=5.0, check_same_thread=False)
            self._db.execute("PRAGMA journal_mode=WAL")
            self._db.execute("PRAGMA synchronous=NORMAL")
            self._db.execute("""CREATE TABLE IF NOT EXISTS volume_diagnostics (
                symbol TEXT NOT NULL, event_type TEXT NOT NULL, payload TEXT NOT NULL,
                updated_at TEXT NOT NULL, PRIMARY KEY(symbol, event_type)
            )""")
            self._db.commit()
            for symbol, event_type, payload in self._db.execute(
                "SELECT symbol, event_type, payload FROM volume_diagnostics ORDER BY updated_at DESC LIMIT ?",
                (self._max_contract_event_rows,),
            ):
                try:
                    row = json.loads(payload)
                    for field in ("min_raw_quantity", "max_raw_quantity"):
                        raw_number = row.get(field)
                        if raw_number is not None:
                            row[field] = Decimal(str(raw_number))
                    row["samples"] = deque(row.get("samples", []), maxlen=self._history_limit)
                    row["sample_details"] = deque(row.get("sample_details", []), maxlen=self._history_limit)
                    self._rows[(symbol, event_type)] = row
                except (TypeError, ValueError):
                    continue
        except (OSError, sqlite3.Error) as exc:
            self._storage_error = type(exc).__name__
            if self._db is not None:
                self._db.close()
                self._db = None

    def _persist_row(self, row: Mapping[str, Any]) -> None:
        if self._db is None:
            return
        try:
            payload = dict(row)
            payload["min_raw_quantity"] = str(row["min_raw_quantity"]) if row["min_raw_quantity"] is not None else None
            payload["max_raw_quantity"] = str(row["max_raw_quantity"]) if row["max_raw_quantity"] is not None else None
            payload["samples"] = list(row["samples"])
            payload["sample_details"] = list(row.get("sample_details", []))
            self._db.execute(
                "INSERT INTO volume_diagnostics(symbol,event_type,payload,updated_at) VALUES(?,?,?,?) "
                "ON CONFLICT(symbol,event_type) DO UPDATE SET payload=excluded.payload,updated_at=excluded.updated_at",
                (row["symbol"], row["event_type"], json.dumps(payload, separators=(",", ":")), row["last_received_at_utc"]),
            )
            self._db.execute(
                "DELETE FROM volume_diagnostics WHERE (symbol,event_type) NOT IN "
                "(SELECT symbol,event_type FROM volume_diagnostics ORDER BY updated_at DESC LIMIT ?)",
                (self._max_contract_event_rows,),
            )
            self._db.commit()
            self._storage_error = None
        except sqlite3.Error as exc:
            self._storage_error = type(exc).__name__

    @staticmethod
    def _number(value: Any) -> Decimal | None:
        try:
            number = Decimal(str(value))
        except (InvalidOperation, TypeError, ValueError):
            return None
        return number if number.is_finite() and number > 0 else None

    def _symbol(self, event: Mapping[str, Any]) -> str:
        raw = str(event.get("finam_symbol") or event.get("symbol") or event.get("ticker") or "").strip().upper()
        if "@" in raw:
            return raw
        return self._contract_symbols.get(raw, raw)

    def record(self, event: Mapping[str, Any]) -> None:
        if not isinstance(event, Mapping):
            return
        symbol = self._symbol(event)
        kind = str(event.get("event_type") or "").strip().upper()
        if not symbol or kind not in {"ORDER_BOOK", "INSTRUMENT_TRADE", "INSTRUMENT_TRADES"}:
            return

        observations: list[dict[str, Any]] = []
        if kind == "ORDER_BOOK":
            for side, field in (("BID", "bid_levels"), ("ASK", "ask_levels")):
                levels = event.get(field)
                if not isinstance(levels, (list, tuple)):
                    continue
                for level_index, level in enumerate(levels):
                    price = raw = None
                    if isinstance(level, Mapping):
                        price = level.get("price")
                        raw = level.get("size", level.get("quantity", level.get("volume")))
                    elif isinstance(level, (list, tuple)) and len(level) >= 2:
                        price, raw = level[0], level[1]
                    elif hasattr(level, "size") or hasattr(level, "quantity") or hasattr(level, "volume"):
                        price = getattr(level, "price", None)
                        raw = getattr(level, "size", None)
                        if raw is None:
                            raw = getattr(level, "quantity", None)
                        if raw is None:
                            raw = getattr(level, "volume", None)
                    number = self._number(raw)
                    if number is not None:
                        observations.append({"quantity": str(number), "side": side,
                            "price": str(price) if price is not None else None,
                            "level_index": level_index})
        else:
            raw = event.get("size", event.get("quantity", event.get("volume")))
            number = self._number(raw)
            if number is not None:
                price = event.get("price")
                side = event.get("side")
                observations.append({"quantity": str(number),
                    "side": str(side).upper() if side is not None else None,
                    "price": str(price) if price is not None else None,
                    "level_index": None})

        key = (symbol, kind)
        with self._lock:
            row = self._rows.setdefault(key, {
                "symbol": symbol,
                "event_type": kind,
                "unit": "UNVERIFIED_RAW_PROVIDER_UNITS",
                "event_count": 0,
                "quantity_count": 0,
                "min_raw_quantity": None,
                "max_raw_quantity": None,
                "samples": deque(maxlen=self._history_limit),
                "sample_details": deque(maxlen=self._history_limit),
                "events_without_quantity": 0,
                "first_received_at_utc": None,
                "last_received_at_utc": None,
            })
            received_at = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
            if row["first_received_at_utc"] is None:
                row["first_received_at_utc"] = received_at
            row["last_received_at_utc"] = received_at
            row["event_count"] += 1
            if not observations:
                row["events_without_quantity"] += 1
            for observation in observations:
                number = Decimal(observation["quantity"])
                row["quantity_count"] += 1
                current_min = row["min_raw_quantity"]
                current_max = row["max_raw_quantity"]
                if current_min is None or number < current_min:
                    row["min_raw_quantity"] = number
                if current_max is None or number > current_max:
                    row["max_raw_quantity"] = number
                row["samples"].append(str(number))
                row["sample_details"].append({**observation,
                    "received_at_utc": received_at,
                    "source": str(event.get("source") or "UNKNOWN")})
            self._persist_row(row)

    def close(self) -> None:
        with self._lock:
            if self._db is not None:
                self._db.close()
                self._db = None

    def diagnostics(self) -> dict[str, Any]:
        with self._lock:
            rows = []
            for key in sorted(self._rows, key=lambda item: (
                item[0],
                0 if item[1] == "ORDER_BOOK" else 1,
                item[1],
            )):
                row = self._rows[key]
                rows.append({
                    "symbol": row["symbol"],
                    "event_type": row["event_type"],
                    "unit": row["unit"],
                    "event_count": row["event_count"],
                    "quantity_count": row["quantity_count"],
                    "min_raw_quantity": str(row["min_raw_quantity"]) if row["min_raw_quantity"] is not None else None,
                    "max_raw_quantity": str(row["max_raw_quantity"]) if row["max_raw_quantity"] is not None else None,
                    "samples": list(row["samples"]),
                    "sample_details": list(row.get("sample_details", [])),
                    "events_without_quantity": row["events_without_quantity"],
                    "first_received_at_utc": row["first_received_at_utc"],
                    "last_received_at_utc": row["last_received_at_utc"],
                })
            by_symbol: dict[str, dict[str, dict[str, Any]]] = {}
            for row in rows:
                by_symbol.setdefault(row["symbol"], {})[row["event_type"]] = row
            reconciliation = []
            for symbol, feeds in sorted(by_symbol.items()):
                book = feeds.get("ORDER_BOOK")
                trade = feeds.get("INSTRUMENT_TRADE") or feeds.get("INSTRUMENT_TRADES")
                present = [name for name, row in (("ORDER_BOOK", book), ("INSTRUMENT_TRADES", trade)) if row]
                missing = [name for name, row in (("ORDER_BOOK", book), ("INSTRUMENT_TRADES", trade)) if not row]
                alignment_gap = None
                if book and trade:
                    book_times = [datetime.fromisoformat(item["received_at_utc"].replace("Z", "+00:00")) for item in book["sample_details"] if item.get("received_at_utc")]
                    trade_times = [datetime.fromisoformat(item["received_at_utc"].replace("Z", "+00:00")) for item in trade["sample_details"] if item.get("received_at_utc")]
                    if book_times and trade_times:
                        alignment_gap = min(abs((a - b).total_seconds()) for a in book_times for b in trade_times)
                aligned = alignment_gap is not None and alignment_gap <= self.MAX_FEED_ALIGNMENT_GAP_SECONDS
                if missing:
                    review_status = "WAITING_FOR_BOTH_FEEDS"
                elif min(book["quantity_count"], trade["quantity_count"]) < 5:
                    review_status = "INSUFFICIENT_OBSERVATIONS"
                elif not aligned:
                    review_status = "CAPTURE_WINDOWS_NOT_ALIGNED"
                else:
                    review_status = "MANUAL_REVIEW_AVAILABLE"
                reconciliation.append({
                    "symbol": symbol,
                    "status": review_status,
                    "observed_feeds": present,
                    "missing_feeds": missing,
                    "book_quantity_count": book["quantity_count"] if book else 0,
                    "trade_quantity_count": trade["quantity_count"] if trade else 0,
                    "book_raw_range": {
                        "min": book["min_raw_quantity"], "max": book["max_raw_quantity"]
                    } if book else None,
                    "trade_raw_range": {
                        "min": trade["min_raw_quantity"], "max": trade["max_raw_quantity"]
                    } if trade else None,
                    "book_samples": list(book["sample_details"]) if book else [],
                    "trade_samples": list(trade["sample_details"]) if trade else [],
                    "capture_alignment": {
                        "status": "ALIGNED" if aligned else ("NOT_ALIGNED" if alignment_gap is not None else "UNKNOWN"),
                        "nearest_observation_gap_seconds": round(alignment_gap, 3) if alignment_gap is not None else None,
                        "maximum_allowed_gap_seconds": self.MAX_FEED_ALIGNMENT_GAP_SECONDS,
                        "uses_local_receive_timestamps": True,
                    },
                    "unit_assignment": "UNVERIFIED",
                    "automatic_unit_inference": False,
                    "blockers": (
                        ["BOTH_FEED_TYPES_REQUIRED"] if missing else
                        ["AT_LEAST_5_VALID_SAMPLES_PER_FEED_REQUIRED"] if review_status == "INSUFFICIENT_OBSERVATIONS" else
                        ["FEED_OBSERVATIONS_MUST_BE_WITHIN_5_SECONDS"] if review_status == "CAPTURE_WINDOWS_NOT_ALIGNED" else
                        ["MANUAL_CONTROLLED_RECONCILIATION_REQUIRED"]
                    ),
                })
            return {
                "purpose": "CONTROLLED_RECONCILIATION_ONLY",
                "reconciliation_policy": {
                    "minimum_samples_per_feed_for_manual_review": 5,
                    "maximum_nearest_feed_observation_gap_seconds": self.MAX_FEED_ALIGNMENT_GAP_SECONDS,
                    "timestamps_are_receive_times_not_exchange_event_times": True,
                    "raw_ranges_are_not_proof_of_equivalent_units": True,
                    "automatic_unit_inference": False,
                },
                "reconciliation": reconciliation,
                "timestamp_semantics": "LOCAL_RECEIVE_TIME_UTC_NOT_EXCHANGE_EVENT_TIME",
                "feeds_into_research_or_paper": False,
                "history_limit_per_contract_event_type": self._history_limit,
                "storage": {
                    "enabled": bool(self._storage_path),
                    "backend": "SQLITE" if self._storage_path else "MEMORY_ONLY",
                    "status": "OK" if self._db is not None else ("DISABLED" if not self._storage_path else "ERROR"),
                    "error": self._storage_error,
                    "max_contract_event_rows": self._max_contract_event_rows,
                },
                "contracts_event_types": rows,
            }
