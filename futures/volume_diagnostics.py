"""Bounded diagnostics for raw Finam Futures volume fields.

Values are recorded exactly as received and are never assigned a unit or
converted. This is observation evidence for later controlled reconciliation,
not input to Research, risk, sizing, or PAPER execution.
"""
from __future__ import annotations

from collections import deque
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from threading import Lock
import json
import sqlite3
from pathlib import Path
from typing import Any, Mapping


class FuturesFeedVolumeDiagnostics:
    """Keep compact raw-size samples by exact contract and feed event type."""

    MAX_FEED_ALIGNMENT_GAP_SECONDS = 5.0
    MAX_CAPTURE_WINDOW_SECONDS = 60.0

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
            migrated_rows: list[tuple[dict[str, Any], str | None]] = []
            persisted_rows = self._db.execute(
                "SELECT symbol, event_type, payload, updated_at FROM volume_diagnostics ORDER BY updated_at DESC LIMIT ?",
                (self._max_contract_event_rows,),
            ).fetchall()
            for symbol, event_type, payload, updated_at in persisted_rows:
                try:
                    row = json.loads(payload)
                    for field in ("min_raw_quantity", "max_raw_quantity"):
                        raw_number = row.get(field)
                        if raw_number is not None:
                            row[field] = Decimal(str(raw_number))
                    row["samples"] = deque(row.get("samples", []), maxlen=self._history_limit)
                    details = row.get("sample_details", [])
                    # Older persisted diagnostics labelled processing time as receive
                    # time. It cannot be retroactively promoted to socket-ingress time.
                    needs_legacy_migration = "quantity_samples_with_ingress_timestamp" not in row
                    if needs_legacy_migration:
                        for item in details:
                            legacy_time = item.get("received_at_utc")
                            if legacy_time and not item.get("processing_at_utc"):
                                item["processing_at_utc"] = legacy_time
                            item["received_at_utc"] = None
                            item["ingress_timestamp_available"] = False
                        row["events_with_ingress_timestamp"] = 0
                        row["events_without_ingress_timestamp"] = int(row.get("event_count", 0))
                        row["quantity_samples_with_ingress_timestamp"] = 0
                        row["quantity_samples_without_ingress_timestamp"] = int(row.get("quantity_count", 0))
                        row["first_received_at_utc"] = None
                        row["last_received_at_utc"] = None
                    row.setdefault("events_with_ingress_timestamp", 0)
                    row.setdefault("events_without_ingress_timestamp", 0)
                    row.setdefault("quantity_samples_with_ingress_timestamp", 0)
                    row.setdefault("quantity_samples_without_ingress_timestamp", 0)
                    row.setdefault("last_processing_at_utc", None)
                    row["sample_details"] = deque(details, maxlen=self._history_limit)
                    self._rows[(symbol, event_type)] = row
                    if needs_legacy_migration:
                        migrated_rows.append((row, updated_at))
                except (TypeError, ValueError):
                    continue

            # Persist the declassification, not just the in-memory view. Keep the
            # original updated_at so migration does not make old rows look newly observed.
            for migrated_row, original_updated_at in migrated_rows:
                self._persist_row(migrated_row, updated_at=original_updated_at)
                if self._storage_error is not None:
                    break
        except (OSError, sqlite3.Error) as exc:
            self._storage_error = type(exc).__name__
            if self._db is not None:
                self._db.close()
                self._db = None

    def _persist_row(self, row: Mapping[str, Any], *, updated_at: str | None = None) -> None:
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
                (row["symbol"], row["event_type"], json.dumps(payload, separators=(",", ":")), updated_at or row.get("last_processing_at_utc") or datetime.now(timezone.utc).isoformat()),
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
    def _normalize_ingress_timestamp(value: Any) -> str | None:
        """Normalize a timezone-aware socket-ingress timestamp; never substitute processing time."""
        if value in (None, ""):
            return None
        try:
            parsed = datetime.fromisoformat(str(value).strip().replace("Z", "+00:00"))
        except (TypeError, ValueError):
            return None
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            return None
        return parsed.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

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

    @staticmethod
    def _raw_provider_value(value: Any) -> str | None:
        """Retain a bounded textual representation of a provider field."""
        if value is None or value == "":
            return None
        if isinstance(value, Mapping):
            try:
                rendered = json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True, default=str)
            except (TypeError, ValueError):
                rendered = str(value)
        else:
            rendered = str(value)
        return rendered[:256]

    @classmethod
    def _provider_context(cls, event: Mapping[str, Any], kind: str) -> dict[str, str | None]:
        """Capture provider clocks, sequence and trade identity without assigning units."""
        timestamp_keys = (
            ("order_book_timestamp", "timestamp", "datetime", "time")
            if kind == "ORDER_BOOK"
            else ("timestamp", "trade_timestamp", "tradeTimestamp", "datetime", "time")
        )
        timestamp_field = next((key for key in timestamp_keys if event.get(key) not in (None, "")), None)
        sequence_keys = (
            "sequence", "sequence_number", "sequenceNumber", "seqnum",
            "seq_num", "update_id", "updateId",
        )
        sequence_field = next((key for key in sequence_keys if event.get(key) not in (None, "")), None)
        trade_id = None
        if kind in {"INSTRUMENT_TRADE", "INSTRUMENT_TRADES"}:
            trade_id = cls._raw_provider_value(event.get("trade_id") or event.get("tradeId") or event.get("id"))
        return {
            "provider_timestamp": cls._raw_provider_value(event.get(timestamp_field) if timestamp_field else None),
            "provider_timestamp_field": timestamp_field,
            "provider_sequence": cls._raw_provider_value(event.get(sequence_field) if sequence_field else None),
            "provider_sequence_field": sequence_field,
            "trade_id": trade_id,
        }

    def record(self, event: Mapping[str, Any]) -> None:
        if not isinstance(event, Mapping):
            return
        symbol = self._symbol(event)
        kind = str(event.get("event_type") or "").strip().upper()
        if not symbol or kind not in {"ORDER_BOOK", "INSTRUMENT_TRADE", "INSTRUMENT_TRADES"}:
            return

        provider_context = self._provider_context(event, kind)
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
                "events_with_provider_timestamp": 0,
                "events_with_provider_sequence": 0,
                "events_with_trade_id": 0,
                "first_received_at_utc": None,
                "last_received_at_utc": None,
                "events_with_ingress_timestamp": 0,
                "events_without_ingress_timestamp": 0,
                "quantity_samples_with_ingress_timestamp": 0,
                "quantity_samples_without_ingress_timestamp": 0,
                "last_processing_at_utc": None,
            })
            row.setdefault("events_with_provider_timestamp", 0)
            row.setdefault("events_with_provider_sequence", 0)
            row.setdefault("events_with_trade_id", 0)
            row.setdefault("events_with_ingress_timestamp", 0)
            row.setdefault("events_without_ingress_timestamp", 0)
            row.setdefault("quantity_samples_with_ingress_timestamp", 0)
            row.setdefault("quantity_samples_without_ingress_timestamp", 0)
            processing_at = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
            ingress_at = self._normalize_ingress_timestamp(event.get("received_at_utc") or event.get("_received_at_utc"))
            row["last_processing_at_utc"] = processing_at
            if ingress_at is None:
                row["events_without_ingress_timestamp"] += 1
            else:
                row["events_with_ingress_timestamp"] += 1
                if row["first_received_at_utc"] is None:
                    row["first_received_at_utc"] = ingress_at
                row["last_received_at_utc"] = ingress_at
            row["events_with_provider_timestamp"] += int(provider_context["provider_timestamp"] is not None)
            row["events_with_provider_sequence"] += int(provider_context["provider_sequence"] is not None)
            row["events_with_trade_id"] += int(provider_context["trade_id"] is not None)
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
                if ingress_at is None:
                    row["quantity_samples_without_ingress_timestamp"] += 1
                else:
                    row["quantity_samples_with_ingress_timestamp"] += 1
                row["sample_details"].append({
                    **observation,
                    **provider_context,
                    "received_at_utc": ingress_at,
                    "processing_at_utc": processing_at,
                    "ingress_timestamp_available": ingress_at is not None,
                    "source": str(event.get("source") or "UNKNOWN"),
                })
            self._persist_row(row)

    def close(self) -> None:
        with self._lock:
            if self._db is not None:
                self._db.close()
                self._db = None

    def _combined_trade_row(self, feeds: Mapping[str, dict[str, Any]]) -> dict[str, Any] | None:
        """Combine legacy/singular and canonical/plural trade event aliases."""
        candidates = [
            feeds[name] for name in ("INSTRUMENT_TRADE", "INSTRUMENT_TRADES")
            if name in feeds
        ]
        if not candidates:
            return None
        if len(candidates) == 1:
            return candidates[0]

        details = sorted(
            (item for row in candidates for item in row["sample_details"]),
            key=lambda item: item.get("received_at_utc") or "",
        )[-self._history_limit:]
        minimums = [row["min_raw_quantity"] for row in candidates if row["min_raw_quantity"] is not None]
        maximums = [row["max_raw_quantity"] for row in candidates if row["max_raw_quantity"] is not None]
        first_times = [row["first_received_at_utc"] for row in candidates if row["first_received_at_utc"]]
        last_times = [row["last_received_at_utc"] for row in candidates if row["last_received_at_utc"]]
        return {
            "symbol": candidates[0]["symbol"],
            "event_type": "INSTRUMENT_TRADES",
            "unit": "UNVERIFIED_RAW_PROVIDER_UNITS",
            "event_count": sum(row["event_count"] for row in candidates),
            "quantity_count": sum(row["quantity_count"] for row in candidates),
            "min_raw_quantity": min(minimums) if minimums else None,
            "max_raw_quantity": max(maximums) if maximums else None,
            "samples": [item["quantity"] for item in details],
            "sample_details": details,
            "events_without_quantity": sum(row["events_without_quantity"] for row in candidates),
            "first_received_at_utc": min(first_times) if first_times else None,
            "last_received_at_utc": max(last_times) if last_times else None,
            "events_with_ingress_timestamp": sum(row.get("events_with_ingress_timestamp", 0) for row in candidates),
            "events_without_ingress_timestamp": sum(row.get("events_without_ingress_timestamp", 0) for row in candidates),
            "quantity_samples_with_ingress_timestamp": sum(row.get("quantity_samples_with_ingress_timestamp", 0) for row in candidates),
            "quantity_samples_without_ingress_timestamp": sum(row.get("quantity_samples_without_ingress_timestamp", 0) for row in candidates),
        }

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
                    "events_with_provider_timestamp": row.get("events_with_provider_timestamp", 0),
                    "events_with_provider_sequence": row.get("events_with_provider_sequence", 0),
                    "events_with_trade_id": row.get("events_with_trade_id", 0),
                    "events_with_ingress_timestamp": row.get("events_with_ingress_timestamp", 0),
                    "events_without_ingress_timestamp": row.get("events_without_ingress_timestamp", 0),
                    "quantity_samples_with_ingress_timestamp": row.get("quantity_samples_with_ingress_timestamp", 0),
                    "quantity_samples_without_ingress_timestamp": row.get("quantity_samples_without_ingress_timestamp", 0),
                    "last_processing_at_utc": row.get("last_processing_at_utc"),
                    "first_received_at_utc": row["first_received_at_utc"],
                    "last_received_at_utc": row["last_received_at_utc"],
                })
            by_symbol: dict[str, dict[str, dict[str, Any]]] = {}
            for row in rows:
                by_symbol.setdefault(row["symbol"], {})[row["event_type"]] = row
            reconciliation = []
            for symbol, feeds in sorted(by_symbol.items()):
                book = feeds.get("ORDER_BOOK")
                trade = self._combined_trade_row(feeds)
                present = [name for name, row in (("ORDER_BOOK", book), ("INSTRUMENT_TRADES", trade)) if row]
                missing = [name for name, row in (("ORDER_BOOK", book), ("INSTRUMENT_TRADES", trade)) if not row]
                def current_ingress_samples(row: dict[str, Any] | None):
                    """Return the newest contiguous sample suffix with socket-ingress times.

                    Historical samples captured before ingress timestamps were recorded remain
                    in lifetime statistics. They must not block a later, clean capture forever.
                    A missing/invalid timestamp at the newest sample still blocks review.
                    """
                    if not row:
                        return [], False
                    details = list(row.get("sample_details", []))
                    if not details:
                        return [], False

                    def has_valid_timestamp(item: Mapping[str, Any]) -> bool:
                        raw_timestamp = item.get("received_at_utc")
                        if not raw_timestamp:
                            return False
                        try:
                            parsed = datetime.fromisoformat(
                                str(raw_timestamp).replace("Z", "+00:00")
                            )
                        except (TypeError, ValueError):
                            return False
                        return parsed.tzinfo is not None and parsed.utcoffset() is not None

                    if not has_valid_timestamp(details[-1]):
                        return details, True
                    suffix = []
                    for item in reversed(details):
                        if not has_valid_timestamp(item):
                            break
                        suffix.append(item)
                    suffix.reverse()
                    return suffix, False

                book_candidate_samples, book_tail_missing_ingress = current_ingress_samples(book)
                trade_candidate_samples, trade_tail_missing_ingress = current_ingress_samples(trade)

                def ingress_time(item: Mapping[str, Any]) -> datetime | None:
                    raw_timestamp = item.get("received_at_utc")
                    if not raw_timestamp:
                        return None
                    try:
                        parsed = datetime.fromisoformat(str(raw_timestamp).replace("Z", "+00:00"))
                    except (TypeError, ValueError):
                        return None
                    return parsed if parsed.tzinfo is not None and parsed.utcoffset() is not None else None

                book_timed = [
                    (item, timestamp)
                    for item in book_candidate_samples
                    if (timestamp := ingress_time(item)) is not None
                ]
                trade_timed = [
                    (item, timestamp)
                    for item in trade_candidate_samples
                    if (timestamp := ingress_time(item)) is not None
                ]
                candidate_times = [timestamp for _, timestamp in (*book_timed, *trade_timed)]
                candidate_alignment_gap = None
                if book_timed and trade_timed:
                    book_candidate_times = [timestamp for _, timestamp in book_timed]
                    trade_candidate_times = [timestamp for _, timestamp in trade_timed]
                    candidate_alignment_gap = max(
                        0.0,
                        max(min(book_candidate_times), min(trade_candidate_times)).timestamp()
                        - min(max(book_candidate_times), max(trade_candidate_times)).timestamp(),
                    )
                selection_end = max(candidate_times) if candidate_times else None
                selection_start = (
                    selection_end - timedelta(seconds=self.MAX_CAPTURE_WINDOW_SECONDS)
                    if selection_end is not None else None
                )
                # Keep only the newest common socket-ingress window. This allows a
                # long-running capture to become reviewable without widening the
                # 60-second evidence window or reusing old observations.
                if book_tail_missing_ingress or trade_tail_missing_ingress:
                    # Preserve the unreviewable tail in the report so operators can
                    # see exactly which samples lack ingress timestamps. It remains
                    # blocked and is never treated as timed reconciliation evidence.
                    book_samples = book_candidate_samples
                    trade_samples = trade_candidate_samples
                else:
                    book_samples = [
                        item for item, timestamp in book_timed
                        if selection_start is not None and selection_start <= timestamp <= selection_end
                    ]
                    trade_samples = [
                        item for item, timestamp in trade_timed
                        if selection_start is not None and selection_start <= timestamp <= selection_end
                    ]
                book_with_ingress = sum(bool(item.get("received_at_utc")) for item in book_samples)
                trade_with_ingress = sum(bool(item.get("received_at_utc")) for item in trade_samples)
                book_without_ingress = len(book_samples) - book_with_ingress
                trade_without_ingress = len(trade_samples) - trade_with_ingress
                book_values = [
                    value for item in book_samples
                    if (value := self._number(item.get("quantity"))) is not None
                ]
                trade_values = [
                    value for item in trade_samples
                    if (value := self._number(item.get("quantity"))) is not None
                ]
                book_raw_range = {
                    "min": str(min(book_values)), "max": str(max(book_values))
                } if book_values else None
                trade_raw_range = {
                    "min": str(min(trade_values)), "max": str(max(trade_values))
                } if trade_values else None

                alignment_gap = None
                capture_span = None
                candidate_capture_span = None
                if candidate_times:
                    candidate_capture_span = (
                        max(candidate_times) - min(candidate_times)
                    ).total_seconds()
                if book_samples and trade_samples:
                    book_times = [ingress_time(item) for item in book_samples]
                    trade_times = [ingress_time(item) for item in trade_samples]
                    book_times = [value for value in book_times if value is not None]
                    trade_times = [value for value in trade_times if value is not None]
                    if book_times and trade_times:
                        book_start, book_end = min(book_times), max(book_times)
                        trade_start, trade_end = min(trade_times), max(trade_times)
                        alignment_gap = max(
                            0.0,
                            max(book_start, trade_start).timestamp()
                            - min(book_end, trade_end).timestamp(),
                        )
                        capture_span = (
                            max(book_end, trade_end) - min(book_start, trade_start)
                        ).total_seconds()
                aligned = (
                    alignment_gap is not None
                    and alignment_gap <= self.MAX_FEED_ALIGNMENT_GAP_SECONDS
                    and capture_span is not None
                    and capture_span <= self.MAX_CAPTURE_WINDOW_SECONDS
                )
                if missing:
                    review_status = "WAITING_FOR_BOTH_FEEDS"
                elif book_tail_missing_ingress or trade_tail_missing_ingress:
                    review_status = "MISSING_SOCKET_INGRESS_TIMESTAMP"
                elif min(len(book_candidate_samples), len(trade_candidate_samples)) < 5:
                    review_status = "INSUFFICIENT_OBSERVATIONS"
                elif candidate_alignment_gap is None:
                    review_status = "CAPTURE_WINDOWS_NOT_ALIGNED"
                elif candidate_alignment_gap > self.MAX_FEED_ALIGNMENT_GAP_SECONDS:
                    review_status = "CAPTURE_WINDOWS_NOT_ALIGNED"
                elif min(len(book_samples), len(trade_samples)) < 5:
                    review_status = (
                        "CAPTURE_WINDOW_TOO_WIDE"
                        if candidate_capture_span is not None
                        and candidate_capture_span > self.MAX_CAPTURE_WINDOW_SECONDS
                        else "INSUFFICIENT_OBSERVATIONS"
                    )
                elif (
                    book_without_ingress > 0
                    or trade_without_ingress > 0
                    or book_with_ingress < 5
                    or trade_with_ingress < 5
                ):
                    review_status = "MISSING_SOCKET_INGRESS_TIMESTAMP"
                elif alignment_gap is None or alignment_gap > self.MAX_FEED_ALIGNMENT_GAP_SECONDS:
                    review_status = "CAPTURE_WINDOWS_NOT_ALIGNED"
                elif capture_span is None or capture_span > self.MAX_CAPTURE_WINDOW_SECONDS:
                    review_status = "CAPTURE_WINDOW_TOO_WIDE"
                else:
                    review_status = "MANUAL_REVIEW_AVAILABLE"
                reconciliation.append({
                    "symbol": symbol,
                    "status": review_status,
                    "observed_feeds": present,
                    "missing_feeds": missing,
                    "book_quantity_count": len(book_samples),
                    "trade_quantity_count": len(trade_samples),
                    "book_quantity_candidate_count": len(book_candidate_samples),
                    "trade_quantity_candidate_count": len(trade_candidate_samples),
                    "book_quantity_count_total": int(book.get("quantity_count", 0)) if book else 0,
                    "trade_quantity_count_total": int(trade.get("quantity_count", 0)) if trade else 0,
                    "book_quantity_samples_with_ingress_timestamp": book_with_ingress,
                    "book_quantity_samples_without_ingress_timestamp": book_without_ingress,
                    "trade_quantity_samples_with_ingress_timestamp": trade_with_ingress,
                    "trade_quantity_samples_without_ingress_timestamp": trade_without_ingress,
                    "book_raw_range": book_raw_range,
                    "trade_raw_range": trade_raw_range,
                    "book_samples": book_samples,
                    "trade_samples": trade_samples,
                    "capture_alignment": {
                        "status": "ALIGNED" if aligned and review_status != "CAPTURE_WINDOW_TOO_WIDE" else (
                            "NOT_ALIGNED" if (
                                review_status == "CAPTURE_WINDOWS_NOT_ALIGNED"
                                or (candidate_alignment_gap is not None and candidate_alignment_gap > self.MAX_FEED_ALIGNMENT_GAP_SECONDS)
                            )
                            else "WINDOW_TOO_WIDE" if (
                                review_status == "CAPTURE_WINDOW_TOO_WIDE"
                                or (capture_span is not None and capture_span > self.MAX_CAPTURE_WINDOW_SECONDS)
                            )
                            else "UNKNOWN"
                        ),
                        "capture_window_gap_seconds": round(
                            alignment_gap if alignment_gap is not None else candidate_alignment_gap, 3
                        ) if alignment_gap is not None or candidate_alignment_gap is not None else None,
                        "nearest_observation_gap_seconds": round(
                            alignment_gap if alignment_gap is not None else candidate_alignment_gap, 3
                        ) if alignment_gap is not None or candidate_alignment_gap is not None else None,
                        "maximum_allowed_gap_seconds": self.MAX_FEED_ALIGNMENT_GAP_SECONDS,
                        "combined_capture_window_seconds": round(capture_span, 3) if capture_span is not None else None,
                        "candidate_combined_capture_window_seconds": (
                            round(candidate_capture_span, 3) if candidate_capture_span is not None else None
                        ),
                        "candidate_feed_interval_gap_seconds": (
                            round(candidate_alignment_gap, 3) if candidate_alignment_gap is not None else None
                        ),
                        "selected_window_start_utc": (
                            selection_start.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
                            if selection_start is not None else None
                        ),
                        "selected_window_end_utc": (
                            selection_end.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
                            if selection_end is not None else None
                        ),
                        "maximum_capture_window_seconds": self.MAX_CAPTURE_WINDOW_SECONDS,
                        "uses_socket_ingress_timestamps": True,
                        "processing_timestamps_are_not_used_for_alignment": True,
                    },
                    "unit_assignment": "UNVERIFIED",
                    "automatic_unit_inference": False,
                    "blockers": (
                        ["BOTH_FEED_TYPES_REQUIRED"] if missing else
                        ["AT_LEAST_5_VALID_SAMPLES_PER_FEED_REQUIRED"] if review_status == "INSUFFICIENT_OBSERVATIONS" else
                        ["SOCKET_INGRESS_TIMESTAMP_REQUIRED_FOR_EVERY_QUANTITY_SAMPLE"] if review_status == "MISSING_SOCKET_INGRESS_TIMESTAMP" else
                        ["FEED_OBSERVATIONS_MUST_BE_WITHIN_5_SECONDS"] if review_status == "CAPTURE_WINDOWS_NOT_ALIGNED" else
                        ["CAPTURE_WINDOW_MUST_NOT_EXCEED_60_SECONDS"] if review_status == "CAPTURE_WINDOW_TOO_WIDE" else
                        ["MANUAL_CONTROLLED_RECONCILIATION_REQUIRED"]
                    ),
                })
            return {
                "purpose": "CONTROLLED_RECONCILIATION_ONLY",
                "reconciliation_policy": {
                    "minimum_samples_per_feed_for_manual_review": 5,
                    "maximum_capture_window_gap_seconds": self.MAX_FEED_ALIGNMENT_GAP_SECONDS,
                    "maximum_combined_capture_window_seconds": self.MAX_CAPTURE_WINDOW_SECONDS,
                    "timestamps_are_socket_ingress_receive_times_not_processing_times_or_exchange_event_times": True,
                    "every_quantity_sample_in_current_contiguous_window_requires_ingress_timestamp": True,
                    "selection": "NEWEST_COMMON_SOCKET_INGRESS_WINDOW",
                    "selection_window_seconds": self.MAX_CAPTURE_WINDOW_SECONDS,
                    "selection_uses_processing_timestamps": False,
                    "legacy_untimestamped_samples_are_retained_in_lifetime_statistics_but_excluded_from_current_review": True,
                    "raw_ranges_are_not_proof_of_equivalent_units": True,
                    "automatic_unit_inference": False,
                },
                "reconciliation": reconciliation,
                "timestamp_semantics": "SOCKET_INGRESS_RECEIVE_TIME_UTC_NOT_PROCESSING_TIME_OR_EXCHANGE_EVENT_TIME",
                "feeds_into_research_or_paper": False,
                "history_limit_per_contract_event_type": self._history_limit,
                "storage": {
                    "enabled": bool(self._storage_path),
                    "backend": "SQLITE" if self._storage_path else "MEMORY_ONLY",
                    "status": (
                        "ERROR" if self._storage_error is not None
                        else "OK" if self._db is not None
                        else "CLOSED" if self._storage_path
                        else "DISABLED"
                    ),
                    "error": self._storage_error,
                    "max_contract_event_rows": self._max_contract_event_rows,
                },
                "contracts_event_types": rows,
            }
