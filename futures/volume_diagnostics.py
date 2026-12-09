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
from typing import Any, Mapping


class FuturesFeedVolumeDiagnostics:
    """Keep compact raw-size samples by exact contract and feed event type."""

    def __init__(self, *, history_limit: int = 20, contract_symbols: Mapping[str, str] | None = None) -> None:
        if isinstance(history_limit, bool) or not isinstance(history_limit, int) or history_limit < 1:
            raise ValueError("history_limit must be a positive integer")
        self._history_limit = history_limit
        self._contract_symbols = {
            str(root).strip().upper(): str(symbol).strip().upper()
            for root, symbol in (contract_symbols or {}).items()
            if str(root).strip() and str(symbol).strip()
        }
        self._rows: dict[tuple[str, str], dict[str, Any]] = {}
        self._lock = Lock()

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

        values: list[Decimal] = []
        if kind == "ORDER_BOOK":
            for field in ("bid_levels", "ask_levels"):
                levels = event.get(field)
                if not isinstance(levels, (list, tuple)):
                    continue
                for level in levels:
                    if isinstance(level, Mapping):
                        raw = level.get("size", level.get("quantity", level.get("volume")))
                    elif isinstance(level, (list, tuple)) and len(level) >= 2:
                        raw = level[1]
                    elif hasattr(level, "size") or hasattr(level, "quantity") or hasattr(level, "volume"):
                        raw = getattr(level, "size", None)
                        if raw is None:
                            raw = getattr(level, "quantity", None)
                        if raw is None:
                            raw = getattr(level, "volume", None)
                    else:
                        continue
                    number = self._number(raw)
                    if number is not None:
                        values.append(number)
        else:
            raw = event.get("size", event.get("quantity", event.get("volume")))
            number = self._number(raw)
            if number is not None:
                values.append(number)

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
                "events_without_quantity": 0,
                "first_received_at_utc": None,
                "last_received_at_utc": None,
            })
            received_at = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
            if row["first_received_at_utc"] is None:
                row["first_received_at_utc"] = received_at
            row["last_received_at_utc"] = received_at
            row["event_count"] += 1
            if not values:
                row["events_without_quantity"] += 1
            for number in values:
                row["quantity_count"] += 1
                current_min = row["min_raw_quantity"]
                current_max = row["max_raw_quantity"]
                if current_min is None or number < current_min:
                    row["min_raw_quantity"] = number
                if current_max is None or number > current_max:
                    row["max_raw_quantity"] = number
                row["samples"].append(str(number))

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
                    "events_without_quantity": row["events_without_quantity"],
                    "first_received_at_utc": row["first_received_at_utc"],
                    "last_received_at_utc": row["last_received_at_utc"],
                })
            return {
                "purpose": "CONTROLLED_RECONCILIATION_ONLY",
                "timestamp_semantics": "LOCAL_RECEIVE_TIME_UTC_NOT_EXCHANGE_EVENT_TIME",
                "feeds_into_research_or_paper": False,
                "history_limit_per_contract_event_type": self._history_limit,
                "contracts_event_types": rows,
            }
