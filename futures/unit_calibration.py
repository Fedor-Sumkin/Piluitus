"""Independent, fail-closed reconciliation of Finam volume units against MOEX ISS.

The engine never infers units from plausibility. It promotes Book and Trade
multipliers independently only after exact contract/price/time/side matches
against the MOEX FORTS RFUD reference feed.
"""
from __future__ import annotations

from collections import defaultdict, deque
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext
from hashlib import sha256
import json
from math import isfinite
from pathlib import Path
import sqlite3
import threading
import uuid
from typing import Any, Mapping


REFERENCE_SOURCE = "MOEX_ISS_FORTS_RFUD"
REFERENCE_BOARD = "RFUD"
EVIDENCE_NAME = "CONTROLLED_RECONCILIATION"


def _decimal(value: Any) -> Decimal | None:
    if isinstance(value, bool) or value is None:
        return None
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    return result if result.is_finite() else None


def _positive_quantity(value: Any) -> int | None:
    parsed = _decimal(value)
    if parsed is None or parsed <= 0 or parsed != parsed.to_integral_value():
        return None
    return int(parsed)


def _timestamp(value: Any) -> datetime | None:
    """Parse the same provider timestamp shapes accepted by the Finam stream validator."""
    try:
        if isinstance(value, datetime):
            result = value
        elif isinstance(value, Mapping):
            seconds_raw = value.get("seconds")
            nanos_raw = value.get("nanos", 0)
            if seconds_raw is None:
                return None
            seconds = float(seconds_raw)
            nanos = float(nanos_raw or 0.0)
            if not isfinite(seconds) or not isfinite(nanos):
                return None
            result = datetime.fromtimestamp(
                seconds + nanos / 1_000_000_000.0, tz=timezone.utc
            )
        elif isinstance(value, (int, float)) and not isinstance(value, bool):
            epoch = float(value)
            if not isfinite(epoch):
                return None
            if epoch >= 1e18:
                epoch /= 1_000_000_000.0
            elif epoch >= 1e15:
                epoch /= 1_000_000.0
            elif epoch >= 1e12:
                epoch /= 1_000.0
            result = datetime.fromtimestamp(epoch, tz=timezone.utc)
        elif isinstance(value, str) and value.strip():
            raw = value.strip()
            try:
                epoch = float(raw)
            except ValueError:
                result = datetime.fromisoformat(raw.replace("Z", "+00:00"))
            else:
                if not isfinite(epoch):
                    return None
                if epoch >= 1e18:
                    epoch /= 1_000_000_000.0
                elif epoch >= 1e15:
                    epoch /= 1_000_000.0
                elif epoch >= 1e12:
                    epoch /= 1_000.0
                result = datetime.fromtimestamp(epoch, tz=timezone.utc)
        else:
            return None
    except (OSError, OverflowError, TypeError, ValueError):
        return None
    if result.tzinfo is None or result.utcoffset() is None:
        # Match the Finam stream validator: provider timestamps without an
        # explicit offset are interpreted as UTC, never as the host timezone.
        result = result.replace(tzinfo=timezone.utc)
    return result.astimezone(timezone.utc)


def _side(value: Any) -> str | None:
    normalized = str(value or "").strip().upper()
    if normalized in {"B", "BUY", "BID", "BUYER", "SIDE_BUY"}:
        return "BUY"
    if normalized in {"S", "SELL", "ASK", "SELLER", "SIDE_SELL"}:
        return "SELL"
    return None


def _canonical_payload(value: Mapping[str, Any]) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def contract_fingerprint(spec: Any) -> str:
    """Hash the exact metadata generation to which a unit calibration applies."""
    def value(name: str) -> Any:
        if isinstance(spec, Mapping):
            return spec.get(name)
        return getattr(spec, name, None)

    bands = value("price_tick_bands") or ()
    normalized_bands = []
    for band in bands:
        if isinstance(band, Mapping):
            normalized_bands.append({
                "min_price": str(band.get("min_price")) if band.get("min_price") is not None else None,
                "max_price": str(band.get("max_price")) if band.get("max_price") is not None else None,
                "tick": str(band.get("tick")),
            })
        else:
            normalized_bands.append({
                "min_price": str(getattr(band, "min_price", None)),
                "max_price": str(getattr(band, "max_price", None)),
                "tick": str(getattr(band, "tick", None)),
            })
    payload = {
        "symbol": str(value("symbol") or "").strip().upper(),
        "exchange": str(value("exchange") or "").strip().upper(),
        "currency": str(value("currency") or "").strip().upper(),
        "price_tick": str(value("price_tick")),
        "tick_value": str(value("tick_value")) if value("tick_value") is not None else None,
        "contract_size": str(value("contract_size")) if value("contract_size") is not None else None,
        "quantity_step": value("quantity_step"),
        "minimum_quantity": value("minimum_quantity"),
        "initial_margin_long": (
            str(value("initial_margin_long")) if value("initial_margin_long") is not None else None
        ),
        "initial_margin_short": (
            str(value("initial_margin_short")) if value("initial_margin_short") is not None else None
        ),
        "expiration_date": str(value("expiration_date")) if value("expiration_date") else None,
        "last_trade_date": str(value("last_trade_date")) if value("last_trade_date") else None,
        "is_perpetual": value("is_perpetual"),
        "metadata_source": str(value("metadata_source") or ""),
        "price_cost": str(value("price_cost")) if value("price_cost") is not None else None,
        "price_cost_source": str(value("price_cost_source") or ""),
        "price_tick_bands": normalized_bands,
    }
    return sha256(_canonical_payload(payload).encode("utf-8")).hexdigest()


class FuturesUnitCalibrationStore:
    """Append-only SQLite evidence store; latest record controls eligibility."""

    def __init__(self, path: str | Path = "data/futures/unit_calibration.sqlite3") -> None:
        self.path = Path(path).expanduser()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        with self._connection() as db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS unit_calibrations (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    calibration_id TEXT NOT NULL UNIQUE,
                    symbol TEXT NOT NULL,
                    component TEXT NOT NULL CHECK(component IN ('BOOK','TRADE')),
                    contract_fingerprint TEXT NOT NULL,
                    status TEXT NOT NULL CHECK(status IN ('VERIFIED','REVOKED','REJECTED')),
                    multiplier TEXT,
                    sample_count INTEGER NOT NULL,
                    snapshot_count INTEGER NOT NULL,
                    reference_source TEXT NOT NULL,
                    reference_board TEXT NOT NULL,
                    reference_secid TEXT NOT NULL,
                    reference_lot_volume INTEGER NOT NULL,
                    first_observed_at TEXT,
                    last_observed_at TEXT,
                    created_at TEXT NOT NULL,
                    evidence_hash TEXT NOT NULL,
                    evidence_json TEXT NOT NULL
                )
            """)
            db.execute("""
                CREATE INDEX IF NOT EXISTS idx_unit_calibration_latest
                ON unit_calibrations(symbol, component, contract_fingerprint, id DESC)
            """)

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(str(self.path), timeout=10.0)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        db.execute("PRAGMA busy_timeout=10000")
        return db

    @contextmanager
    def _connection(self):
        db = self._connect()
        try:
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    @staticmethod
    def _decode_verified_row(row: sqlite3.Row | Mapping[str, Any]) -> dict[str, Any]:
        result = dict(row)
        evidence_json = result.pop("evidence_json", "")
        try:
            evidence = json.loads(evidence_json)
            hash_valid = (
                isinstance(evidence, dict)
                and sha256(evidence_json.encode("utf-8")).hexdigest() == result.get("evidence_hash")
            )
            fields_match = hash_valid and all(
                str(evidence.get(name)) == str(result.get(name))
                for name in (
                    "calibration_id", "symbol", "component",
                    "contract_fingerprint", "status", "multiplier",
                    "reference_source", "reference_board",
                    "reference_secid", "reference_lot_volume",
                    "sample_count", "snapshot_count", "first_observed_at",
                    "last_observed_at", "created_at",
                )
            )
            result["evidence"] = evidence if fields_match else {}
            if not fields_match:
                result["status"] = "REJECTED"
        except (TypeError, ValueError):
            result["evidence"] = {}
            result["status"] = "REJECTED"
        return result

    def append(
        self,
        *,
        symbol: str,
        component: str,
        fingerprint: str,
        status: str,
        multiplier: Decimal | str | None,
        sample_count: int,
        snapshot_count: int,
        reference_secid: str,
        lot_volume: int,
        evidence: Mapping[str, Any],
        first_observed_at: str | None = None,
        last_observed_at: str | None = None,
    ) -> dict[str, Any]:
        key = str(symbol or "").strip().upper()
        kind = str(component or "").strip().upper()
        state = str(status or "").strip().upper()
        secid = str(reference_secid or "").strip().upper()
        if key.count("@") != 1 or key.split("@", 1)[1] != "RTSX":
            raise ValueError("calibration requires an exact SYMBOL@RTSX identifier")
        if kind not in {"BOOK", "TRADE"} or state not in {"VERIFIED", "REVOKED", "REJECTED"}:
            raise ValueError("invalid calibration component or status")
        if not isinstance(fingerprint, str) or len(fingerprint) != 64:
            raise ValueError("contract fingerprint must be a SHA-256 digest")
        parsed_multiplier = _decimal(multiplier)
        if state == "VERIFIED" and (parsed_multiplier is None or parsed_multiplier <= 0):
            raise ValueError("verified calibration requires a positive finite multiplier")
        if (
            isinstance(sample_count, bool) or not isinstance(sample_count, int) or sample_count < 0
            or isinstance(snapshot_count, bool) or not isinstance(snapshot_count, int) or snapshot_count < 0
            or isinstance(lot_volume, bool) or not isinstance(lot_volume, int) or lot_volume <= 0
            or not secid
        ):
            raise ValueError("invalid calibration evidence counters or reference metadata")
        now = datetime.now(timezone.utc).isoformat()
        calibration_id = uuid.uuid4().hex
        proof = {
            "calibration_id": calibration_id,
            "symbol": key,
            "component": kind,
            "contract_fingerprint": fingerprint,
            "status": state,
            "multiplier": str(parsed_multiplier.normalize()) if parsed_multiplier is not None else None,
            "sample_count": sample_count,
            "snapshot_count": snapshot_count,
            "reference_source": REFERENCE_SOURCE,
            "reference_board": REFERENCE_BOARD,
            "reference_secid": secid,
            "reference_lot_volume": lot_volume,
            "first_observed_at": first_observed_at,
            "last_observed_at": last_observed_at,
            "created_at": now,
            "evidence": dict(evidence),
        }
        evidence_json = _canonical_payload(proof)
        evidence_hash = sha256(evidence_json.encode("utf-8")).hexdigest()
        with self._lock, self._connection() as db:
            db.execute("""
                INSERT INTO unit_calibrations (
                    calibration_id, symbol, component, contract_fingerprint, status,
                    multiplier, sample_count, snapshot_count, reference_source,
                    reference_board, reference_secid, reference_lot_volume,
                    first_observed_at, last_observed_at, created_at,
                    evidence_hash, evidence_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                calibration_id, key, kind, fingerprint, state,
                str(parsed_multiplier.normalize()) if parsed_multiplier is not None else None,
                sample_count, snapshot_count, REFERENCE_SOURCE, REFERENCE_BOARD,
                secid, lot_volume, first_observed_at, last_observed_at, now,
                evidence_hash, evidence_json,
            ))
        return {
            "calibration_id": calibration_id, "symbol": key, "component": kind,
            "status": state, "multiplier": proof["multiplier"],
            "sample_count": sample_count, "snapshot_count": snapshot_count,
            "contract_fingerprint": fingerprint, "reference_source": REFERENCE_SOURCE,
            "reference_board": REFERENCE_BOARD, "reference_secid": secid,
            "reference_lot_volume": lot_volume, "created_at": now,
            "evidence_hash": evidence_hash,
        }

    def latest(self, symbol: str, component: str, fingerprint: str) -> dict[str, Any] | None:
        with self._lock, self._connection() as db:
            row = db.execute("""
                SELECT * FROM unit_calibrations
                WHERE symbol=? AND component=? AND contract_fingerprint=?
                ORDER BY id DESC LIMIT 1
            """, (
                str(symbol or "").strip().upper(),
                str(component or "").strip().upper(),
                str(fingerprint or ""),
            )).fetchone()
        if row is None:
            return None
        return self._decode_verified_row(row)

    def verified_components(self, symbol: str, fingerprint: str) -> dict[str, dict[str, Any]]:
        output = {}
        for component in ("BOOK", "TRADE"):
            record = self.latest(symbol, component, fingerprint)
            if record and record.get("status") == "VERIFIED":
                output[component] = record
        return output

    def latest_records(self, *, limit: int = 200) -> list[dict[str, Any]]:
        bounded = max(1, min(int(limit), 1000))
        with self._lock, self._connection() as db:
            rows = db.execute("""
                SELECT c.* FROM unit_calibrations c
                JOIN (
                    SELECT MAX(id) AS latest_id
                    FROM unit_calibrations
                    GROUP BY symbol, component, contract_fingerprint
                ) latest ON latest.latest_id=c.id
                ORDER BY c.symbol, c.component
                LIMIT ?
            """, (bounded,)).fetchall()
        result = []
        for row in rows:
            result.append(self._decode_verified_row(row))
        return result


class FuturesUnitCalibrationEngine:
    """Match Finam observations to MOEX RFUD snapshots/trades and verify scale."""

    def __init__(
        self,
        store: FuturesUnitCalibrationStore,
        *,
        min_book_snapshots: int = 3,
        min_book_level_matches: int = 12,
        min_book_levels_per_side: int = 2,
        min_trade_matches: int = 15,
        max_time_skew_sec: float = 1.5,
        trade_grace_sec: float = 5.0,
        history_window_sec: float = 900.0,
    ) -> None:
        self.store = store
        for name, value in (
            ("min_book_snapshots", min_book_snapshots),
            ("min_book_level_matches", min_book_level_matches),
            ("min_book_levels_per_side", min_book_levels_per_side),
            ("min_trade_matches", min_trade_matches),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        for name, value in (
            ("max_time_skew_sec", max_time_skew_sec),
            ("trade_grace_sec", trade_grace_sec),
            ("history_window_sec", history_window_sec),
        ):
            parsed = _decimal(value)
            if parsed is None or parsed <= 0:
                raise ValueError(f"{name} must be finite and positive")
        self.min_book_snapshots = min_book_snapshots
        self.min_book_level_matches = min_book_level_matches
        self.min_book_levels_per_side = min_book_levels_per_side
        self.min_trade_matches = min_trade_matches
        self.max_time_skew_sec = float(max_time_skew_sec)
        self.trade_grace_sec = float(trade_grace_sec)
        self.history_window_sec = float(history_window_sec)
        self._finam_books: dict[str, deque[dict[str, Any]]] = defaultdict(lambda: deque(maxlen=5000))
        self._finam_trades: dict[str, deque[dict[str, Any]]] = defaultdict(lambda: deque(maxlen=10000))
        self._finam_trade_ids: dict[str, set[str]] = defaultdict(set)
        self._moex_trade_ids: dict[str, set[str]] = defaultdict(set)
        self._moex_trade_id_order: dict[str, deque[str]] = defaultdict(
            lambda: deque(maxlen=15000)
        )
        self._moex_trade_buckets: dict[str, dict[tuple[int, str, str], Decimal]] = defaultdict(dict)
        self._trade_bucket_metadata: dict[str, dict[tuple[int, str, str], dict[str, Any]]] = defaultdict(dict)
        self._matched_trade_buckets: dict[str, set[tuple[int, str, str]]] = defaultdict(set)
        self._book_ratios: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self._trade_ratios: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self._book_snapshot_ids: dict[str, set[str]] = defaultdict(set)
        self._book_snapshot_order: dict[str, deque[str]] = defaultdict(lambda: deque(maxlen=500))
        self._matched_finam_book_signatures: dict[str, set[str]] = defaultdict(set)
        self._matched_finam_book_order: dict[str, deque[str]] = defaultdict(
            lambda: deque(maxlen=5000)
        )
        self._status: dict[str, dict[str, Any]] = defaultdict(dict)
        self._active_fingerprints: dict[str, str] = {}
        self._active_lot_volumes: dict[str, int] = {}
        self._lock = threading.RLock()

    def _ensure_fingerprint(self, symbol: str, fingerprint: str) -> None:
        previous = self._active_fingerprints.get(symbol)
        if previous is not None and previous != fingerprint:
            for collection in (
                self._finam_books, self._finam_trades, self._finam_trade_ids,
                self._moex_trade_ids, self._moex_trade_id_order,
                self._moex_trade_buckets, self._trade_bucket_metadata,
                self._matched_trade_buckets, self._book_ratios, self._trade_ratios,
                self._book_snapshot_ids, self._book_snapshot_order,
                self._matched_finam_book_signatures, self._matched_finam_book_order,
            ):
                collection.pop(symbol, None)
            self._status.pop(symbol, None)
            # defaultdict factories recreate clean bounded buffers on next use.
        self._active_fingerprints[symbol] = fingerprint

    def _ensure_lot_volume(self, symbol: str, lot_volume: int) -> None:
        previous = self._active_lot_volumes.get(symbol)
        if previous is not None and previous != lot_volume:
            for collection in (
                self._moex_trade_ids, self._moex_trade_id_order,
                self._moex_trade_buckets, self._trade_bucket_metadata,
                self._matched_trade_buckets, self._book_ratios,
                self._trade_ratios, self._book_snapshot_ids,
                self._book_snapshot_order, self._matched_finam_book_signatures,
                self._matched_finam_book_order,
            ):
                collection.pop(symbol, None)
            self._status[symbol] = {
                "symbol": symbol,
                "book": {
                    "status": "BLOCKED",
                    "reason": "MOEX_LOT_VOLUME_CHANGED_RECALIBRATION_REQUIRED",
                },
                "trade": {
                    "status": "BLOCKED",
                    "reason": "MOEX_LOT_VOLUME_CHANGED_RECALIBRATION_REQUIRED",
                },
            }
        self._active_lot_volumes[symbol] = lot_volume

    @staticmethod
    def _level_map(rows: Any) -> dict[Decimal, int]:
        if not isinstance(rows, (list, tuple)):
            return {}
        result: dict[Decimal, int] = {}
        for row in rows:
            if isinstance(row, Mapping):
                price, quantity = row.get("price"), row.get("quantity", row.get("size"))
            elif isinstance(row, (list, tuple)) and len(row) >= 2:
                price, quantity = row[0], row[1]
            else:
                continue
            parsed_price = _decimal(price)
            parsed_quantity = _positive_quantity(quantity)
            if parsed_price is not None and parsed_price > 0 and parsed_quantity is not None:
                result[parsed_price] = parsed_quantity
        return result

    def observe_finam_event(self, event: Mapping[str, Any]) -> None:
        """Retain a small, bounded copy of raw Finam quantities before normalization."""
        if not isinstance(event, Mapping):
            return
        symbol = str(event.get("symbol") or event.get("ticker") or "").strip().upper()
        if symbol.count("@") != 1 or symbol.split("@", 1)[1] != "RTSX":
            return
        kind = str(event.get("event_type") or "").strip().upper()
        timestamp = _timestamp(
            event.get("order_book_timestamp") or event.get("timestamp")
        )
        if timestamp is None:
            return
        with self._lock:
            if kind == "ORDER_BOOK":
                bids = self._level_map(event.get("bid_levels"))
                asks = self._level_map(event.get("ask_levels"))
                if not bids or not asks or not bool(event.get("book_valid", True)):
                    return
                signature = sha256(_canonical_payload({
                    "time": timestamp.isoformat(),
                    "bids": [(str(p), q) for p, q in sorted(bids.items(), reverse=True)],
                    "asks": [(str(p), q) for p, q in sorted(asks.items())],
                }).encode("utf-8")).hexdigest()
                history = self._finam_books[symbol]
                if history and history[-1].get("signature") == signature:
                    return
                history.append({
                    "timestamp": timestamp, "bids": bids, "asks": asks,
                    "signature": signature,
                })
            elif kind in {"INSTRUMENT_TRADE", "INSTRUMENT_TRADES"}:
                price = _decimal(event.get("price"))
                quantity = _positive_quantity(
                    event.get("size", event.get("quantity", event.get("volume")))
                )
                side = _side(event.get("side"))
                if price is None or price <= 0 or quantity is None or side is None:
                    return
                raw_id = event.get("trade_id")
                trade_id = str(raw_id).strip() if raw_id not in (None, "") else ""
                if trade_id and trade_id in self._finam_trade_ids[symbol]:
                    return
                if not trade_id:
                    trade_id = sha256(_canonical_payload({
                        "timestamp": timestamp.isoformat(), "price": str(price),
                        "quantity": quantity, "side": side,
                        "received": str(event.get("received_monotonic") or ""),
                    }).encode("utf-8")).hexdigest()
                self._finam_trade_ids[symbol].add(trade_id)
                self._finam_trades[symbol].append({
                    "trade_id": trade_id, "timestamp": timestamp,
                    "price": price, "quantity": quantity, "side": side,
                })
                # Keep the dedup set bounded to the live observation window.
                if len(self._finam_trade_ids[symbol]) > 12000:
                    active = {item["trade_id"] for item in self._finam_trades[symbol]}
                    self._finam_trade_ids[symbol] = active

    def observe_moex_book(
        self,
        reference: Mapping[str, Any],
        *,
        lot_volume: int,
        fingerprint: str,
    ) -> dict[str, Any]:
        symbol = str(reference.get("symbol") or "").strip().upper()
        board = str(reference.get("board") or "").strip().upper()
        secid = str(reference.get("secid") or "").strip().upper()
        expected_secid = symbol.split("@", 1)[0] if "@" in symbol else ""
        timestamp = _timestamp(reference.get("timestamp"))
        sequence = str(reference.get("sequence") or "").strip()
        if (
            symbol.count("@") != 1 or symbol.split("@", 1)[1] != "RTSX"
            or board != REFERENCE_BOARD or str(reference.get("source") or "") != REFERENCE_SOURCE
            or not secid or secid != expected_secid
            or timestamp is None or not sequence
            or isinstance(lot_volume, bool) or not isinstance(lot_volume, int) or lot_volume <= 0
        ):
            return self._set_reason(symbol, "BOOK", "MOEX_BOOK_REFERENCE_INVALID")
        with self._lock:
            self._ensure_fingerprint(symbol, fingerprint)
            self._ensure_lot_volume(symbol, lot_volume)
            seen = self._book_snapshot_ids[symbol]
            if sequence in seen:
                return self._progress(symbol, "BOOK", "DUPLICATE_REFERENCE_SNAPSHOT")

            bids = self._level_map(reference.get("bids"))
            asks = self._level_map(reference.get("asks"))
            if not bids or not asks:
                return self._set_reason(symbol, "BOOK", "MOEX_BOOK_DEPTH_MISSING")
            finam_book = self._nearest_book(
                symbol, timestamp,
                excluded_signatures=self._matched_finam_book_signatures[symbol],
            )
            if finam_book is None:
                return self._set_reason(symbol, "BOOK", "WAITING_FOR_MATCHED_FINAM_BOOK")
            if abs((finam_book["timestamp"] - timestamp).total_seconds()) > self.max_time_skew_sec:
                return self._set_reason(symbol, "BOOK", "BOOK_TIMESTAMP_MISMATCH")
            matched: list[dict[str, Any]] = []
            side_counts = {"BUY": 0, "SELL": 0}
            for side_name, feed, ref in (
                ("BUY", finam_book["bids"], bids),
                ("SELL", finam_book["asks"], asks),
            ):
                for price in sorted(set(feed) & set(ref), reverse=(side_name == "BUY")):
                    raw_quantity = feed[price]
                    reference_contracts = ref[price] * lot_volume
                    if raw_quantity <= 0 or reference_contracts <= 0:
                        continue
                    ratio = self._exact_ratio(reference_contracts, raw_quantity)
                    if ratio is None:
                        revoked = self._revoke_if_conflict(
                            symbol, "BOOK", fingerprint, secid, lot_volume,
                            "BOOK_MULTIPLIER_NOT_EXACT",
                        )
                        if revoked:
                            return revoked
                        return self._set_reason(symbol, "BOOK", "BOOK_MULTIPLIER_NOT_EXACT")
                    matched.append({
                        "side": side_name, "price": str(price),
                        "finam_raw_quantity": raw_quantity,
                        "moex_lots": ref[price],
                        "reference_contract_quantity": reference_contracts,
                        "ratio": str(ratio),
                    })
                    side_counts[side_name] += 1
            if (
                side_counts["BUY"] < self.min_book_levels_per_side
                or side_counts["SELL"] < self.min_book_levels_per_side
            ):
                return self._set_reason(symbol, "BOOK", "BOOK_DEPTH_PRICE_MATCHES_INSUFFICIENT")
            # Only consume the MOEX sequence after this snapshot has a usable
            # one-to-one match against an independent Finam event.
            seen.add(sequence)
            order = self._book_snapshot_order[symbol]
            order.append(sequence)
            if len(order) == order.maxlen:
                retained = set(order)
                self._book_snapshot_ids[symbol].intersection_update(retained)

            used_signatures = self._matched_finam_book_signatures[symbol]
            if finam_book["signature"] in used_signatures:
                return self._progress(symbol, "BOOK", "DUPLICATE_FINAM_BOOK_SNAPSHOT")
            if len(self._matched_finam_book_order[symbol]) == self._matched_finam_book_order[symbol].maxlen:
                expired_signature = self._matched_finam_book_order[symbol][0]
                used_signatures.discard(expired_signature)
            self._matched_finam_book_order[symbol].append(finam_book["signature"])
            used_signatures.add(finam_book["signature"])
            ratios = self._book_ratios[symbol]
            ratios.extend({
                "ratio": Decimal(row["ratio"]),
                "timestamp": timestamp.isoformat(),
                "sequence": sequence,
                "level": row,
            } for row in matched)
            # Bound evidence and prevent one snapshot from dominating indefinitely.
            del ratios[:-1000]
            samples = len(ratios)
            snapshots = len({item["sequence"] for item in ratios})
            if snapshots < self.min_book_snapshots or samples < self.min_book_level_matches:
                return self._progress(
                    symbol, "BOOK", "COLLECTING",
                    sample_count=samples, snapshot_count=snapshots,
                    matched_levels_this_snapshot=len(matched),
                )
            candidate, error = self._stable_multiplier([item["ratio"] for item in ratios], [
                (item["level"]["finam_raw_quantity"], item["level"]["reference_contract_quantity"])
                for item in ratios
            ])
            if candidate is None:
                reason = (
                    "BOOK_MULTIPLIER_UNSTABLE"
                    if error == "CALIBRATION_MULTIPLIER_UNSTABLE"
                    else error or "BOOK_MULTIPLIER_UNSTABLE"
                )
                revoked = self._revoke_if_conflict(
                    symbol, "BOOK", fingerprint, secid, lot_volume, reason,
                    sample_count=samples, snapshot_count=snapshots,
                )
                if revoked:
                    return revoked
                return self._set_reason(
                    symbol, "BOOK", reason,
                    sample_count=samples, snapshot_count=snapshots,
                )
            first = min(item["timestamp"] for item in ratios)
            last = max(item["timestamp"] for item in ratios)
            return self._persist_component(
                symbol=symbol, component="BOOK", fingerprint=fingerprint,
                multiplier=candidate, sample_count=samples, snapshot_count=snapshots,
                secid=secid, lot_volume=lot_volume, first=first, last=last,
                evidence={
                    "matched_levels": [item["level"] for item in ratios[-100:]],
                    "distinct_reference_snapshots": snapshots,
                    "matched_levels_by_side": side_counts,
                    "time_skew_limit_sec": self.max_time_skew_sec,
                    "matching": "EXACT_PRICE_AND_SIDE_WITHIN_TIMESTAMP_WINDOW",
                },
            )

    def observe_moex_trades(
        self,
        symbol: str,
        trades: Any,
        *,
        secid: str,
        board: str,
        lot_volume: int,
        fingerprint: str,
        reference_source: str,
        now: datetime | None = None,
        incomplete_before_timestamp: str | datetime | None = None,
    ) -> dict[str, Any]:
        key = str(symbol or "").strip().upper()
        if (
            key.count("@") != 1 or key.split("@", 1)[1] != "RTSX"
            or str(reference_source or "") != REFERENCE_SOURCE
            or str(board or "").strip().upper() != REFERENCE_BOARD
            or str(secid or "").strip().upper() != key.split("@", 1)[0]
            or isinstance(lot_volume, bool) or not isinstance(lot_volume, int) or lot_volume <= 0
            or not isinstance(trades, (list, tuple))
        ):
            return self._set_reason(key, "TRADE", "MOEX_TRADE_REFERENCE_INVALID")
        current = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
        incomplete_before = _timestamp(incomplete_before_timestamp)
        incomplete_bucket = (
            int(incomplete_before.timestamp()) if incomplete_before is not None else None
        )
        with self._lock:
            self._ensure_fingerprint(key, fingerprint)
            self._ensure_lot_volume(key, lot_volume)
            seen = self._moex_trade_ids[key]
            buckets = self._moex_trade_buckets[key]
            metadata = self._trade_bucket_metadata[key]
            for row in trades:
                if not isinstance(row, Mapping):
                    continue
                trade_id = str(row.get("trade_id") or "").strip()
                timestamp = _timestamp(row.get("timestamp"))
                price = _decimal(row.get("price"))
                lots = _positive_quantity(row.get("quantity_lots", row.get("quantity")))
                side = _side(row.get("side"))
                if (
                    not trade_id or timestamp is None or price is None or price <= 0
                    or lots is None or side is None or trade_id in seen
                ):
                    continue
                if len(self._moex_trade_id_order[key]) == self._moex_trade_id_order[key].maxlen:
                    expired_id = self._moex_trade_id_order[key][0]
                    seen.discard(expired_id)
                self._moex_trade_id_order[key].append(trade_id)
                seen.add(trade_id)
                bucket = int(timestamp.timestamp())
                bucket_key = (bucket, str(price.normalize()), side)
                buckets[bucket_key] = buckets.get(bucket_key, Decimal(0)) + Decimal(lots * lot_volume)
                metadata[bucket_key] = {
                    "timestamp": timestamp.isoformat(), "trade_id": trade_id,
                    "price": str(price), "side": side,
                }
            # Expire only old unmatched observations. A delayed reference may
            # arrive, but no stale match is permitted to promote a multiplier.
            min_bucket = int(current.timestamp() - self.history_window_sec)
            for bucket_key in list(buckets):
                if bucket_key[0] < min_bucket:
                    buckets.pop(bucket_key, None)
                    metadata.pop(bucket_key, None)
                    self._matched_trade_buckets[key].discard(bucket_key)
            groups: dict[tuple[int, str, str], Decimal] = defaultdict(Decimal)
            for item in self._finam_trades[key]:
                bucket = int(item["timestamp"].timestamp())
                bucket_key = (bucket, str(item["price"].normalize()), item["side"])
                groups[bucket_key] += Decimal(item["quantity"])
            matches = []
            for bucket_key, reference_quantity in buckets.items():
                if bucket_key in self._matched_trade_buckets[key]:
                    continue
                # Do not match the current or recently open second: both feeds
                # must have had time to publish all prints for the bucket.
                if current.timestamp() < bucket_key[0] + 1 + self.trade_grace_sec:
                    continue
                if incomplete_bucket is not None and bucket_key[0] <= incomplete_bucket:
                    continue
                finam_quantity = groups.get(bucket_key)
                if finam_quantity is None or finam_quantity <= 0:
                    continue
                ratio = self._exact_ratio(reference_quantity, finam_quantity)
                if ratio is None:
                    revoked = self._revoke_if_conflict(
                        key, "TRADE", fingerprint, str(secid).strip().upper(),
                        lot_volume, "TRADE_MULTIPLIER_NOT_EXACT",
                    )
                    if revoked:
                        return revoked
                    return self._set_reason(key, "TRADE", "TRADE_MULTIPLIER_NOT_EXACT")
                self._matched_trade_buckets[key].add(bucket_key)
                matches.append({
                    "bucket_epoch": bucket_key[0],
                    "price": bucket_key[1],
                    "side": bucket_key[2],
                    "finam_raw_quantity": str(finam_quantity),
                    "reference_contract_quantity": str(reference_quantity),
                    "ratio": str(ratio),
                })
            ratios = self._trade_ratios[key]
            ratios.extend({
                "ratio": Decimal(item["ratio"]),
                "timestamp": datetime.fromtimestamp(item["bucket_epoch"], timezone.utc).isoformat(),
                "match": item,
            } for item in matches)
            del ratios[:-500]
            samples = len(ratios)
            if samples < self.min_trade_matches:
                return self._progress(
                    key, "TRADE", "COLLECTING",
                    sample_count=samples, snapshot_count=samples,
                    matched_trades_this_poll=len(matches),
                )
            candidate, error = self._stable_multiplier(
                [item["ratio"] for item in ratios],
                [
                    (
                        int(Decimal(item["match"]["finam_raw_quantity"])),
                        int(Decimal(item["match"]["reference_contract_quantity"])),
                    )
                    for item in ratios
                ],
            )
            if candidate is None:
                reason = (
                    "TRADE_MULTIPLIER_UNSTABLE"
                    if error == "CALIBRATION_MULTIPLIER_UNSTABLE"
                    else error or "TRADE_MULTIPLIER_UNSTABLE"
                )
                revoked = self._revoke_if_conflict(
                    key, "TRADE", fingerprint, str(secid).strip().upper(),
                    lot_volume, reason, sample_count=samples,
                    snapshot_count=samples,
                )
                if revoked:
                    return revoked
                return self._set_reason(
                    key, "TRADE", reason,
                    sample_count=samples, snapshot_count=samples,
                )
            first = min(item["timestamp"] for item in ratios)
            last = max(item["timestamp"] for item in ratios)
            return self._persist_component(
                symbol=key, component="TRADE", fingerprint=fingerprint,
                multiplier=candidate, sample_count=samples, snapshot_count=samples,
                secid=str(secid).strip().upper(), lot_volume=lot_volume,
                first=first, last=last,
                evidence={
                    "matched_trade_buckets": [item["match"] for item in ratios[-100:]],
                    "time_bucket_sec": 1,
                    "trade_grace_sec": self.trade_grace_sec,
                    "matching": "EXACT_SECOND_PRICE_AND_AGGRESSOR_SIDE",
                },
            )

    def _nearest_book(
        self,
        symbol: str,
        timestamp: datetime,
        *,
        excluded_signatures: set[str] | None = None,
    ) -> dict[str, Any] | None:
        history = self._finam_books.get(symbol)
        if not history:
            return None
        candidates = [
            item for item in history
            if excluded_signatures is None or item["signature"] not in excluded_signatures
        ]
        if not candidates:
            return None
        return min(
            candidates,
            key=lambda item: abs((item["timestamp"] - timestamp).total_seconds()),
        )

    @staticmethod
    def _exact_ratio(reference_quantity: int | Decimal, raw_quantity: int | Decimal) -> Decimal | None:
        reference = _decimal(reference_quantity)
        raw = _decimal(raw_quantity)
        if reference is None or raw is None or reference <= 0 or raw <= 0:
            return None
        with localcontext() as context:
            context.prec = 40
            ratio = reference / raw
        if not ratio.is_finite() or ratio <= 0:
            return None
        if raw * ratio != reference:
            return None
        return ratio.normalize()

    def _stable_multiplier(
        self,
        ratios: list[Decimal],
        pairs: list[tuple[int, int]],
    ) -> tuple[Decimal | None, str | None]:
        if not ratios or len(ratios) != len(pairs):
            return None, "CALIBRATION_SAMPLES_MISSING"
        ordered = sorted(ratios)
        candidate = ordered[len(ordered) // 2]
        if candidate <= 0:
            return None, "CALIBRATION_MULTIPLIER_INVALID"
        for raw_quantity, reference_quantity in pairs:
            raw = Decimal(raw_quantity)
            reference = Decimal(reference_quantity)
            predicted = raw * candidate
            if predicted != reference:
                # Quantities are discrete lot counts. Approximate agreement is
                # not evidence: every calibrated sample must reconcile exactly.
                return None, "CALIBRATION_MULTIPLIER_UNSTABLE"
            if predicted != predicted.to_integral_value():
                return None, "CALIBRATION_OUTPUT_NOT_WHOLE_CONTRACTS"
        return candidate.normalize(), None

    def _revoke_if_conflict(
        self,
        symbol: str,
        component: str,
        fingerprint: str,
        secid: str,
        lot_volume: int,
        reason: str,
        *,
        sample_count: int = 0,
        snapshot_count: int = 0,
    ) -> dict[str, Any] | None:
        previous = self.store.latest(symbol, component, fingerprint)
        if not previous or previous.get("status") != "VERIFIED":
            return None
        revoked = self.store.append(
            symbol=symbol, component=component, fingerprint=fingerprint,
            status="REVOKED", multiplier=None, sample_count=sample_count,
            snapshot_count=snapshot_count, reference_secid=secid,
            lot_volume=lot_volume,
            evidence={
                "reason": "INDEPENDENT_REFERENCE_CONFLICT",
                "conflict_code": reason,
                "previous_calibration_id": previous.get("calibration_id"),
                "previous_multiplier": previous.get("multiplier"),
            },
        )
        return self._progress(
            symbol, component, "REVOKED",
            calibration_id=revoked["calibration_id"],
            reason="CALIBRATION_REVOKED_AFTER_REFERENCE_CONFLICT",
            conflict_code=reason,
            previous_calibration_id=previous.get("calibration_id"),
        )

    def _persist_component(
        self,
        *,
        symbol: str,
        component: str,
        fingerprint: str,
        multiplier: Decimal,
        sample_count: int,
        snapshot_count: int,
        secid: str,
        lot_volume: int,
        first: str,
        last: str,
        evidence: Mapping[str, Any],
    ) -> dict[str, Any]:
        previous = self.store.latest(symbol, component, fingerprint)
        if previous and previous.get("status") == "VERIFIED":
            prior = _decimal(previous.get("multiplier"))
            if prior == multiplier:
                return self._progress(
                    symbol, component, "VERIFIED",
                    calibration_id=previous.get("calibration_id"),
                    multiplier=str(prior), sample_count=sample_count,
                    snapshot_count=snapshot_count,
                )
            revoked = self.store.append(
                symbol=symbol, component=component, fingerprint=fingerprint,
                status="REVOKED", multiplier=None, sample_count=sample_count,
                snapshot_count=snapshot_count, reference_secid=secid,
                lot_volume=lot_volume,
                evidence={
                    "reason": "NEW_REFERENCE_OBSERVATIONS_CONFLICT_WITH_PREVIOUS_MULTIPLIER",
                    "previous_calibration_id": previous.get("calibration_id"),
                    "previous_multiplier": str(prior),
                    "new_candidate_multiplier": str(multiplier),
                    "new_evidence": dict(evidence),
                },
                first_observed_at=first, last_observed_at=last,
            )
            return self._progress(
                symbol, component, "REVOKED",
                calibration_id=revoked["calibration_id"],
                reason="CALIBRATION_MULTIPLIER_CHANGED_REQUIRES_REVIEW",
            )
        saved = self.store.append(
            symbol=symbol, component=component, fingerprint=fingerprint,
            status="VERIFIED", multiplier=multiplier, sample_count=sample_count,
            snapshot_count=snapshot_count, reference_secid=secid,
            lot_volume=lot_volume, evidence=dict(evidence),
            first_observed_at=first, last_observed_at=last,
        )
        return self._progress(
            symbol, component, "VERIFIED",
            calibration_id=saved["calibration_id"],
            multiplier=saved["multiplier"], sample_count=sample_count,
            snapshot_count=snapshot_count,
            evidence_hash=saved["evidence_hash"],
        )

    def record_source_unavailable(
        self, symbol: str, reason: str, *, component: str = "SOURCE"
    ) -> dict[str, Any]:
        """Expose a missing reference feed without manufacturing a calibration sample."""
        return self._set_reason(
            str(symbol or "").strip().upper(),
            str(component or "SOURCE").strip().upper(),
            str(reason or "REFERENCE_UNAVAILABLE").strip().upper(),
        )

    def _set_reason(
        self, symbol: str, component: str, reason: str, **extra: Any
    ) -> dict[str, Any]:
        return self._progress(symbol, component, "BLOCKED", reason=reason, **extra)

    def _progress(
        self, symbol: str, component: str, status: str, **extra: Any
    ) -> dict[str, Any]:
        current = dict(self._status.get(symbol, {}))
        component_row = dict(current.get(component.lower(), {}))
        component_row.update({"status": status, **extra})
        current[component.lower()] = component_row
        current["symbol"] = symbol
        self._status[symbol] = current
        return dict(component_row)

    def revoke_if_lot_volume_changed(
        self, symbol: str, fingerprint: str, secid: str, lot_volume: int
    ) -> list[dict[str, Any]]:
        revoked = []
        for component in ("BOOK", "TRADE"):
            previous = self.store.latest(symbol, component, fingerprint)
            if (
                previous is None or previous.get("status") != "VERIFIED"
                or previous.get("reference_lot_volume") == lot_volume
            ):
                continue
            record = self.store.append(
                symbol=symbol, component=component, fingerprint=fingerprint,
                status="REVOKED", multiplier=None,
                sample_count=int(previous.get("sample_count") or 0),
                snapshot_count=int(previous.get("snapshot_count") or 0),
                reference_secid=secid, lot_volume=lot_volume,
                evidence={
                    "reason": "MOEX_LOT_VOLUME_CHANGED",
                    "previous_calibration_id": previous.get("calibration_id"),
                    "previous_lot_volume": previous.get("reference_lot_volume"),
                    "current_lot_volume": lot_volume,
                },
            )
            revoked.append(record)
            self._progress(
                symbol, component, "REVOKED",
                calibration_id=record["calibration_id"],
                reason="MOEX_LOT_VOLUME_CHANGED_REQUIRES_RECALIBRATION",
            )
        return revoked

    def verified_components(self, symbol: str, fingerprint: str) -> dict[str, dict[str, Any]]:
        return self.store.verified_components(symbol, fingerprint)

    def diagnostics(
        self, current_fingerprints: Mapping[str, str] | None = None
    ) -> dict[str, Any]:
        with self._lock:
            records = self.store.latest_records()
            symbols = set(self._status)
            symbols.update(row["symbol"] for row in records)
            progress = {}
            for symbol in sorted(symbols):
                state = dict(self._status.get(symbol, {}))
                active_fingerprint = (
                    current_fingerprints.get(symbol)
                    if isinstance(current_fingerprints, Mapping) else None
                )
                if active_fingerprint:
                    engine_fingerprint = self._active_fingerprints.get(symbol)
                    if engine_fingerprint not in (None, active_fingerprint):
                        state = {"symbol": symbol}
                    for component in ("BOOK", "TRADE"):
                        record = self.store.latest(symbol, component, active_fingerprint)
                        if record is None:
                            continue
                        state[component.lower()] = {
                            "status": record.get("status"),
                            "calibration_id": record.get("calibration_id"),
                            "multiplier": record.get("multiplier"),
                            "contract_fingerprint": record.get("contract_fingerprint"),
                            "created_at": record.get("created_at"),
                            "evidence_hash": record.get("evidence_hash"),
                            "reference_source": record.get("reference_source"),
                            "reference_board": record.get("reference_board"),
                            "sample_count": record.get("sample_count"),
                        }
                else:
                    state.pop("book", None)
                    state.pop("trade", None)
                book = state.get("book", {})
                trade = state.get("trade", {})
                state["paper_units_verified"] = (
                    book.get("status") == "VERIFIED" and trade.get("status") == "VERIFIED"
                )
                progress[symbol] = state
        return {
            "enabled": True,
            "reference_source": REFERENCE_SOURCE,
            "reference_board": REFERENCE_BOARD,
            "policy": {
                "min_book_snapshots": self.min_book_snapshots,
                "min_book_level_matches": self.min_book_level_matches,
                "min_book_levels_per_side": self.min_book_levels_per_side,
                "min_trade_matches": self.min_trade_matches,
                "max_time_skew_sec": self.max_time_skew_sec,
                "trade_grace_sec": self.trade_grace_sec,
                "history_window_sec": self.history_window_sec,
            },
            "progress": progress,
            "latest_evidence": [
                {
                    "calibration_id": row["calibration_id"],
                    "symbol": row["symbol"],
                    "component": row["component"],
                    "status": row["status"],
                    "multiplier": row["multiplier"],
                    "sample_count": row["sample_count"],
                    "snapshot_count": row["snapshot_count"],
                    "contract_fingerprint": row["contract_fingerprint"],
                    "reference_source": row["reference_source"],
                    "reference_board": row["reference_board"],
                    "reference_secid": row["reference_secid"],
                    "reference_lot_volume": row["reference_lot_volume"],
                    "created_at": row["created_at"],
                    "evidence_hash": row["evidence_hash"],
                }
                for row in records
            ],
        }
