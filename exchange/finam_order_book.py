import asyncio
import logging
import math
from decimal import Decimal, InvalidOperation
from datetime import datetime, timezone, timedelta
from typing import Any
import json
import re
import time
import httpx

logger = logging.getLogger("Piluitus.FinamGateway")
# Finam event timestamps occasionally step backwards by a few milliseconds
# across sequential WebSocket DATA frames. Material reversals remain rejected.
_ORDER_BOOK_EVENT_REORDER_TOLERANCE_SEC = 0.020
_MOSCOW_TZ = timezone(timedelta(hours=3), name="MSK")


from exchange.finam_stream_utils import (
    _event_timestamp_to_monotonic,
    _order_book_state_key_for_symbol,
)

def _provider_book_level_sample(raw_levels: object, *, limit: int = 8) -> list[dict[str, str]]:
    """Return a bounded, credential-free sample of provider book level fields."""
    if not isinstance(raw_levels, list):
        return []
    allowed = (
        "price", "side", "book_side", "action",
        "buySize", "sellSize", "buy_size", "sell_size",
        "bidSize", "askSize", "bid_size", "ask_size",
    )
    sample: list[dict[str, str]] = []
    for row in raw_levels[:limit]:
        if not isinstance(row, dict):
            continue
        normalized = {
            key: str(row[key])[:80]
            for key in allowed
            if key in row and row[key] is not None
        }
        if normalized:
            sample.append(normalized)
    return sample


class FinamOrderBookMixin:
    @staticmethod
    def _decimal(value: Any, default: float = 0.0) -> float:
        """Convert Finam decimal fields and reject NaN/Infinity."""
        if isinstance(value, dict):
            value = value.get("value", default)
        try:
            number = float(value)
        except (TypeError, ValueError, OverflowError):
            return default
        return number if math.isfinite(number) else default

    @staticmethod
    def _book_size_lots(value: Any) -> int | None:
        """Parse order-book quantity as a non-negative integer number of exchange lots."""
        if isinstance(value, dict):
            value = value.get("value")
        if isinstance(value, bool) or value is None:
            return None
        try:
            amount = Decimal(str(value).strip())
        except (InvalidOperation, TypeError, ValueError, AttributeError):
            return None
        if not amount.is_finite() or amount < 0 or amount != amount.to_integral_value():
            return None
        return int(amount)

    def invalidate_order_book_stream_state(
        self, symbol: object, *, reason: str = "REJECTED_EVENT"
    ) -> bool:
        """Discard a rejected book's delta chain until a new full provider snapshot."""
        instrument = str(symbol or "").strip().upper()
        if (
            instrument.count("@") != 1
            or any(ch.isspace() for ch in instrument)
            or not all(instrument.split("@", 1))
        ):
            return False
        state_key = _order_book_state_key_for_symbol(instrument)
        if not state_key:
            return False
        self._order_book_state.pop(state_key, None)
        self._crossed_bbo_since.pop(state_key, None)
        # Keep the last resubscribe timestamp; invalidation must not reset cooldown.
        self._order_book_snapshot_required.add(state_key)
        self._order_book_stream_resync_requested.add(state_key)
        self._order_book_stream_invalidation_count = (
            getattr(self, "_order_book_stream_invalidation_count", 0) + 1
        )
        self._order_book_stream_invalidation_last = {
            "symbol": instrument,
            "state_key": state_key,
            "reason": str(reason or "REJECTED_EVENT"),
            "invalidated_at": datetime.now(timezone.utc).isoformat(),
            "awaiting_full_snapshot": True,
        }
        logger.warning(
            "[FINAM ORDER BOOK] delta chain invalidated symbol=%s reason=%s; waiting for full snapshot",
            instrument, reason,
        )
        return True

    @staticmethod
    def _redact_for_log(value: Any) -> Any:
        """Recursively redact credentials before logging a server message."""
        secret_words = ("token", "secret", "authorization", "password", "api_key", "access_key")
        if isinstance(value, dict):
            redacted = {}
            for key, item in value.items():
                key_text = str(key).lower()
                redacted[key] = "<redacted>" if any(word in key_text for word in secret_words) else FinamOrderBookMixin._redact_for_log(item)
            return redacted
        if isinstance(value, list):
            return [FinamOrderBookMixin._redact_for_log(item) for item in value[:20]]
        return value

    @staticmethod
    def _safe_response_hint(response: httpx.Response, max_chars: int = 400) -> str:
        """Return a bounded provider error body with credentials redacted."""
        try:
            payload = response.json()
        except (ValueError, TypeError):
            payload = response.text or ""
        if isinstance(payload, (dict, list)):
            rendered = json.dumps(
                FinamOrderBookMixin._redact_for_log(payload),
                ensure_ascii=False,
                separators=(",", ":"),
            )
        else:
            rendered = str(payload)
        rendered = re.sub(
            r"(?i)(bearer\s+)[A-Za-z0-9._~+/=-]+",
            r"\1<redacted>",
            rendered,
        )
        rendered = re.sub(
            r'(?i)((?:access[_-]?token|refresh[_-]?token|token|authorization|password|secret|api[_-]?key)\s*[:=]\s*)("[^"]*"|[^,\s}]+)',
            r"\1<redacted>",
            rendered,
        )
        rendered = re.sub(r"\s+", " ", rendered).strip()
        return rendered[:max(0, int(max_chars))] or "<empty>"

    @staticmethod
    def _extract_order_book_symbol_hints(value: Any) -> set[str]:
        """Find instrument symbols in a decoded ORDER_BOOK envelope for diagnostics."""
        found: set[str] = set()
        symbol_keys = {
            "symbol", "symbols", "ticker", "securitycode", "symbolcode",
        }

        def add_symbol(candidate: Any) -> None:
            if isinstance(candidate, str):
                instrument = candidate.strip().upper()
                state_key = instrument.split("@", 1)[0] if instrument.endswith("@MISX") else instrument
                if state_key and len(state_key) <= 32 and not any(ch.isspace() for ch in state_key):
                    found.add(state_key)
            elif isinstance(candidate, dict):
                for nested_key, nested_value in candidate.items():
                    normalized = str(nested_key).replace("_", "").lower()
                    if normalized in symbol_keys or normalized == "code":
                        add_symbol(nested_value)
            elif isinstance(candidate, list):
                for item in candidate[:100]:
                    add_symbol(item)

        def visit(node: Any, depth: int = 0) -> None:
            if depth > 7:
                return
            if isinstance(node, dict):
                for key, child in node.items():
                    normalized = str(key).replace("_", "").lower()
                    if normalized in symbol_keys or normalized == "security":
                        add_symbol(child)
                    elif isinstance(child, (dict, list)):
                        visit(child, depth + 1)
            elif isinstance(node, list):
                for item in node[:100]:
                    visit(item, depth + 1)

        visit(value)
        return found

    @staticmethod
    def _decode_payload(payload: Any) -> Any:
        """Decode Finam's payload: it can be a dict or a JSON-encoded string."""
        if isinstance(payload, str):
            payload = payload.strip()
            if not payload:
                return {}
            try:
                return json.loads(payload)
            except json.JSONDecodeError:
                return {}
        return payload

    @classmethod
    def _extract_quotes(cls, envelope: dict) -> list[dict]:
        """Normalize Finam QUOTES envelopes, including JSON-string payloads.

        Current Finam messages can look like:
        {"type":"DATA", "subscription_type":"QUOTES",
         "payload":"{\"quote\":[{\"symbol\":...,\"last\":{\"value\":...}}]}"}

        In that format payload itself is a JSON string (not an object), and
        decimal-like fields such as last/lastSize/volume are objects containing
        a `value` member.
        """
        payload = cls._decode_payload(envelope.get("payload"))
        if not payload:
            payload = cls._decode_payload(envelope.get("data"))
        if not payload:
            payload = {}

        if isinstance(payload, list):
            candidates: Any = payload
        elif isinstance(payload, dict):
            candidates = (
                payload.get("quote")
                or payload.get("quotes")
                or payload.get("trades")
                or payload.get("trade")
            )
            if candidates is None and any(
                key in payload for key in ("symbol", "ticker", "security_code", "last", "price")
            ):
                candidates = [payload]
        else:
            candidates = None

        # Compatibility with envelopes that place the quote outside payload.
        if candidates is None:
            top_quote = cls._decode_payload(envelope.get("quote") or envelope.get("quotes"))
            if top_quote not in (None, {}, []):
                candidates = top_quote

        if isinstance(candidates, dict):
            candidates = [candidates]
        if not isinstance(candidates, list):
            return []

        envelope_timestamp = (
            envelope.get("timestamp") or envelope.get("datetime") or envelope.get("time")
            or (payload.get("timestamp") if isinstance(payload, dict) else None)
        )
        try:
            received_monotonic = float(envelope.get("_received_monotonic", time.monotonic()))
        except (TypeError, ValueError, OverflowError):
            received_monotonic = time.monotonic()

        result: list[dict] = []
        for item in candidates:
            if not isinstance(item, dict):
                continue

            symbol = str(
                item.get("symbol")
                or item.get("ticker")
                or item.get("security_code")
                or ""
            ).strip()
            if not symbol:
                continue

            # Finam decimal fields can be plain values or {"value": "..."}.
            last_raw = item.get("last")
            if last_raw is None:
                last_raw = item.get("price")
            if last_raw is None:
                last_raw = item.get("last_price")
            if last_raw is None:
                last_raw = item.get("close")
            price = cls._decimal(last_raw)
            if price <= 0:
                continue

            # The screener's per-event `volume` must be the size of this
            # trade, never cumulative session volume. Falling back to `volume`
            # fabricates a trade-size spike when lastSize is absent and can
            # distort both anomaly detection and VWAP weighting.
            last_size_raw = item.get("lastSize")
            if last_size_raw is None:
                last_size_raw = item.get("last_size")
            if last_size_raw is None:
                last_size_raw = item.get("size")
            session_volume_raw = item.get("volume")
            last_size = cls._decimal(last_size_raw)
            session_volume = cls._decimal(session_volume_raw)

            ticker = symbol.split("@")[0]
            bid_raw = item.get("bid")
            ask_raw = item.get("ask")
            # Prefer documented snake_case keys; fall back to legacy camelCase.
            bid_size_raw = item.get("bid_size")
            if bid_size_raw is None:
                bid_size_raw = item.get("bidSize")
            ask_size_raw = item.get("ask_size")
            if ask_size_raw is None:
                ask_size_raw = item.get("askSize")

            # Presence flags distinguish a partial update (field omitted) from an
            # explicit zero quote (Finam documents bid=0 when no active bid).
            bid_present = "bid" in item and bid_raw is not None and bid_raw != ""
            ask_present = "ask" in item and ask_raw is not None and ask_raw != ""
            bid_size_present = (
                ("bid_size" in item or "bidSize" in item)
                and bid_size_raw is not None and bid_size_raw != ""
            )
            ask_size_present = (
                ("ask_size" in item or "askSize" in item)
                and ask_size_raw is not None and ask_size_raw != ""
            )

            result.append({
                "ticker": ticker,
                "security_code": ticker,
                "symbol": symbol,
                "price": price,
                "volume": max(0.0, last_size),
                "last_size": max(0.0, last_size),
                "day_volume": max(0.0, session_volume),
                "bid": cls._decimal(bid_raw),
                "ask": cls._decimal(ask_raw),
                "bid_size": max(0.0, cls._decimal(bid_size_raw)),
                "ask_size": max(0.0, cls._decimal(ask_size_raw)),
                "bid_present": bool(bid_present),
                "ask_present": bool(ask_present),
                "bid_size_present": bool(bid_size_present),
                "ask_size_present": bool(ask_size_present),
                # An explicit null/empty item timestamp must not mask the
                # envelope event timestamp. Both feed paths use the same clock.
                "timestamp": item.get("timestamp") or envelope_timestamp,
                "received_monotonic": received_monotonic,
                "is_snapshot": bool(item.get("isDataSnapshot", item.get("is_snapshot", False))),
            })
        return result

    @classmethod
    def _extract_instrument_trades(cls, envelope: dict) -> list[dict[str, Any]]:
        """Normalize public Finam INSTRUMENT_TRADES events; never infer a trade from QUOTES."""
        payload = cls._decode_payload(envelope.get("payload"))
        if not payload:
            payload = cls._decode_payload(envelope.get("data"))
        if isinstance(payload, list):
            candidates: Any = payload
            parent_symbol = str(envelope.get("symbol") or envelope.get("ticker") or "").strip()
        elif isinstance(payload, dict):
            candidates = (
                payload.get("trades")
                or payload.get("trade")
                or payload.get("instrument_trades")
                or payload.get("instrumentTrades")
            )
            parent_symbol = str(
                payload.get("symbol")
                or payload.get("ticker")
                or payload.get("securityCode")
                or envelope.get("symbol")
                or envelope.get("ticker")
                or ""
            ).strip()
            if candidates is None and any(
                key in payload
                for key in (
                    "trade_id", "tradeId", "price", "tradePrice",
                    "size", "tradeSize",
                )
            ):
                candidates = [payload]
        else:
            return []
        if isinstance(candidates, dict):
            candidates = [candidates]
        if not isinstance(candidates, list):
            return []
        envelope_timestamp = envelope.get("timestamp") or envelope.get("datetime") or envelope.get("time")
        received = envelope.get("_received_monotonic", time.monotonic())
        try:
            received = float(received)
        except (TypeError, ValueError, OverflowError):
            received = time.monotonic()
        def normalize_trade_side(raw_side: Any) -> str | None:
            if raw_side is None:
                return None
            if isinstance(raw_side, bool):
                raise ValueError("Finam trade side enum cannot be boolean")
            if isinstance(raw_side, int):
                enum_values = {0: None, 1: "SIDE_BUY", 2: "SIDE_SELL"}
                if raw_side not in enum_values:
                    raise ValueError("unsupported Finam trade side enum")
                return enum_values[raw_side]
            if isinstance(raw_side, str):
                return raw_side.strip().upper() or None
            raise ValueError("Finam trade side must be a string or protobuf enum integer")

        def normalize_trade_id(item: dict[str, Any]) -> str | None:
            raw_id = item.get("trade_id")
            if raw_id is None:
                raw_id = item.get("tradeId")
            if raw_id is None:
                raw_id = item.get("id")
            if raw_id is None or raw_id == "":
                return None
            if isinstance(raw_id, str):
                return raw_id.strip() or None
            if isinstance(raw_id, int) and not isinstance(raw_id, bool):
                return str(raw_id)
            raise ValueError("Finam trade id must be a scalar string or integer")

        result: list[dict[str, Any]] = []
        for item in candidates:
            if not isinstance(item, dict):
                continue
            symbol = str(
                item.get("symbol")
                or item.get("ticker")
                or item.get("securityCode")
                or parent_symbol
            ).strip()
            if not symbol:
                continue
            raw_price = item.get("price")
            if raw_price is None:
                raw_price = item.get("tradePrice")
            # Fall back only when a preferred field is absent/null. A
            # reported zero/empty size is malformed and must not be masked
            # by a secondary field.
            raw_size = item.get("size")
            if raw_size is None:
                raw_size = item.get("quantity")
            if raw_size is None:
                raw_size = item.get("tradeSize")
            if raw_size is None:
                raw_size = item.get("volume")
            price = cls._decimal(raw_price)
            size = cls._decimal(raw_size)
            if price <= 0.0 or size <= 0.0:
                continue
            if item.get("timestamp") not in (None, ""):
                trade_timestamp = item.get("timestamp")
                timestamp_source = "TRADE_TIMESTAMP"
            elif item.get("tradeTimestamp") not in (None, ""):
                trade_timestamp = item.get("tradeTimestamp")
                timestamp_source = "TRADE_TIMESTAMP_CAMEL"
            elif item.get("tradeTime") not in (None, ""):
                trade_timestamp = item.get("tradeTime")
                timestamp_source = "TRADE_TIME"
            else:
                trade_timestamp = envelope_timestamp
                timestamp_source = (
                    "ENVELOPE_TIMESTAMP"
                    if envelope_timestamp not in (None, "") else "MISSING"
                )
            result.append({
                "event_type": "INSTRUMENT_TRADE",
                "ticker": symbol.split("@", 1)[0].upper(),
                "symbol": symbol.upper(),
                "trade_id": normalize_trade_id(item),
                "price": price,
                "size": size,
                "side": normalize_trade_side(
                    item.get("side") if item.get("side") is not None else item.get("tradeSide")
                ),
                "timestamp": trade_timestamp,
                "timestamp_source": timestamp_source,
                "received_monotonic": received,
                "received_at_utc": envelope.get("_received_at_utc"),
            })
        return result

    async def refresh_order_book_snapshot(self, ticker: str, queue: asyncio.Queue) -> bool:
        """Fetch a coherent control snapshot; REST sizes remain informational only."""
        symbol = str(ticker or "").strip().upper().split("@")[0]
        if not symbol:
            return False
        book = await self.get_ticker_order_book(symbol)
        if not isinstance(book, dict):
            return False

        def _levels(raw: object) -> list[dict[str, float]]:
            result: list[dict[str, float]] = []
            if not isinstance(raw, list):
                return result
            for row in raw:
                if not isinstance(row, dict):
                    continue
                price = self._decimal(row.get("price"))
                size = self._decimal(row.get("size", row.get("quantity", row.get("volume"))))
                if price > 0.0 and size > 0.0:
                    result.append({"price": price, "size": size})
            return result

        bids = _levels(book.get("bids"))
        asks = _levels(book.get("asks"))
        if not bids or not asks:
            logger.warning("Finam REST snapshot %s: нет обеих сторон BBO; старое состояние не заменяем.", symbol)
            return False
        best_bid = max(row["price"] for row in bids)
        best_ask = min(row["price"] for row in asks)
        if best_bid <= 0.0 or best_ask < best_bid:
            logger.warning(
                "Finam REST snapshot %s отклонён: некогерентный BBO Bid=%.6f Ask=%.6f.",
                symbol, best_bid, best_ask,
            )
            return False

        # REST does not expose a trustworthy exchange-event timestamp in this
        # adapter. Its receive time must never be promoted to a fresh WS event:
        # doing so would mutate the delta chain and could manufacture an
        # executable BBO. Keep this snapshot strictly diagnostic.
        mid = (best_bid + best_ask) / 2.0
        spread_pct = ((best_ask - best_bid) / mid * 100.0) if mid > 0.0 else math.inf
        state = self._order_book_state.get(symbol, {})
        ws_bids = state.get("bids", {}) if isinstance(state, dict) else {}
        ws_asks = state.get("asks", {}) if isinstance(state, dict) else {}
        ws_bid = max(ws_bids) if isinstance(ws_bids, dict) and ws_bids else 0.0
        ws_ask = min(ws_asks) if isinstance(ws_asks, dict) and ws_asks else 0.0
        if ws_bid > 0.0 and ws_ask >= ws_bid and ws_ask > 0.0:
            bid_delta_pct = (best_bid - ws_bid) / ws_bid * 100.0
            ask_delta_pct = (best_ask - ws_ask) / ws_ask * 100.0
            ws_text = (
                f"WS Bid={ws_bid:.6f} Ask={ws_ask:.6f}; "
                f"REST-vs-WS delta Bid={bid_delta_pct:+.3f}% Ask={ask_delta_pct:+.3f}%"
            )
        else:
            ws_text = "WS BBO=нет"
        logger.warning(
            "📚 [ORDER_BOOK REST CONTROL] %s: REST Bid=%.6f Ask=%.6f spread=%.3f%%; %s; "
            "снимок только диагностический: не помещён в торговую очередь, "
            "не изменяет WS delta-chain, подтверждения BBO или таймеры свежести.",
            symbol, best_bid, best_ask, spread_pct, ws_text,
        )
        return True

    def _extract_order_book_updates(self, envelope: dict) -> list[dict[str, Any]]:
        """Apply Finam ORDER_BOOK level updates and return current top-of-book states.

        Handles the documented payload.order_book[].rows form and common direct
        bids/asks snapshots. Rows are treated as absolute price-level sizes: a
        zero size removes that side at the price. If the stream provides a
        deletion without a side or size, it is ignored rather than guessing.
        """
        self._last_order_book_payload_valid = False
        self._last_order_book_out_of_order = False
        self._last_order_book_out_of_order_tickers.clear()
        self._last_order_book_unrecognized_tickers.clear()
        self._last_order_book_out_of_order_details.clear()
        self._last_order_book_invalid_timestamp_tickers: set[str] = set()
        self._last_order_book_snapshot_wait_tickers.clear()
        try:
            received_monotonic = float(envelope.get("_received_monotonic", time.monotonic()))
        except (TypeError, ValueError, OverflowError):
            received_monotonic = time.monotonic()
        payload = self._decode_payload(envelope.get("payload"))
        if not isinstance(payload, dict):
            payload = self._decode_payload(envelope.get("data"))
        if not isinstance(payload, dict):
            return []

        raw_books: Any = (
            payload.get("order_book")
            or payload.get("orderBook")
            or payload.get("orderbook")
            or payload.get("books")
        )
        if raw_books is None and (payload.get("symbol") or payload.get("ticker")):
            payload_snapshot_flag = bool(
                payload.get(
                    "is_data_snapshot",
                    payload.get("is_snapshot", payload.get("isDataSnapshot", False)),
                )
            )
            if any(key in payload for key in ("rows", "bids", "asks", "levels")) or payload_snapshot_flag:
                raw_books = [payload]
        if isinstance(raw_books, dict):
            raw_books = [raw_books]
        if not isinstance(raw_books, list):
            return []

        updates: list[dict[str, Any]] = []
        for book in raw_books:
            if not isinstance(book, dict):
                continue
            symbol = str(book.get("symbol") or book.get("ticker") or book.get("security_code") or "").strip()
            if not symbol:
                continue
            ticker = symbol.split("@")[0].upper()
            instrument_key = symbol.strip().upper()
            state_key = ticker if instrument_key.endswith("@MISX") else instrument_key
            if not ticker or not instrument_key:
                continue

            raw_rows_obj = book.get("rows")
            if not isinstance(raw_rows_obj, list):
                raw_rows_obj = book.get("levels")
            raw_rows = raw_rows_obj if isinstance(raw_rows_obj, list) else []
            raw_bids = book.get("bids")
            raw_asks = book.get("asks")
            snapshot_flag = bool(
                book.get(
                    "is_data_snapshot",
                    book.get(
                        "is_snapshot",
                        book.get("isDataSnapshot", payload.get("is_data_snapshot", payload.get("is_snapshot", False))),
                    ),
                )
            )
            has_level_payload = bool(
                isinstance(raw_rows_obj, list)
                or isinstance(raw_bids, list)
                or isinstance(raw_asks, list)
            )
            # Finam may send an explicit empty snapshot after a session closes.
            # It is authoritative evidence that the reconstructed book is empty,
            # unlike a malformed/empty delta which must remain unrecognized.
            empty_snapshot = bool(snapshot_flag and not has_level_payload)
            # Validate provider time before creating state or consuming a required
            # resnapshot. An invalid snapshot must not make an old delta chain usable.
            message_timestamp = (
                envelope.get("timestamp") or envelope.get("datetime") or envelope.get("time")
                or payload.get("timestamp")
            )
            message_event_seen = _event_timestamp_to_monotonic(
                message_timestamp, received_monotonic
            )
            if message_event_seen is None or not math.isfinite(message_event_seen):
                self._last_order_book_invalid_timestamp_tickers.add(state_key)
                continue

            state = self._order_book_state.get(state_key)
            prior_message_seen = float(
                (state or {}).get("last_event_monotonic", 0.0) or 0.0
            )
            # WebSocket DATA frames are delivered in stream order, but Finam event
            # timestamps can step backwards slightly between sequential frames.
            # Tolerate only the measured sub-20ms jitter; material reversals are
            # rejected before mutating reconstructed depth.
            if (
                prior_message_seen > 0.0
                and message_event_seen + _ORDER_BOOK_EVENT_REORDER_TOLERANCE_SEC < prior_message_seen
            ):
                self._last_order_book_out_of_order = True
                self._last_order_book_out_of_order_tickers.add(state_key)
                self._last_order_book_out_of_order_details[state_key] = {
                    "event_timestamp": str(message_timestamp or ""),
                    "event_monotonic": message_event_seen,
                    "prior_monotonic": prior_message_seen,
                    "age_delta_ms": round((prior_message_seen - message_event_seen) * 1000.0, 1),
                }
                continue

            # A forced resubscription breaks the previous delta chain. Until a
            # fresh provider snapshot arrives, deltas cannot safely rebuild BBO.
            if state_key in self._order_book_snapshot_required and not snapshot_flag:
                self._last_order_book_snapshot_wait_tickers.add(state_key)
                pending_resync = getattr(self, "_order_book_stream_resync_requested", None)
                if isinstance(pending_resync, set):
                    pending_resync.add(state_key)
                continue
            if snapshot_flag:
                self._order_book_snapshot_required.discard(state_key)
                self._order_book_stream_resync_requested.discard(state_key)
            if empty_snapshot:
                self._crossed_bbo_since.pop(state_key, None)
            if not has_level_payload and not empty_snapshot:
                self._last_order_book_unrecognized_tickers.add(state_key)
                continue
            self._last_order_book_payload_valid = True
            if state is None:
                state = self._order_book_state.setdefault(
                    state_key,
                    {
                        "bids": {}, "asks": {},
                        "bid_timestamps": {}, "ask_timestamps": {},
                        "initialized": False,
                        # Last BBO state actually delivered to the screener. Internal
                        # book mutations can temporarily form a crossed market; do not
                        # lose those changes while waiting for a coherent pair.
                        "published_bid": None, "published_ask": None,
                        "published_bid_timestamp": "", "published_ask_timestamp": "",
                        "bid_bbo_timestamp": "", "ask_bbo_timestamp": "",
                        "last_event_monotonic": 0.0,
                    },
                )
            state["last_event_monotonic"] = max(prior_message_seen, message_event_seen)
            bids: dict[float, float] = state["bids"]
            asks: dict[float, float] = state["asks"]
            bid_timestamps: dict[float, object] = state.setdefault("bid_timestamps", {})
            ask_timestamps: dict[float, object] = state.setdefault("ask_timestamps", {})
            # Capture the actual best levels before applying this message. A delta
            # to a deeper level must not make the unchanged BBO side look fresh.
            previous_bid = (max(bids), bids[max(bids)]) if bids else None
            previous_ask = (min(asks), asks[min(asks)]) if asks else None

            first_payload_for_symbol = not bool(state.get("initialized"))
            if snapshot_flag or first_payload_for_symbol:
                bids.clear()
                asks.clear()
                bid_timestamps.clear()
                ask_timestamps.clear()

            bid_rows_touched: dict[float, object] = {}
            ask_rows_touched: dict[float, object] = {}

            # Some API versions expose explicit arrays rather than rows.
            if isinstance(raw_bids, list):
                bids.clear()
                bid_timestamps.clear()
                for level in raw_bids:
                    if not isinstance(level, dict):
                        continue
                    level_price = self._decimal(level.get("price"))
                    level_size = self._book_size_lots(
                        level.get("buy_size", level.get("buySize", level.get("bid_size", level.get("bidSize", level.get("size", level.get("quantity", level.get("volume")))))))
                    )
                    if level_price > 0 and level_size is not None and level_size > 0:
                        bids[level_price] = level_size
                        level_timestamp = level.get("timestamp") or book.get("timestamp") or envelope.get("timestamp")
                        if level_timestamp is not None and level_timestamp != "":
                            bid_timestamps[level_price] = level_timestamp
                        bid_rows_touched[level_price] = level_timestamp
            if isinstance(raw_asks, list):
                asks.clear()
                ask_timestamps.clear()
                for level in raw_asks:
                    if not isinstance(level, dict):
                        continue
                    level_price = self._decimal(level.get("price"))
                    level_size = self._book_size_lots(
                        level.get("sell_size", level.get("sellSize", level.get("ask_size", level.get("askSize", level.get("size", level.get("quantity", level.get("volume")))))))
                    )
                    if level_price > 0 and level_size is not None and level_size > 0:
                        asks[level_price] = level_size
                        level_timestamp = level.get("timestamp") or book.get("timestamp") or envelope.get("timestamp")
                        if level_timestamp is not None and level_timestamp != "":
                            ask_timestamps[level_price] = level_timestamp
                        ask_rows_touched[level_price] = level_timestamp

            for row in raw_rows:
                if not isinstance(row, dict):
                    continue
                level_price = self._decimal(row.get("price"))
                if level_price <= 0:
                    continue
                action = str(row.get("action", "")).strip().upper()
                side = str(row.get("side", row.get("book_side", ""))).strip().upper()

                # Finam's current JSON WebSocket representation uses camelCase
                # (`buySize` / `sellSize`) for protobuf oneof fields, while REST
                # and some gateways use snake_case. Decimal values may be {value: ...}.
                bid_keys = ("buy_size", "buySize", "bid_size", "bidSize")
                ask_keys = ("sell_size", "sellSize", "ask_size", "askSize")
                has_bid_size = any(key in row and row.get(key) not in (None, "") for key in bid_keys)
                has_ask_size = any(key in row and row.get(key) not in (None, "") for key in ask_keys)
                is_remove = any(token in action for token in ("REMOVE", "DELETE", "CANCEL"))
                row_timestamp = row.get("timestamp") or book.get("timestamp") or envelope.get("timestamp")

                if has_bid_size:
                    bid_rows_touched[level_price] = row_timestamp
                    raw_size = next(row[key] for key in bid_keys if key in row and row.get(key) not in (None, ""))
                    level_size = self._book_size_lots(raw_size)
                    if level_size is None:
                        continue
                    if is_remove or level_size == 0:
                        bids.pop(level_price, None)
                        bid_timestamps.pop(level_price, None)
                    else:
                        bids[level_price] = level_size
                        if row_timestamp:
                            bid_timestamps[level_price] = row_timestamp
                elif ("BID" in side or "BUY" in side) and is_remove:
                    bid_rows_touched[level_price] = row_timestamp
                    bids.pop(level_price, None)
                    bid_timestamps.pop(level_price, None)

                if has_ask_size:
                    ask_rows_touched[level_price] = row_timestamp
                    raw_size = next(row[key] for key in ask_keys if key in row and row.get(key) not in (None, ""))
                    level_size = self._book_size_lots(raw_size)
                    if level_size is None:
                        continue
                    if is_remove or level_size == 0:
                        asks.pop(level_price, None)
                        ask_timestamps.pop(level_price, None)
                    else:
                        asks[level_price] = level_size
                        if row_timestamp:
                            ask_timestamps[level_price] = row_timestamp
                elif ("ASK" in side or "SELL" in side or "OFFER" in side) and is_remove:
                    ask_rows_touched[level_price] = row_timestamp
                    asks.pop(level_price, None)
                    ask_timestamps.pop(level_price, None)

            # Initial delta payloads may contain only one side. Retain state until
            # both sides are actually known; never fabricate the missing side.
            state["initialized"] = bool(state.get("initialized") or raw_rows or isinstance(raw_bids, list) or isinstance(raw_asks, list))
            best_bid = max(bids) if bids else 0.0
            best_ask = min(asks) if asks else 0.0
            current_bid = (float(best_bid), float(bids[best_bid])) if best_bid > 0 else None
            current_ask = (float(best_ask), float(asks[best_ask])) if best_ask > 0 else None
            # The WebSocket envelope timestamp is the message/event clock. The
            # per-level timestamp is only the last update time of that price
            # level and can legitimately remain unchanged across deeper deltas.
            # The envelope timestamp is the only reliable event clock for this
            # WebSocket DATA message. book.timestamp / row.timestamp can describe
            # an individual level's last change and may remain old during a fresh
            # deeper-level delta. When the envelope clock is absent, use the
            # receive monotonic captured at socket ingress instead of promoting a
            # stale per-level timestamp to message freshness.
            level_fallback_timestamp = book.get("timestamp") or message_timestamp
            fallback_timestamp = level_fallback_timestamp
            if fallback_timestamp is None or fallback_timestamp == "":
                fallback_timestamp = datetime.now(timezone.utc).isoformat()

            if empty_snapshot:
                # An explicit empty snapshot clears both sides and invalidates the
                # executable BBO. Never let the previous top-of-book survive a
                # server-confirmed empty book (commonly sent after market close).
                state["initialized"] = True
                state["published_bid"] = None
                state["published_ask"] = None
                state["published_bid_timestamp"] = ""
                state["published_ask_timestamp"] = ""
                state["bid_bbo_timestamp"] = fallback_timestamp
                state["ask_bbo_timestamp"] = fallback_timestamp
                updates.append({
                    "event_type": "ORDER_BOOK",
                    "ticker": ticker,
                    "symbol": symbol.strip().upper(),
                    "bid": 0.0,
                    "ask": 0.0,
                    "bid_size": 0.0,
                    "ask_size": 0.0,
                    "bid_present": True,
                    "ask_present": True,
                    "bid_size_present": True,
                    "ask_size_present": True,
                    "bid_timestamp": fallback_timestamp,
                    "ask_timestamp": fallback_timestamp,
                    "bid_levels": [],
                    "ask_levels": [],
                    "bid_levels_present": True,
                    "ask_levels_present": True,
                    "order_book_timestamp": message_timestamp,
                    "received_monotonic": received_monotonic,
                    "timestamp_source": "ENVELOPE" if message_timestamp not in (None, "") else "RECEIVE_FALLBACK",
                    "previous_bid": previous_bid[0] if previous_bid else None,
                    "previous_ask": previous_ask[0] if previous_ask else None,
                    "bid_side_touched": True,
                    "ask_side_touched": True,
                    "book_valid": False,
                    "book_reason": "EMPTY_SNAPSHOT",
                })
                continue

            # Remember when the current best level became the BBO (including when
            # deletion of a better level exposed an older resting level). This is
            # kept separately from per-price timestamps because BBO status itself
            # changed at the time of the deletion.
            bid_changed_in_book = current_bid != previous_bid
            ask_changed_in_book = current_ask != previous_ask
            best_bid_touched = best_bid > 0 and best_bid in bid_rows_touched
            best_ask_touched = best_ask > 0 and best_ask in ask_rows_touched
            if bid_changed_in_book or best_bid_touched or isinstance(raw_bids, list):
                bid_event_timestamp = list(bid_rows_touched.values())[-1] if bid_rows_touched else fallback_timestamp
                state["bid_bbo_timestamp"] = (
                    (bid_rows_touched.get(best_bid) or bid_event_timestamp or fallback_timestamp)
                    if best_bid > 0 else bid_event_timestamp or fallback_timestamp
                )
            elif not state.get("bid_bbo_timestamp") and best_bid > 0:
                state["bid_bbo_timestamp"] = bid_timestamps.get(best_bid) or fallback_timestamp
            if ask_changed_in_book or best_ask_touched or isinstance(raw_asks, list):
                ask_event_timestamp = list(ask_rows_touched.values())[-1] if ask_rows_touched else fallback_timestamp
                state["ask_bbo_timestamp"] = (
                    (ask_rows_touched.get(best_ask) or ask_event_timestamp or fallback_timestamp)
                    if best_ask > 0 else ask_event_timestamp or fallback_timestamp
                )
            elif not state.get("ask_bbo_timestamp") and best_ask > 0:
                state["ask_bbo_timestamp"] = ask_timestamps.get(best_ask) or fallback_timestamp

            # A crossed intermediate state is not executable. Publish an explicit
            # invalidation immediately, but do not advance the last-published
            # snapshot. The next coherent update will then publish all sides that
            # changed during the crossed interval.
            if best_bid > 0 and best_ask > 0 and best_ask < best_bid:
                crossed_started = state_key not in self._crossed_bbo_since
                crossed_since = self._crossed_bbo_since.setdefault(state_key, received_monotonic)
                crossed_duration = max(0.0, received_monotonic - crossed_since)
                bid_levels = [[float(px), float(sz)] for px, sz in sorted(bids.items(), reverse=True)]
                ask_levels = [[float(px), float(sz)] for px, sz in sorted(asks.items())]
                updates.append({
                    "event_type": "ORDER_BOOK",
                    "ticker": ticker,
                    "symbol": symbol.strip().upper(),
                    "bid": current_bid[0] if current_bid else 0.0,
                    "ask": current_ask[0] if current_ask else 0.0,
                    "bid_size": current_bid[1] if current_bid else 0.0,
                    "ask_size": current_ask[1] if current_ask else 0.0,
                    "bid_present": True,
                    "ask_present": True,
                    "bid_size_present": True,
                    "ask_size_present": True,
                    "bid_timestamp": fallback_timestamp,
                    "ask_timestamp": fallback_timestamp,
                    "bid_levels": bid_levels,
                    "ask_levels": ask_levels,
                    "bid_levels_present": True,
                    "ask_levels_present": True,
                    "order_book_timestamp": message_timestamp,
                    "received_monotonic": received_monotonic,
                    "timestamp_source": "ENVELOPE" if message_timestamp not in (None, "") else "RECEIVE_FALLBACK",
                    "previous_bid": previous_bid[0] if previous_bid else None,
                    "previous_ask": previous_ask[0] if previous_ask else None,
                    "bid_changed_in_book": bid_changed_in_book,
                    "ask_changed_in_book": ask_changed_in_book,
                    "bid_side_touched": bool(bid_rows_touched),
                    "ask_side_touched": bool(ask_rows_touched),
                    "bid_best_level_touched": best_bid_touched,
                    "ask_best_level_touched": best_ask_touched,
                    "bid_touched_levels": sorted(bid_rows_touched.keys(), reverse=True)[:3],
                    "ask_touched_levels": sorted(ask_rows_touched.keys())[:3],
                    "book_valid": False,
                    "book_reason": "CROSSED_BBO",
                    # Keep a bounded, sanitized sample of the actual provider
                    # level representation. This distinguishes a crossed wire
                    # snapshot from a reconstruction/side-mapping defect without
                    # ever admitting the invalid BBO into PAPER.
                    "provider_payload_shape": (
                        "ROWS" if isinstance(raw_rows_obj, list)
                        else "BIDS_ASKS"
                        if isinstance(raw_bids, list) or isinstance(raw_asks, list)
                        else "EMPTY"
                    ),
                    "provider_rows_sample": _provider_book_level_sample(raw_rows),
                    "provider_bids_sample": _provider_book_level_sample(raw_bids),
                    "provider_asks_sample": _provider_book_level_sample(raw_asks),
                    "crossed_started": crossed_started,
                    "crossed_duration_sec": round(crossed_duration, 3),
                })
                continue

            published_bid = state.get("published_bid")
            published_ask = state.get("published_ask")
            published_bid_timestamp = state.get("published_bid_timestamp")
            published_ask_timestamp = state.get("published_ask_timestamp")
            bid_timestamp = state.get("bid_bbo_timestamp") or fallback_timestamp
            ask_timestamp = state.get("ask_bbo_timestamp") or fallback_timestamp

            # Compare against the last state delivered to the screener, not the
            # previous internal delta. This preserves pending changes across a
            # temporarily crossed BBO. Same-price/size best-level updates still
            # refresh that side's timestamp independently.
            bid_present = bool(
                current_bid != published_bid
                or (best_bid > 0 and bid_timestamp != published_bid_timestamp)
                or isinstance(raw_bids, list)
            )
            ask_present = bool(
                current_ask != published_ask
                or (best_ask > 0 and ask_timestamp != published_ask_timestamp)
                or isinstance(raw_asks, list)
            )
            # Do not drop a valid delta merely because it did not alter the
            # best level. The screener uses this event as proof that the ticker's
            # maintained order-book state is still being updated.

            if bid_present:
                state["published_bid"] = current_bid
                state["published_bid_timestamp"] = bid_timestamp
            if ask_present:
                state["published_ask"] = current_ask
                state["published_ask_timestamp"] = ask_timestamp
            crossed_since = self._crossed_bbo_since.get(state_key)
            coherent_bbo = bool(
                current_bid and current_ask and current_ask[0] >= current_bid[0]
            )
            crossed_recovered_after = (
                max(0.0, received_monotonic - crossed_since)
                if crossed_since is not None and coherent_bbo else None
            )
            if crossed_recovered_after is not None:
                self._crossed_bbo_since.pop(state_key, None)
            # Retain current full depth for diagnostics and later execution-model
            # calibration. The quantity unit must be verified before using it to
            # simulate multi-level fills.
            bid_levels = [[float(px), float(sz)] for px, sz in sorted(bids.items(), reverse=True)]
            ask_levels = [[float(px), float(sz)] for px, sz in sorted(asks.items())]
            updates.append({
                "event_type": "ORDER_BOOK",
                "ticker": ticker,
                "symbol": symbol.strip().upper(),
                "bid": current_bid[0] if current_bid else 0.0,
                "ask": current_ask[0] if current_ask else 0.0,
                "bid_size": current_bid[1] if current_bid else 0.0,
                "ask_size": current_ask[1] if current_ask else 0.0,
                "bid_present": bid_present,
                "ask_present": ask_present,
                "bid_size_present": bid_present,
                "ask_size_present": ask_present,
                "bid_timestamp": bid_timestamp or fallback_timestamp,
                "ask_timestamp": ask_timestamp or fallback_timestamp,
                "bid_levels": bid_levels,
                "ask_levels": ask_levels,
                # These arrays are the parser's full reconstructed depth, so
                # refresh them on every heartbeat as well as a best-level move.
                "bid_levels_present": True,
                "ask_levels_present": True,
                "order_book_timestamp": message_timestamp,
                "received_monotonic": received_monotonic,
                "timestamp_source": "ENVELOPE" if message_timestamp not in (None, "") else "RECEIVE_FALLBACK",
                "book_valid": bool(current_bid and current_ask and current_ask[0] >= current_bid[0]),
                "book_reason": (
                    "OK" if current_bid and current_ask and current_ask[0] >= current_bid[0]
                    else "MISSING_BBO_SIDE"
                ),
                "crossed_recovered": crossed_recovered_after is not None,
                "crossed_recovered_after_sec": (
                    round(crossed_recovered_after, 3)
                    if crossed_recovered_after is not None else None
                ),
            })
        received_at_utc = envelope.get("_received_at_utc")
        if received_at_utc not in (None, ""):
            for update in updates:
                update["received_at_utc"] = received_at_utc
        return updates

