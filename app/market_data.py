"""Futures-only Finam market-data transport and bounded event consumer."""
from __future__ import annotations
import asyncio
import inspect
import json
import logging
import ssl as ssl_module
from math import isfinite
import time
from datetime import datetime, timezone
from typing import Any, Callable, Iterable
import certifi
import websockets
from exchange.finam_stream_utils import (
    _coalesce_queued_market_event, _order_book_state_key_for_symbol,
    _websocket_keepalive_settings,
)

logger = logging.getLogger("Piluitus.FuturesMarketData")


RECONNECT_STABLE_CONNECTION_SEC = 30.0
RECONNECT_MAX_BACKOFF_SEC = 30.0


def _connection_duration_sec(
    connection_started_at: float | None,
    disconnected_at: float,
) -> float | None:
    """Measure only the established socket lifetime, excluding retry sleep."""
    if connection_started_at is None:
        return None
    try:
        started = float(connection_started_at)
        ended = float(disconnected_at)
    except (TypeError, ValueError, OverflowError):
        return None
    if not isfinite(started) or not isfinite(ended):
        return None
    return max(0.0, ended - started)


def _next_reconnect_backoff_sec(
    current_backoff_sec: float,
    connection_duration_sec: float | None,
    *,
    stable_connection_sec: float = RECONNECT_STABLE_CONNECTION_SEC,
    max_backoff_sec: float = RECONNECT_MAX_BACKOFF_SEC,
) -> float:
    """Reset only after a stable session; otherwise grow delay exponentially."""
    if connection_duration_sec is not None and connection_duration_sec >= stable_connection_sec:
        return 1.0
    return min(max(float(current_backoff_sec) * 2.0, 1.0), float(max_backoff_sec))


def validate_finam_symbols(symbols: Iterable[str]) -> tuple[str, ...]:
    """Accept only unique, explicit SYMBOL@MIC identifiers."""
    result: list[str] = []
    seen: set[str] = set()
    for raw in symbols:
        symbol = str(raw or "").strip().upper()
        if symbol.count("@") != 1:
            raise ValueError(f"Exact Finam SYMBOL@MIC is required: {raw!r}")
        ticker, mic = symbol.split("@", 1)
        if not ticker or not mic or any(ch.isspace() for ch in symbol):
            raise ValueError(f"Invalid Finam instrument identifier: {raw!r}")
        if symbol not in seen:
            result.append(symbol)
            seen.add(symbol)
    if not result:
        raise ValueError("No Futures contracts selected for market data")
    return tuple(result)


class FinamWebSocketHandshakeRejected(RuntimeError):
    """Finam explicitly rejected the WebSocket handshake."""


class MarketDataQueueSaturated(RuntimeError):
    """The bounded feed queue stayed full beyond its safe enqueue deadline."""


class FuturesMarketDataManager:
    """Owns one reconnecting Finam WS task and one bounded research consumer."""

    def __init__(
        self, broker: Any, on_event: Callable[[dict[str, Any]], Any], *,
        on_disconnect: Callable[[], Any] | None = None, queue_capacity: int = 5000,
        max_book_age_sec: float = 1.5, max_trade_age_sec: float = 3.0,
        max_queue_depth_for_ready: int = 100,
        queue_put_timeout_sec: float = 1.0,
    ):
        def positive_integer(value: Any, name: str) -> int:
            if isinstance(value, bool):
                raise ValueError(f"{name} must be a positive integer")
            try:
                parsed = float(value)
            except (TypeError, ValueError, OverflowError):
                raise ValueError(f"{name} must be a positive integer") from None
            if not isfinite(parsed) or parsed <= 0 or not parsed.is_integer():
                raise ValueError(f"{name} must be a positive integer")
            return int(parsed)

        def positive_seconds(value: Any, name: str) -> float:
            if isinstance(value, bool):
                raise ValueError(f"{name} must be finite and positive")
            try:
                parsed = float(value)
            except (TypeError, ValueError, OverflowError):
                raise ValueError(f"{name} must be finite and positive") from None
            if not isfinite(parsed) or parsed <= 0:
                raise ValueError(f"{name} must be finite and positive")
            return parsed

        capacity = positive_integer(queue_capacity, "queue_capacity")
        self.broker = broker
        # Use the same public CA bundle as HTTPX; never disable hostname or
        # certificate validation for the Finam WebSocket transport.
        self._ssl_context = ssl_module.create_default_context(cafile=certifi.where())
        self.on_event = on_event
        self.on_disconnect = on_disconnect
        ready_depth = positive_integer(max_queue_depth_for_ready, "max_queue_depth_for_ready")
        if ready_depth > capacity:
            raise ValueError("max_queue_depth_for_ready cannot exceed queue_capacity")
        self.queue: asyncio.Queue = asyncio.Queue(maxsize=capacity)
        self.max_book_age_sec = positive_seconds(max_book_age_sec, "max_book_age_sec")
        self.max_trade_age_sec = positive_seconds(max_trade_age_sec, "max_trade_age_sec")
        self.max_queue_depth_for_ready = ready_depth
        self.queue_put_timeout_sec = positive_seconds(
            queue_put_timeout_sec, "queue_put_timeout_sec"
        )
        self._last_event_monotonic: dict[str, float | None] = {
            "order_book": None, "trades": None,
        }
        self._last_processed_lag_sec: float | None = None
        self._symbol_event_monotonic: dict[str, dict[str, float | None]] = {}
        self._symbol_processed_counts: dict[str, dict[str, int]] = {}
        self._provider_timestamp_diagnostics: dict[str, dict[str, Any]] = {}
        self._consumer_queue_lag: dict[str, dict[str, dict[str, Any]]] = {}
        self._consumer_processing_time: dict[str, dict[str, dict[str, Any]]] = {}
        self._symbol_receive_sequence: dict[str, int] = {}
        self.symbols: tuple[str, ...] = ()
        self._stop = asyncio.Event()
        self._stream_task: asyncio.Task | None = None
        self._consumer_task: asyncio.Task | None = None
        self._status = "NOT_STARTED"
        self._error: str | None = None
        self._connection_attempts = 0
        self._connection_started_monotonic: float | None = None
        self._connected_duration_total_sec = 0.0
        self._last_disconnect_monotonic: float | None = None
        self._counts = {
            "order_book": 0, "trades": 0, "rejected": 0,
            "malformed_json": 0, "malformed_envelope": 0,
            "unsupported_subscription": 0, "invalid_event_type": 0,
            "coalesced": 0, "stale_dropped": 0, "session_dropped": 0,
            "unconfigured_symbol": 0, "queue_saturated": 0,
            "enqueued_order_book": 0, "enqueued_trades": 0,
            "processed_order_book": 0, "processed_trades": 0,
            "stale_order_book_dropped": 0, "stale_trades_dropped": 0,
            "session_order_book_dropped": 0, "session_trades_dropped": 0,
            "processing_rejected_order_book": 0, "processing_rejected_trades": 0,
            "processing_errors_order_book": 0, "processing_errors_trades": 0,
            "queue_saturated_order_book": 0, "queue_saturated_trades": 0,
            "provider_timestamp_age_le_3s": 0,
            "provider_timestamp_age_3_30s": 0,
            "provider_timestamp_age_gt_30s": 0,
            "provider_timestamp_future": 0,
            "provider_timestamp_missing": 0,
            "provider_timestamp_unclassified": 0,
            "provider_timestamp_timezone_missing": 0,
            "provider_timestamp_receive_time_missing": 0,
            "provider_timestamp_receive_timezone_missing": 0,
            "provider_timestamp_unparseable": 0,
            "provider_timestamp_source_trade_timestamp": 0,
            "provider_timestamp_source_trade_timestamp_camel": 0,
            "provider_timestamp_source_trade_time": 0,
            "provider_timestamp_source_envelope_timestamp": 0,
            "provider_timestamp_source_missing": 0,
            "provider_timestamp_source_unknown": 0,
        }
        self._queue_high_watermark = 0
        self._last_queue_saturation_monotonic: float | None = None
        self._connected = False
        self._disconnect_callback_active = False
        self._disconnect_invalidated = False
        self._stream_generation = 0
        self._subscription_expected: dict[str, set[str]] = {}
        self._subscription_requested: dict[str, set[str]] = {}
        self._subscription_generation: int | None = None
        self._order_book_resync_count = 0
        self._order_book_resync_last: dict[str, Any] | None = None
        self._order_book_resync_base_cooldown_sec = 10.0
        self._order_book_resync_max_cooldown_sec = 120.0
        self._order_book_resync_attempts: dict[str, int] = {}

    async def start(self, symbols: Iterable[str]) -> dict[str, Any]:
        if self._stream_task and not self._stream_task.done():
            return self.status()
        # A terminal stream task can leave its consumer waiting on an empty
        # queue. Retire that previous session before replacing task handles.
        previous_stream = self._stream_task
        previous_consumer = self._consumer_task
        for task in (previous_stream, previous_consumer):
            if task is not None and not task.done():
                task.cancel()
        await self._await_retired_tasks(
            (previous_stream, previous_consumer), context="restart"
        )
        self._stream_task = self._consumer_task = None
        self.symbols = validate_finam_symbols(symbols)
        if not str(getattr(self.broker, "jwt_token", "") or "").strip():
            raise RuntimeError("Finam JWT is not available")
        self._stop = asyncio.Event()
        self._stream_generation += 1
        self._symbol_receive_sequence.clear()
        self._disconnect_invalidated = False
        self._drain_queue()
        self._error = None
        self._connection_attempts = 0
        self._connection_started_monotonic = None
        self._connected_duration_total_sec = 0.0
        self._last_disconnect_monotonic = None
        self._counts = {
            "order_book": 0, "trades": 0, "rejected": 0,
            "malformed_json": 0, "malformed_envelope": 0,
            "unsupported_subscription": 0, "invalid_event_type": 0,
            "coalesced": 0, "stale_dropped": 0, "session_dropped": 0,
            "unconfigured_symbol": 0, "queue_saturated": 0,
            "enqueued_order_book": 0, "enqueued_trades": 0,
            "processed_order_book": 0, "processed_trades": 0,
            "stale_order_book_dropped": 0, "stale_trades_dropped": 0,
            "session_order_book_dropped": 0, "session_trades_dropped": 0,
            "processing_rejected_order_book": 0, "processing_rejected_trades": 0,
            "processing_errors_order_book": 0, "processing_errors_trades": 0,
            "queue_saturated_order_book": 0, "queue_saturated_trades": 0,
            "provider_timestamp_age_le_3s": 0,
            "provider_timestamp_age_3_30s": 0,
            "provider_timestamp_age_gt_30s": 0,
            "provider_timestamp_future": 0,
            "provider_timestamp_missing": 0,
            "provider_timestamp_unclassified": 0,
            "provider_timestamp_timezone_missing": 0,
            "provider_timestamp_receive_time_missing": 0,
            "provider_timestamp_receive_timezone_missing": 0,
            "provider_timestamp_unparseable": 0,
            "provider_timestamp_source_trade_timestamp": 0,
            "provider_timestamp_source_trade_timestamp_camel": 0,
            "provider_timestamp_source_trade_time": 0,
            "provider_timestamp_source_envelope_timestamp": 0,
            "provider_timestamp_source_missing": 0,
            "provider_timestamp_source_unknown": 0,
        }
        self._queue_high_watermark = 0
        self._last_queue_saturation_monotonic = None
        self._last_event_monotonic = {"order_book": None, "trades": None}
        self._last_processed_lag_sec = None
        self._symbol_event_monotonic = {
            symbol: {"order_book": None, "trades": None}
            for symbol in self.symbols
        }
        self._symbol_processed_counts = {
            symbol: {"order_book": 0, "trades": 0}
            for symbol in self.symbols
        }
        self._provider_timestamp_diagnostics = {symbol: {} for symbol in self.symbols}
        # A new explicit start is a new diagnostic session. Do not mix samples
        # or throughput windows from a previous stream lifecycle.
        self._consumer_queue_lag = {}
        self._consumer_processing_time = {}
        self._status = "STARTING"
        self._consumer_task = asyncio.create_task(self._consume(), name="futures-market-consumer")
        self._stream_task = asyncio.create_task(self._run_stream(), name="futures-market-stream")
        return self.status()

    @staticmethod
    async def _await_retired_tasks(
        tasks: Iterable[asyncio.Task | None], *, context: str
    ) -> None:
        """Await every retired worker even when another worker exits with an error."""
        active = tuple(task for task in tasks if task is not None)
        if not active:
            return
        results = await asyncio.gather(*active, return_exceptions=True)
        for result in results:
            if isinstance(result, Exception):
                logger.error(
                    "[FUTURES WS] worker failed during %s cleanup (%s)",
                    context, type(result).__name__, exc_info=(
                        type(result), result, result.__traceback__
                    ),
                )

    def _reset_subscription_diagnostics(self) -> None:
        """Start a clean request ledger for the current stream generation."""
        subscription_types = ("ORDER_BOOK", "INSTRUMENT_TRADES")
        self._subscription_expected = {
            kind: set(self.symbols) for kind in subscription_types
        }
        self._subscription_requested = {
            kind: set() for kind in subscription_types
        }
        self._subscription_generation = self._stream_generation
    async def _resubscribe_invalidated_order_books(
        self, ws: Any, *, now_monotonic: float | None = None
    ) -> int:
        """Restart exact active book subscriptions after a rejected delta chain."""
        pending = getattr(self.broker, "_order_book_stream_resync_requested", None)
        if not isinstance(pending, set):
            return 0
        now = time.monotonic() if now_monotonic is None else float(now_monotonic)
        snapshot_required = getattr(self.broker, "_order_book_snapshot_required", None)
        book_state = getattr(self.broker, "_order_book_state", None)
        last_resync = getattr(self.broker, "_crossed_bbo_resubscribe_at", None)
        if not isinstance(snapshot_required, set) or not isinstance(book_state, dict):
            raise RuntimeError("FINAM_ORDER_BOOK_RECOVERY_STATE_UNAVAILABLE")
        if not isinstance(last_resync, dict):
            last_resync = {}
            self.broker._crossed_bbo_resubscribe_at = last_resync
        attempts = self._order_book_resync_attempts
        # A provider snapshot is the only success signal; clear backoff only
        # after the parser removes the key from snapshot_required.
        for recovered_key in tuple(attempts):
            if recovered_key not in snapshot_required:
                attempts.pop(recovered_key, None)
                last_resync.pop(recovered_key, None)

        completed = 0
        for state_key in sorted(tuple(pending)):
            matching_symbols = [
                symbol for symbol in self.symbols
                if _order_book_state_key_for_symbol(symbol) == state_key
            ]
            if len(matching_symbols) != 1:
                continue
            symbol = matching_symbols[0]
            attempt = int(attempts.get(state_key, 0)) + 1
            cooldown = min(
                self._order_book_resync_base_cooldown_sec * (2 ** min(attempt - 1, 10)),
                self._order_book_resync_max_cooldown_sec,
            )
            last_at = float(last_resync.get(state_key, 0.0) or 0.0)
            if now - last_at < cooldown:
                continue

            await ws.send(json.dumps({
                "action": "UNSUBSCRIBE", "type": "ORDER_BOOK",
                "data": {"symbol": symbol}, "token": self.broker.jwt_token,
            }, ensure_ascii=False))
            await asyncio.sleep(0.025)
            await ws.send(json.dumps({
                "action": "SUBSCRIBE", "type": "ORDER_BOOK",
                "data": {"symbol": symbol}, "token": self.broker.jwt_token,
            }, ensure_ascii=False))

            # A successful client send is not a broker ACK. The parser remains
            # gated until the new full provider snapshot actually arrives.
            snapshot_required.add(state_key)
            book_state.pop(state_key, None)
            last_resync[state_key] = now
            attempts[state_key] = attempt
            pending.discard(state_key)
            self._order_book_resync_count += 1
            self._order_book_resync_last = {
                "symbol": symbol,
                "state_key": state_key,
                "requested_at_monotonic": now,
                "attempt": attempt,
                "cooldown_sec": cooldown,
                "snapshot_required": True,
                "broker_acknowledged": False,
            }
            completed += 1
            logger.warning(
                "[FUTURES WS] ORDER_BOOK resubscribed for %s; waiting for full snapshot",
                symbol,
            )
        return completed

    async def _subscribe(self, ws: Any) -> None:
        # Track successful client-side sends only; this is not a broker ACK.
        self._reset_subscription_diagnostics()
        subscription_types = ("ORDER_BOOK", "INSTRUMENT_TRADES")
        for subscription_type in subscription_types:
            for symbol in self.symbols:
                await ws.send(json.dumps({
                    "action": "SUBSCRIBE", "type": subscription_type,
                    "data": {"symbol": symbol}, "token": self.broker.jwt_token,
                }, ensure_ascii=False))
                self._subscription_requested[subscription_type].add(symbol)
                await asyncio.sleep(0.025)
        pending = getattr(self.broker, "_order_book_stream_resync_requested", None)
        if isinstance(pending, set):
            pending.difference_update(
                key for key in (
                    _order_book_state_key_for_symbol(symbol) for symbol in self.symbols
                ) if key
            )

    def _drain_queue(self) -> int:
        """Discard queued events from a prior/ending stream generation."""
        dropped = 0
        while True:
            try:
                queued_event = self.queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            else:
                if isinstance(queued_event, dict):
                    kind = str(queued_event.get("event_type") or "").upper()
                    feed_key = (
                        "order_book" if kind == "ORDER_BOOK"
                        else "trades" if kind in {"INSTRUMENT_TRADE", "INSTRUMENT_TRADES"}
                        else ""
                    )
                    if feed_key:
                        self._counts[f"session_{feed_key}_dropped"] += 1
                self.queue.task_done()
                dropped += 1
        return dropped

    async def _notify_disconnect(self) -> None:
        # The disconnect transition owns transport health, even when invoked
        # directly by shutdown/recovery code rather than the stream exception path.
        disconnected_at = time.monotonic()
        if self._connection_started_monotonic is not None:
            self._connected_duration_total_sec += max(
                0.0, disconnected_at - self._connection_started_monotonic
            )
            self._connection_started_monotonic = None
            self._last_disconnect_monotonic = disconnected_at
        self._connected = False
        # The exception path and task-finally path both call this method.
        # Invalidate/drain a stream generation only once; a later successful
        # handshake opens the next invalidation window.
        if not self._disconnect_invalidated:
            self._disconnect_invalidated = True
            self._stream_generation += 1
            self._counts["session_dropped"] += self._drain_queue()
            # A reconnect must obtain fresh observations for every contract.
            self._last_event_monotonic = {"order_book": None, "trades": None}
            for symbol, timestamps in self._symbol_event_monotonic.items():
                timestamps["order_book"] = None
                timestamps["trades"] = None
                # Per-symbol accepted counts describe this WebSocket generation,
                # not lifetime totals. Global delivery counters retain history.
                counts = self._symbol_processed_counts.get(symbol)
                if counts is not None:
                    counts["order_book"] = 0
                    counts["trades"] = 0
            # Consumer latency/throughput windows are connection-scoped. Clear
            # them on reconnect so downtime is not included in observed rates.
            self._consumer_queue_lag = {}
            self._consumer_processing_time = {}
        # Notify the runtime once per successfully established WS session.
        # The exception path and task-finally path can both reach this method;
        # repeated cleanup must not disarm PAPER or reset research twice.
        was_active = self._disconnect_callback_active
        self._disconnect_callback_active = False
        if not was_active or self.on_disconnect is None:
            return
        result = self.on_disconnect()
        if inspect.isawaitable(result):
            await result

    def _decode_envelope(self, raw: Any) -> dict[str, Any] | None:
        """Decode one WebSocket frame and account for malformed frame shapes."""
        try:
            envelope = json.loads(raw)
        except (TypeError, UnicodeDecodeError, json.JSONDecodeError):
            self._counts["malformed_json"] += 1
            return None
        if not isinstance(envelope, dict):
            self._counts["malformed_envelope"] += 1
            return None
        return envelope

    def _extract_events_safely(self, extractor: Callable[[dict[str, Any]], Any], envelope: dict[str, Any]) -> list[dict[str, Any]]:
        """Treat malformed broker payloads as rejected messages, not transport failures."""
        try:
            events = extractor(envelope)
        except (AttributeError, KeyError, TypeError, ValueError, OverflowError, UnicodeError) as exc:
            self._counts["rejected"] += 1
            logger.warning("[FUTURES WS] malformed market payload rejected (%s)", type(exc).__name__)
            return []
        if not isinstance(events, (list, tuple)):
            self._counts["rejected"] += 1
            return []
        valid: list[dict[str, Any]] = []
        for event in events:
            if not isinstance(event, dict):
                self._counts["rejected"] += 1
                continue
            valid.append(event)
        return valid

    async def _run_stream(self) -> None:
        backoff = 1.0
        try:
            while not self._stop.is_set():
                connection_started_at: float | None = None
                self._connection_attempts += 1
                try:
                    # Do not present prior-socket sends as current during reconnect.
                    self._reset_subscription_diagnostics()
                    params = inspect.signature(websockets.connect).parameters
                    header_key = "additional_headers" if "additional_headers" in params else (
                        "extra_headers" if "extra_headers" in params else None
                    )
                    if header_key is None:
                        raise RuntimeError("Unsupported websockets header API")
                    ping_interval, ping_timeout = _websocket_keepalive_settings()
                    kwargs = {
                        header_key: {"Authorization": self.broker.jwt_token},
                        "ping_interval": ping_interval, "ping_timeout": ping_timeout,
                        "open_timeout": 10,
                        "ssl": self._ssl_context,
                    }
                    self.broker._order_book_state.clear()
                    snapshot_required = getattr(self.broker, "_order_book_snapshot_required", None)
                    if isinstance(snapshot_required, set):
                        snapshot_required.clear()
                        snapshot_required.update(
                            key for key in (
                                _order_book_state_key_for_symbol(symbol)
                                for symbol in self.symbols
                            ) if key
                        )
                    crossed_episodes = getattr(self.broker, "_crossed_bbo_since", None)
                    if isinstance(crossed_episodes, dict):
                        crossed_episodes.clear()
                    async with websockets.connect(self.broker.ws_endpoint, **kwargs) as ws:
                        deadline = asyncio.get_running_loop().time() + 10.0
                        while True:
                            remaining = deadline - asyncio.get_running_loop().time()
                            if remaining <= 0:
                                raise TimeoutError("Finam Futures handshake timeout")
                            raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
                            envelope = self._decode_envelope(raw)
                            if envelope is None:
                                continue
                            kind = str(envelope.get("type") or "").upper()
                            if kind == "ERROR":
                                raise FinamWebSocketHandshakeRejected(
                                    "Finam rejected WebSocket handshake"
                                )
                            if kind == "EVENT":
                                info = envelope.get("event_info") or {}
                                event_name = str(info.get("event") or "").upper() if isinstance(info, dict) else ""
                                if event_name == "HANDSHAKE_SUCCESS":
                                    break
                                if event_name == "CONNECTION_CLOSED":
                                    raise RuntimeError("Finam closed WebSocket during handshake")
                        await self._subscribe(ws)
                        self._connected = True
                        self._disconnect_invalidated = False
                        self._disconnect_callback_active = True
                        # A recovered handshake clears the previous session's
                        # transport error; counters retain the incident history.
                        self._error = None
                        self._status = "RUNNING"
                        connection_started_at = time.monotonic()
                        self._connection_started_monotonic = connection_started_at
                        logger.info("[FUTURES WS] active symbols=%d", len(self.symbols))
                        while not self._stop.is_set():
                            await self._resubscribe_invalidated_order_books(ws)
                            try:
                                raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                            except asyncio.TimeoutError:
                                continue
                            # Timestamp the frame immediately after recv(), before
                            # JSON decoding, parsing, or queueing. This is the only
                            # trustworthy receive-time evidence for unit reconciliation.
                            received_monotonic = time.monotonic()
                            received_at_utc = datetime.now(timezone.utc).isoformat(
                                timespec="milliseconds"
                            ).replace("+00:00", "Z")
                            envelope = self._decode_envelope(raw)
                            if envelope is None or str(envelope.get("type") or "").upper() != "DATA":
                                continue
                            envelope["_received_monotonic"] = received_monotonic
                            envelope["_received_at_utc"] = received_at_utc
                            subscription = str(envelope.get("subscription_type") or "").upper()
                            if subscription in {"ORDER_BOOK", "ORDERBOOK"}:
                                events = self._extract_events_safely(self.broker._extract_order_book_updates, envelope)
                                received_monotonic = envelope["_received_monotonic"]
                                received_at_utc = envelope["_received_at_utc"]
                                for event in events:
                                    event["source"] = "FINAM_WS_ORDER_BOOK"
                                    event["received_monotonic"] = received_monotonic
                                    event["received_at_utc"] = received_at_utc
                                    await self._enqueue(event, replaceable=True)
                            elif subscription in {"INSTRUMENT_TRADES", "INSTRUMENT_TRADE"}:
                                events = self._extract_events_safely(self.broker._extract_instrument_trades, envelope)
                                received_monotonic = envelope["_received_monotonic"]
                                received_at_utc = envelope["_received_at_utc"]
                                for event in events:
                                    event["source"] = "FINAM_WS_INSTRUMENT_TRADES"
                                    event["received_monotonic"] = received_monotonic
                                    event["received_at_utc"] = received_at_utc
                                    await self._enqueue(event, replaceable=False)
                            else:
                                self._counts["unsupported_subscription"] += 1
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    # Capture the end of the socket session before waiting for
                    # retry backoff. Measuring after the wait falsely turns a
                    # short failed session into a stable connection.
                    connection_duration = _connection_duration_sec(
                        connection_started_at, time.monotonic()
                    )
                    self._connected = False
                    await self._notify_disconnect()
                    if self._stop.is_set():
                        break
                    self._error = (
                        "MARKET_DATA_QUEUE_SATURATED"
                        if isinstance(exc, MarketDataQueueSaturated)
                        else type(exc).__name__
                    )
                    self._status = "RECONNECTING"
                    error_label = self._error or type(exc).__name__
                    if isinstance(exc, ssl_module.SSLCertVerificationError):
                        verify_code = getattr(exc, "verify_code", None)
                        verify_message = str(getattr(exc, "verify_message", "") or exc)
                    else:
                        verify_code = None
                        verify_message = str(exc)
                    error_detail = " ".join(verify_message.split())[:180] or "<no detail>"
                    logger.warning(
                        "[FUTURES WS] disconnected (%s; verify_code=%s; detail=%s); retry in %.1fs",
                        error_label, verify_code, error_detail, backoff,
                    )
                    try:
                        await asyncio.wait_for(self._stop.wait(), timeout=backoff)
                        break
                    except asyncio.TimeoutError:
                        pass
                    previous_backoff = backoff
                    backoff = _next_reconnect_backoff_sec(backoff, connection_duration)
                    if connection_duration is not None and connection_duration >= RECONNECT_STABLE_CONNECTION_SEC:
                        logger.info(
                            "[FUTURES WS] stable session %.1fs; reconnect backoff reset to %.1fs",
                            connection_duration, backoff,
                        )
                    elif backoff != previous_backoff:
                        logger.debug("[FUTURES WS] reconnect backoff increased to %.1fs", backoff)
                    # A transport interruption does not invalidate a JWT.
                    # Refresh only after Finam explicitly rejects the handshake;
                    # this avoids needless session rotation and account-cache churn.
                    if isinstance(exc, FinamWebSocketHandshakeRejected):
                        try:
                            await self.broker.connect()
                        except Exception as auth_exc:
                            self._error = f"AUTH_{type(auth_exc).__name__}"
        finally:
            self._connected = False
            await self._notify_disconnect()
            self._status = "STOPPED" if self._stop.is_set() else "FAILED"

    @staticmethod
    def _event_symbol(event: dict[str, Any]) -> str:
        return str(
            event.get("symbol") or event.get("ticker") or event.get("security_code") or ""
        ).strip().upper()

    async def _enqueue(self, event: dict[str, Any], *, replaceable: bool) -> None:
        if self._stop.is_set():
            self._counts["session_dropped"] += 1
            return
        kind = str(event.get("event_type") or "").strip().upper()
        if kind not in {"ORDER_BOOK", "INSTRUMENT_TRADE", "INSTRUMENT_TRADES"}:
            self._counts["rejected"] += 1
            self._counts["invalid_event_type"] += 1
            return
        symbol = self._event_symbol(event)
        if self.symbols and symbol not in self.symbols:
            self._counts["rejected"] += 1
            self._counts["unconfigured_symbol"] += 1
            return
        # Events from one DATA frame share the same true receive clock. Keep it
        # unchanged for freshness, and carry ordering in a separate per-symbol sequence.
        receive_sequence = self._symbol_receive_sequence.get(symbol, 0) + 1
        self._symbol_receive_sequence[symbol] = receive_sequence
        event["receive_sequence"] = receive_sequence
        event["_stream_generation"] = self._stream_generation
        kind = str(event.get("event_type") or "").upper()
        if kind == "ORDER_BOOK":
            self._counts["order_book"] += 1
            feed_key = "order_book"
        elif kind in {"INSTRUMENT_TRADE", "INSTRUMENT_TRADES"}:
            self._counts["trades"] += 1
            feed_key = "trades"
        else:
            feed_key = ""
        enqueued_key = f"enqueued_{feed_key}"
        try:
            self.queue.put_nowait(event)
            self._counts[enqueued_key] += 1
            self._queue_high_watermark = max(self._queue_high_watermark, self.queue.qsize())
        except asyncio.QueueFull:
            if replaceable and _coalesce_queued_market_event(self.queue, event):
                self._counts["coalesced"] += 1
                self._counts[enqueued_key] += 1
                return
            try:
                await asyncio.wait_for(
                    self.queue.put(event), timeout=self.queue_put_timeout_sec
                )
                self._counts[enqueued_key] += 1
                self._queue_high_watermark = max(self._queue_high_watermark, self.queue.qsize())
            except asyncio.TimeoutError as exc:
                self._counts["queue_saturated"] += 1
                self._counts[f"queue_saturated_{feed_key}"] += 1
                self._last_queue_saturation_monotonic = time.monotonic()
                raise MarketDataQueueSaturated(
                    "MARKET_DATA_QUEUE_SATURATED"
                ) from exc

    def _record_provider_timestamp_counter(self, event: dict[str, Any], counter: str) -> None:
        """Increment global and exact-symbol provider timestamp diagnostics."""
        self._counts[counter] += 1
        symbol = self._event_symbol(event)
        if symbol:
            per_symbol = self._provider_timestamp_diagnostics.setdefault(symbol, {})
            per_symbol[counter] = int(per_symbol.get(counter, 0)) + 1
    def _record_consumer_queue_lag(
        self, symbol: str, feed_key: str, lag_sec: float
    ) -> None:
        """Track bounded per-symbol/per-feed local queue residence time."""
        if (
            not symbol or feed_key not in {"order_book", "trades"}
            or not isfinite(lag_sec) or lag_sec < 0
        ):
            return
        feeds = self._consumer_queue_lag.setdefault(symbol, {})
        diagnostics = feeds.setdefault(feed_key, {})
        now = time.monotonic()
        first_sample = diagnostics.setdefault("_first_sample_monotonic", now)
        samples = int(diagnostics.get("samples", 0)) + 1
        elapsed = max(0.0, now - float(first_sample))
        diagnostics["observed_elapsed_sec"] = round(elapsed, 3)
        diagnostics["throughput_events_per_sec"] = (
            round(samples / elapsed, 3) if elapsed > 0 else None
        )
        previous_max = diagnostics.get("max_sec")
        previous_min = diagnostics.get("min_sec")
        diagnostics["samples"] = samples
        diagnostics["last_sec"] = round(lag_sec, 3)
        diagnostics["max_sec"] = round(
            lag_sec if previous_max is None else max(float(previous_max), lag_sec), 3
        )
        diagnostics["min_sec"] = round(
            lag_sec if previous_min is None else min(float(previous_min), lag_sec), 3
        )
        bucket_names = (
            "le_1ms", "le_5ms", "le_10ms", "le_50ms", "le_100ms", "le_500ms", "gt_500ms"
        )
        bucket_limits = (0.001, 0.005, 0.01, 0.05, 0.1, 0.5)
        buckets = diagnostics.setdefault(
            "latency_buckets", {name: 0 for name in bucket_names}
        )
        bucket_index = next(
            (index for index, limit in enumerate(bucket_limits) if lag_sec <= limit),
            len(bucket_names) - 1,
        )
        buckets[bucket_names[bucket_index]] = int(
            buckets.get(bucket_names[bucket_index], 0)
        ) + 1
        p95_target = max(1, int(samples * 0.95 + 0.999999))
        cumulative = 0
        p95_bucket = bucket_names[-1]
        for name in bucket_names:
            cumulative += int(buckets.get(name, 0))
            if cumulative >= p95_target:
                p95_bucket = name
                break
        p95_upper_bounds = (0.001, 0.005, 0.01, 0.05, 0.1, 0.5, None)
        diagnostics["p95_bucket"] = p95_bucket
        diagnostics["p95_upper_bound_sec"] = p95_upper_bounds[bucket_names.index(p95_bucket)]

    def _record_consumer_queue_depth(
        self, symbol: str, feed_key: str, pending_events: int
    ) -> None:
        """Track bounded queue pressure observed when an event is dequeued."""
        if (
            not symbol or feed_key not in {"order_book", "trades"}
            or isinstance(pending_events, bool)
            or not isinstance(pending_events, int) or pending_events < 0
        ):
            return
        feeds = self._consumer_queue_lag.setdefault(symbol, {})
        diagnostics = feeds.setdefault(feed_key, {})
        samples = int(diagnostics.get("queue_depth_samples", 0)) + 1
        previous_max = diagnostics.get("pending_events_max")
        previous_total = float(diagnostics.get("_pending_events_total", 0.0))
        diagnostics["queue_depth_samples"] = samples
        diagnostics["pending_events_last"] = pending_events
        diagnostics["pending_events_max"] = (
            pending_events if previous_max is None
            else max(int(previous_max), pending_events)
        )
        diagnostics["_pending_events_total"] = previous_total + pending_events
        diagnostics["pending_events_avg"] = round(
            diagnostics["_pending_events_total"] / samples, 3
        )

    def _record_consumer_processing_time(
        self, symbol: str, feed_key: str, duration_sec: float, outcome: str
    ) -> None:
        """Track bounded per-symbol/per-feed callback latency and outcomes."""
        if not symbol or feed_key not in {"order_book", "trades"}:
            return
        if not isfinite(duration_sec) or duration_sec < 0:
            return
        feeds = self._consumer_processing_time.setdefault(symbol, {})
        diagnostics = feeds.setdefault(feed_key, {})
        now = time.monotonic()
        first_sample = diagnostics.setdefault("_first_sample_monotonic", now)
        diagnostics["_last_sample_monotonic"] = now
        # Initialize the outcome schema only for callback-processing metrics.
        for outcome_name in ("processed", "rejected", "error", "cancelled"):
            diagnostics.setdefault(outcome_name, 0)
        samples = int(diagnostics.get("samples", 0)) + 1
        previous_max = diagnostics.get("max_sec")
        previous_min = diagnostics.get("min_sec")
        diagnostics["samples"] = samples
        elapsed = max(0.0, now - float(first_sample))
        diagnostics["observed_elapsed_sec"] = round(elapsed, 3)
        diagnostics["throughput_events_per_sec"] = (
            round(samples / elapsed, 3) if elapsed > 0 else None
        )
        diagnostics["last_sec"] = round(duration_sec, 3)
        diagnostics["max_sec"] = round(
            duration_sec if previous_max is None else max(float(previous_max), duration_sec), 3
        )
        diagnostics["min_sec"] = round(
            duration_sec if previous_min is None else min(float(previous_min), duration_sec), 3
        )
        outcome_key = outcome.lower() if outcome in {
            "PROCESSED", "REJECTED", "ERROR", "CANCELLED"
        } else "error"
        diagnostics[outcome_key] = int(diagnostics.get(outcome_key, 0)) + 1
        bucket_names = (
            "le_1ms", "le_5ms", "le_10ms", "le_50ms", "le_100ms", "le_500ms", "gt_500ms"
        )
        bucket_limits = (0.001, 0.005, 0.01, 0.05, 0.1, 0.5)
        buckets = diagnostics.setdefault(
            "latency_buckets", {name: 0 for name in bucket_names}
        )
        bucket_index = next(
            (index for index, limit in enumerate(bucket_limits) if duration_sec <= limit),
            len(bucket_names) - 1,
        )
        buckets[bucket_names[bucket_index]] = int(
            buckets.get(bucket_names[bucket_index], 0)
        ) + 1
        p95_target = max(1, int(samples * 0.95 + 0.999999))
        cumulative = 0
        p95_bucket = bucket_names[-1]
        for name in bucket_names:
            cumulative += int(buckets.get(name, 0))
            if cumulative >= p95_target:
                p95_bucket = name
                break
        p95_upper_bounds = (0.001, 0.005, 0.01, 0.05, 0.1, 0.5, None)
        diagnostics["p95_bucket"] = p95_bucket
        diagnostics["p95_upper_bound_sec"] = p95_upper_bounds[bucket_names.index(p95_bucket)]

    def _record_provider_timestamp_lag(self, event: dict[str, Any], age_sec: float) -> None:
        """Keep bounded O(1) per-symbol lag extrema and latest observation."""
        symbol = self._event_symbol(event)
        if not symbol:
            return
        diagnostics = self._provider_timestamp_diagnostics.setdefault(symbol, {})
        samples = int(diagnostics.get("timestamp_lag_samples", 0)) + 1
        previous_max = diagnostics.get("timestamp_lag_max_sec")
        previous_min = diagnostics.get("timestamp_lag_min_sec")
        diagnostics["timestamp_lag_samples"] = samples
        diagnostics["timestamp_lag_last_sec"] = round(age_sec, 3)
        diagnostics["timestamp_lag_max_sec"] = round(
            age_sec if previous_max is None else max(float(previous_max), age_sec), 3
        )
        diagnostics["timestamp_lag_min_sec"] = round(
            age_sec if previous_min is None else min(float(previous_min), age_sec), 3
        )

    def _record_provider_timestamp_age(self, event: dict[str, Any]) -> None:
        """Classify exchange-time lag separately from local queue/receive age.

        Only unambiguous ISO-8601 strings and protobuf seconds/nanos mappings are
        interpreted. Numeric values are deliberately not guessed as seconds or
        milliseconds; their provider schema must be established first.
        """
        timestamp_source = str(event.get("timestamp_source") or "UNKNOWN").strip().upper()
        source_counter = {
            "TRADE_TIMESTAMP": "provider_timestamp_source_trade_timestamp",
            "TRADE_TIMESTAMP_CAMEL": "provider_timestamp_source_trade_timestamp_camel",
            "TRADE_TIME": "provider_timestamp_source_trade_time",
            "ENVELOPE_TIMESTAMP": "provider_timestamp_source_envelope_timestamp",
            "MISSING": "provider_timestamp_source_missing",
        }.get(timestamp_source, "provider_timestamp_source_unknown")
        self._record_provider_timestamp_counter(event, source_counter)

        raw_timestamp = event.get("timestamp")
        if raw_timestamp in (None, ""):
            self._record_provider_timestamp_counter(event, "provider_timestamp_missing")
            return
        try:
            if isinstance(raw_timestamp, dict):
                seconds = raw_timestamp.get("seconds")
                nanos = raw_timestamp.get("nanos", 0)
                if seconds is None:
                    raise ValueError("timestamp seconds missing")
                event_time = datetime.fromtimestamp(
                    float(seconds) + float(nanos) / 1_000_000_000,
                    tz=timezone.utc,
                )
            elif isinstance(raw_timestamp, str):
                normalized = raw_timestamp.strip()
                if not normalized or normalized.replace(".", "", 1).replace("-", "", 1).isdigit():
                    self._record_provider_timestamp_counter(event, "provider_timestamp_unclassified")
                    return
                event_time = datetime.fromisoformat(
                    normalized.replace("Z", "+00:00")
                )
                if event_time.tzinfo is None:
                    self._record_provider_timestamp_counter(event, "provider_timestamp_timezone_missing")
                    return
                event_time = event_time.astimezone(timezone.utc)
            else:
                self._record_provider_timestamp_counter(event, "provider_timestamp_unclassified")
                return
            raw_received = event.get("received_at_utc")
            if not isinstance(raw_received, str) or not raw_received.strip():
                self._record_provider_timestamp_counter(event, "provider_timestamp_receive_time_missing")
                return
            received_at = datetime.fromisoformat(
                raw_received.strip().replace("Z", "+00:00")
            )
            if received_at.tzinfo is None:
                self._record_provider_timestamp_counter(event, "provider_timestamp_receive_timezone_missing")
                return
            age_sec = (received_at.astimezone(timezone.utc) - event_time).total_seconds()
            self._record_provider_timestamp_lag(event, age_sec)
            if age_sec < -1.0:
                self._record_provider_timestamp_counter(event, "provider_timestamp_future")
            elif age_sec <= 3.0:
                self._record_provider_timestamp_counter(event, "provider_timestamp_age_le_3s")
            elif age_sec <= 30.0:
                self._record_provider_timestamp_counter(event, "provider_timestamp_age_3_30s")
            else:
                self._record_provider_timestamp_counter(event, "provider_timestamp_age_gt_30s")
        except (OverflowError, OSError, TypeError, ValueError):
            self._record_provider_timestamp_counter(event, "provider_timestamp_unparseable")

    async def _consume(self) -> None:
        try:
            while not self._stop.is_set():
                event = await self.queue.get()
                feed_key = ""
                try:
                    kind = str(event.get("event_type") or "").strip().upper()
                    feed_key = (
                        "order_book" if kind == "ORDER_BOOK"
                        else "trades" if kind in {"INSTRUMENT_TRADE", "INSTRUMENT_TRADES"}
                        else ""
                    )
                    if kind not in {"ORDER_BOOK", "INSTRUMENT_TRADE", "INSTRUMENT_TRADES"}:
                        self._counts["rejected"] += 1
                        self._counts["invalid_event_type"] += 1
                        continue
                    max_age = (
                        self.max_book_age_sec if kind == "ORDER_BOOK"
                        else self.max_trade_age_sec if kind in {"INSTRUMENT_TRADE", "INSTRUMENT_TRADES"}
                        else 0.0
                    )
                    try:
                        received = float(event.get("received_monotonic") or 0.0)
                    except (TypeError, ValueError, OverflowError):
                        received = 0.0
                    generation = event.get("_stream_generation")
                    # Events entering the consumer must carry the generation
                    # assigned by _enqueue. Missing metadata is not evidence
                    # that an internally injected event belongs to this socket.
                    if (
                        isinstance(generation, bool)
                        or not isinstance(generation, int)
                        or generation != self._stream_generation
                    ):
                        self._counts["session_dropped"] += 1
                        if feed_key:
                            self._counts[f"session_{feed_key}_dropped"] += 1
                        continue
                    symbol = self._event_symbol(event)
                    if symbol and feed_key:
                        self._record_consumer_queue_depth(
                            symbol, feed_key, self.queue.qsize()
                        )
                    if kind in {"INSTRUMENT_TRADE", "INSTRUMENT_TRADES"}:
                        self._record_provider_timestamp_age(event)
                    if self.symbols and symbol not in self.symbols:
                        self._counts["rejected"] += 1
                        self._counts["unconfigured_symbol"] += 1
                        if feed_key:
                            self._counts[f"processing_rejected_{feed_key}"] += 1
                        continue
                    now = time.monotonic()
                    age = now - received
                    if isfinite(received) and received > 0 and isfinite(age) and age >= 0:
                        self._record_consumer_queue_lag(symbol, feed_key, age)
                    if (
                        max_age <= 0 or not isfinite(received) or received <= 0
                        or not isfinite(age) or age < 0 or age > max_age
                    ):
                        self._counts["stale_dropped"] += 1
                        if feed_key:
                            self._counts[f"stale_{feed_key}_dropped"] += 1
                        continue
                    self._last_processed_lag_sec = age
                    processing_started = time.monotonic()
                    processing_outcome = "ERROR"
                    try:
                        result = self.on_event(event)
                        if inspect.isawaitable(result):
                            result = await result
                        processing_outcome = "REJECTED" if result is False else "PROCESSED"
                    except asyncio.CancelledError:
                        processing_outcome = "CANCELLED"
                        raise
                    except Exception:
                        processing_outcome = "ERROR"
                        raise
                    finally:
                        # The callback may have awaited across a disconnect.
                        # Do not let an old-generation completion repopulate the
                        # freshly reset connection-scoped diagnostic window.
                        if generation == self._stream_generation:
                            self._record_consumer_processing_time(
                                symbol, feed_key, time.monotonic() - processing_started,
                                processing_outcome,
                            )
                    if result is False:
                        self._counts["rejected"] += 1
                        if feed_key:
                            self._counts[f"processing_rejected_{feed_key}"] += 1
                        continue
                    if feed_key:
                        self._counts[f"processed_{feed_key}"] += 1
                        self._last_event_monotonic[feed_key] = now
                        symbol_health = self._symbol_event_monotonic.get(symbol)
                        if symbol_health is not None:
                            symbol_health[feed_key] = now
                        symbol_counts = self._symbol_processed_counts.setdefault(
                            symbol, {"order_book": 0, "trades": 0}
                        )
                        symbol_counts[feed_key] = int(symbol_counts.get(feed_key, 0)) + 1
                except Exception as exc:
                    self._counts["rejected"] += 1
                    if feed_key:
                        self._counts[f"processing_errors_{feed_key}"] += 1
                    logger.exception("[FUTURES RESEARCH] event rejected (%s)", type(exc).__name__)
                finally:
                    self.queue.task_done()
        except asyncio.CancelledError:
            raise

    async def stop(self) -> dict[str, Any]:
        self._stop.set()
        tasks = (self._stream_task, self._consumer_task)
        for task in tasks:
            if task is not None and not task.done():
                task.cancel()
        await self._await_retired_tasks(tasks, context="stop")
        self._stream_task = self._consumer_task = None
        # The consumer may have been cancelled with accepted events still queued.
        # Retire them here so queue.join() and the next session start cleanly.
        self._counts["session_dropped"] += self._drain_queue()
        self._connected = False
        self._status = "STOPPED"
        return self.status()

    def status(self) -> dict[str, Any]:
        now = time.monotonic()

        def feed_state(key: str, max_age: float) -> dict[str, Any]:
            received = self._last_event_monotonic.get(key)
            age = max(0.0, now - received) if received is not None else None
            return {
                "age_sec": round(age, 3) if age is not None else None,
                "fresh": age is not None and age <= max_age,
                "max_age_sec": max_age,
                "state": "WAITING_FOR_DATA" if age is None else (
                    "FRESH" if age <= max_age else "STALE"
                ),
            }

        book_health = feed_state("order_book", self.max_book_age_sec)
        trade_health = feed_state("trades", self.max_trade_age_sec)
        queue_depth = self.queue.qsize()
        connection_uptime = self._connected_duration_total_sec
        if self._connection_started_monotonic is not None:
            connection_uptime += max(0.0, now - self._connection_started_monotonic)
        last_disconnect_age = (
            max(0.0, now - self._last_disconnect_monotonic)
            if self._last_disconnect_monotonic is not None else None
        )
        ready_reasons = []
        if not self._connected:
            ready_reasons.append("MARKET_DATA_DISCONNECTED")
        # Per-symbol freshness below is authoritative when contracts are
        # configured. Aggregate feed timestamps are diagnostic only: a quiet
        # contract must not make every other healthy contract unready.
        if not self.symbols:
            if not book_health["fresh"]:
                ready_reasons.append("ORDER_BOOK_NOT_FRESH")
            if not trade_health["fresh"]:
                ready_reasons.append("TRADES_NOT_FRESH")
        if queue_depth > self.max_queue_depth_for_ready:
            ready_reasons.append("MARKET_DATA_QUEUE_BACKLOG")
        symbol_health = {}
        for symbol in self.symbols:
            timestamps = self._symbol_event_monotonic.get(symbol, {})
            book_at = timestamps.get("order_book")
            trades_at = timestamps.get("trades")
            book_age = max(0.0, now - book_at) if book_at is not None else None
            trades_age = max(0.0, now - trades_at) if trades_at is not None else None
            book_fresh = book_age is not None and book_age <= self.max_book_age_sec
            trades_fresh = trades_age is not None and trades_age <= self.max_trade_age_sec
            reasons = []
            subscription_current = (
                self._subscription_generation == self._stream_generation
                and set(self._subscription_expected) == {
                    "ORDER_BOOK", "INSTRUMENT_TRADES"
                }
            )
            requested = self._subscription_requested
            expected = self._subscription_expected
            order_book_requested = (
                symbol in expected.get("ORDER_BOOK", set())
                and symbol in requested.get("ORDER_BOOK", set())
            )
            trades_requested = (
                symbol in expected.get("INSTRUMENT_TRADES", set())
                and symbol in requested.get("INSTRUMENT_TRADES", set())
            )
            if not self._connected:
                reasons.append("MARKET_DATA_DISCONNECTED")
            if not subscription_current:
                reasons.append("SUBSCRIPTION_DIAGNOSTICS_NOT_CURRENT")
            else:
                if not order_book_requested:
                    reasons.append("ORDER_BOOK_SUBSCRIPTION_NOT_REQUESTED")
                if not trades_requested:
                    reasons.append("TRADES_SUBSCRIPTION_NOT_REQUESTED")
            # A recently processed event is not enough to trust the book:
            # a later parser invalidation can break its delta chain while an
            # older event is still being consumed. Keep PAPER blocked until
            # Finam supplies the replacement full snapshot.
            state_key = _order_book_state_key_for_symbol(symbol)
            snapshot_required = getattr(
                self.broker, "_order_book_snapshot_required", None
            )
            book_snapshot_pending = (
                not isinstance(snapshot_required, set)
                or state_key in snapshot_required
            )
            if book_snapshot_pending:
                reasons.append("ORDER_BOOK_FULL_SNAPSHOT_REQUIRED")
            if not book_fresh:
                reasons.append("ORDER_BOOK_NOT_FRESH")
            if not trades_fresh:
                reasons.append("TRADES_NOT_FRESH")
            if queue_depth > self.max_queue_depth_for_ready:
                reasons.append("MARKET_DATA_QUEUE_BACKLOG")
            pending_resync = getattr(
                self.broker, "_order_book_stream_resync_requested", set()
            )
            crossed_since = getattr(self.broker, "_crossed_bbo_since", {})
            crossed_started_at = (
                crossed_since.get(state_key)
                if isinstance(crossed_since, dict) else None
            )
            resync_attempts = self._order_book_resync_attempts.get(state_key, 0)
            resubscribe_pending = (
                isinstance(pending_resync, set) and state_key in pending_resync
            )
            last_resubscribe = getattr(
                self.broker, "_crossed_bbo_resubscribe_at", {}
            )
            last_resubscribe_at = (
                last_resubscribe.get(state_key)
                if isinstance(last_resubscribe, dict) else None
            )
            resubscribe_age = (
                max(0.0, now - float(last_resubscribe_at))
                if last_resubscribe_at is not None else None
            )
            next_attempt = int(resync_attempts) + 1
            retry_cooldown = min(
                self._order_book_resync_base_cooldown_sec
                * (2 ** min(next_attempt - 1, 10)),
                self._order_book_resync_max_cooldown_sec,
            )
            retry_cooldown_remaining = (
                max(0.0, retry_cooldown - resubscribe_age)
                if resubscribe_pending and resubscribe_age is not None else None
            )
            recovery_state = (
                "WAITING_FOR_PROVIDER_SNAPSHOT"
                if book_snapshot_pending and last_resubscribe_at is not None
                else "RESUBSCRIBE_PENDING" if resubscribe_pending
                else "CROSSED_BBO_ACTIVE" if crossed_started_at is not None
                else "SNAPSHOT_REQUIRED" if book_snapshot_pending
                else "HEALTHY"
            )
            recovery_diagnostics = {
                "state": recovery_state,
                "snapshot_required": book_snapshot_pending,
                "resubscribe_pending": resubscribe_pending,
                "resubscribe_attempts": int(resync_attempts),
                "last_resubscribe_age_sec": (
                    round(resubscribe_age, 3) if resubscribe_age is not None else None
                ),
                "retry_cooldown_sec": retry_cooldown,
                "retry_cooldown_remaining_sec": (
                    round(retry_cooldown_remaining, 3)
                    if retry_cooldown_remaining is not None else None
                ),
                "crossed_bbo_active": crossed_started_at is not None,
                "crossed_bbo_duration_sec": (
                    round(max(0.0, now - float(crossed_started_at)), 3)
                    if crossed_started_at is not None else None
                ),
            }
            processed_counts = self._symbol_processed_counts.get(
                symbol, {"order_book": 0, "trades": 0}
            )
            symbol_health[symbol] = {
                "counts": {
                    "processed_order_book": int(processed_counts.get("order_book", 0)),
                    "processed_trades": int(processed_counts.get("trades", 0)),
                },
                "provider_timestamp_diagnostics": dict(
                    self._provider_timestamp_diagnostics.get(symbol, {})
                ),
                "consumer_queue_lag": {
                    feed: {
                        key: value for key, value in values.items()
                        if not key.startswith("_")
                    }
                    for feed, values in self._consumer_queue_lag.get(symbol, {}).items()
                },
                "consumer_processing_time": {
                    feed: {
                        key: value for key, value in values.items()
                        if not key.startswith("_")
                    }
                    for feed, values in self._consumer_processing_time.get(symbol, {}).items()
                },
                "ready_for_paper": not reasons,
                "readiness_reasons": reasons,
                "subscriptions": {
                    "current": subscription_current,
                    "order_book_requested": order_book_requested,
                    "trades_requested": trades_requested,
                },
                "order_book_recovery": recovery_diagnostics,
                "order_book": {
                    "age_sec": round(book_age, 3) if book_age is not None else None,
                    "max_age_sec": self.max_book_age_sec,
                    "fresh": book_fresh,
                    "full_snapshot_required": book_snapshot_pending,
                    "state": "WAITING_FOR_DATA" if book_age is None else (
                        "FRESH" if book_fresh else "STALE"
                    ),
                },
                "trades": {
                    "age_sec": round(trades_age, 3) if trades_age is not None else None,
                    "max_age_sec": self.max_trade_age_sec,
                    "fresh": trades_fresh,
                    "state": "WAITING_FOR_DATA" if trades_age is None else (
                        "FRESH" if trades_fresh else "STALE"
                    ),
                },
            }
        all_symbols_ready = bool(self.symbols) and all(
            item["ready_for_paper"] for item in symbol_health.values()
        )
        symbols_total = len(self.symbols)
        symbols_with_fresh_book = sum(
            bool(item["order_book"]["fresh"]) for item in symbol_health.values()
        )
        symbols_with_fresh_trades = sum(
            bool(item["trades"]["fresh"]) for item in symbol_health.values()
        )
        symbols_with_both_feeds_fresh = sum(
            bool(item["order_book"]["fresh"] and item["trades"]["fresh"])
            for item in symbol_health.values()
        )
        symbols_with_any_fresh_feed = sum(
            bool(item["order_book"]["fresh"] or item["trades"]["fresh"])
            for item in symbol_health.values()
        )
        symbols_ready_for_paper = sum(
            bool(item["ready_for_paper"]) for item in symbol_health.values()
        )
        symbols_not_fresh = sorted(
            symbol for symbol, item in symbol_health.items()
            if not (item["order_book"]["fresh"] and item["trades"]["fresh"])
        )
        symbols_not_ready = sorted(
            symbol for symbol, item in symbol_health.items()
            if not item["ready_for_paper"]
        )
        symbol_freshness_state = (
            "NO_SYMBOLS" if symbols_total == 0 else
            "ALL_FRESH" if symbols_with_both_feeds_fresh == symbols_total else
            "PARTIALLY_FRESH" if symbols_with_any_fresh_feed > 0 else
            "NONE_FRESH"
        )
        symbol_summary = {
            "state": symbol_freshness_state,
            "symbols_total": symbols_total,
            "symbols_with_fresh_order_book": symbols_with_fresh_book,
            "symbols_with_fresh_trades": symbols_with_fresh_trades,
            "symbols_with_both_feeds_fresh": symbols_with_both_feeds_fresh,
            "symbols_ready_for_paper": symbols_ready_for_paper,
            "symbols_not_fresh": symbols_not_fresh,
            "symbols_not_ready": symbols_not_ready,
            "freshness_is_per_symbol": True,
        }

        def delivery_report(feed_key: str) -> dict[str, Any]:
            received = self._counts[feed_key]
            enqueued = self._counts[f"enqueued_{feed_key}"]
            processed = self._counts[f"processed_{feed_key}"]
            stale = self._counts[f"stale_{feed_key}_dropped"]
            session = self._counts[f"session_{feed_key}_dropped"]
            rejected = self._counts[f"processing_rejected_{feed_key}"]
            errors = self._counts[f"processing_errors_{feed_key}"]
            saturated = self._counts[f"queue_saturated_{feed_key}"]
            replaced = self._counts["coalesced"] if feed_key == "order_book" else 0
            not_enqueued = max(0, received - enqueued)
            pending = max(
                0, enqueued - processed - stale - session - rejected - errors - replaced
            )
            # Intentional filters are distinct from transport/consumer failures.
            loss_events = not_enqueued + errors
            application_filtered = stale + session + rejected
            return {
                "received": received,
                "enqueued": enqueued,
                "processed": processed,
                "not_enqueued": not_enqueued,
                "stale_dropped": stale,
                "session_dropped": session,
                "processing_rejected": rejected,
                "application_rejected": rejected,
                "application_filtered": application_filtered,
                "processing_errors": errors,
                "queue_saturated": saturated,
                "pending": pending,
                "intentional_snapshot_replacements": replaced,
                "loss_events": loss_events,
                "loss_detected": loss_events > 0,
                "delivery_complete": loss_events == 0 and pending == 0,
            }

        order_book_delivery = delivery_report("order_book")
        trades_delivery = delivery_report("trades")
        has_delivery_data = bool(
            order_book_delivery["received"] or trades_delivery["received"]
        )
        delivery_degraded = (
            order_book_delivery["loss_detected"]
            or trades_delivery["loss_detected"]
            or order_book_delivery["pending"] > 0
            or trades_delivery["pending"] > 0
        )
        if self.symbols and (
            self._subscription_generation != self._stream_generation
            or set(self._subscription_expected) != {
                "ORDER_BOOK", "INSTRUMENT_TRADES"
            }
        ):
            ready_reasons.append("SUBSCRIPTION_DIAGNOSTICS_NOT_CURRENT")
        elif any(
            symbol not in self._subscription_requested.get(kind, set())
            for symbol in self.symbols
            for kind in ("ORDER_BOOK", "INSTRUMENT_TRADES")
        ):
            ready_reasons.append("SUBSCRIPTION_REQUESTS_INCOMPLETE")
        if not all_symbols_ready:
            ready_reasons.append("CONTRACT_MARKET_DATA_NOT_READY")
        return {
            "status": self._status, "connected": self._connected,
            "connection_diagnostics": {
                "attempts": self._connection_attempts,
                "reconnects": max(0, self._connection_attempts - 1),
                "current_uptime_sec": round(connection_uptime, 3),
                "last_disconnect_age_sec": (
                    round(last_disconnect_age, 3) if last_disconnect_age is not None else None
                ),
                "connected_since_elapsed_sec": (
                    round(max(0.0, now - self._connection_started_monotonic), 3)
                    if self._connected and self._connection_started_monotonic is not None
                    else None
                ),
            },
            "symbols": list(self.symbols),
            "symbol_health": symbol_health,
            "symbol_summary": symbol_summary,
            "subscription_types": ["ORDER_BOOK", "INSTRUMENT_TRADES"],
            "subscription_diagnostics": {
                kind: {
                    "stream_generation": self._subscription_generation,
                    "current": self._subscription_generation == self._stream_generation,
                    "expected": len(expected),
                    "requested": len(self._subscription_requested.get(kind, set())),
                    "missing_requests": sorted(expected - self._subscription_requested.get(kind, set())),
                    "state": (
                        "REQUESTED" if expected and expected <= self._subscription_requested.get(kind, set())
                        else "PARTIAL" if self._subscription_requested.get(kind)
                        else "NOT_REQUESTED"
                    ),
                    "broker_acknowledged": False,
                }
                for kind, expected in self._subscription_expected.items()
            },
            "counts": dict(self._counts), "queue_depth": queue_depth,
            "queue_diagnostics": {
                "capacity": self.queue.maxsize,
                "ready_threshold": self.max_queue_depth_for_ready,
                "high_watermark": self._queue_high_watermark,
                "put_timeout_sec": self.queue_put_timeout_sec,
                "last_saturation_age_sec": (
                    round(max(0.0, now - self._last_queue_saturation_monotonic), 3)
                    if self._last_queue_saturation_monotonic is not None else None
                ),
            },
            "stream_generation": self._stream_generation,
            "order_book_resync": {
                "pending_state_keys": sorted(getattr(
                    self.broker, "_order_book_stream_resync_requested", set()
                )),
                "snapshot_required_state_keys": sorted(getattr(
                    self.broker, "_order_book_snapshot_required", set()
                )),
                "completed": self._order_book_resync_count,
                "attempts_by_state": dict(self._order_book_resync_attempts),
                "last": self._order_book_resync_last,
            },
            "ready_for_paper": not ready_reasons and all_symbols_ready,
            "readiness_reasons": ready_reasons,
            "delivery_integrity": {
                "status": (
                    "NO_DATA" if not has_delivery_data
                    else "DEGRADED" if delivery_degraded else "CLEAN"
                ),
                "order_book": order_book_delivery,
                "trades": trades_delivery,
                "source_sequence_gap_detection": "UNAVAILABLE_WITHOUT_PROVIDER_SEQUENCE",
                "scope": "local WebSocket consumer delivery; stale/session/application filters are reported separately; upstream omissions are not observable here",
            },
            "feed_health": {
                "order_book": book_health,
                "trades": trade_health,
                "last_processed_lag_sec": (
                    round(self._last_processed_lag_sec, 3)
                    if self._last_processed_lag_sec is not None else None
                ),
            },
            "error": self._error,
        }