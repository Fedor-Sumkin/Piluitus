from __future__ import annotations

import asyncio
import json
import time
from datetime import datetime, timezone

import pytest

from app.market_data import FuturesMarketDataManager, validate_finam_symbols


def _mark_all_subscriptions_requested(manager):
    manager._reset_subscription_diagnostics()
    for kind in ("ORDER_BOOK", "INSTRUMENT_TRADES"):
        manager._subscription_requested[kind].update(manager.symbols)


class FakeBroker:
    jwt_token = "test-jwt"
    ws_endpoint = "wss://finam.invalid/ws"

    def __init__(self):
        self._order_book_state = {}
        self._order_book_snapshot_required = set()
        self._order_book_stream_resync_requested = set()
        self._crossed_bbo_resubscribe_at = {}
        self._crossed_bbo_since = {}
        self.connect_calls = 0

    async def connect(self):
        self.connect_calls += 1
        self.jwt_token = "refreshed-jwt"

    def _extract_order_book_updates(self, envelope):
        return []

    def _extract_instrument_trades(self, envelope):
        return []


class FakeWebSocket:
    def __init__(self):
        self.sent = []
        self.handshake_sent = False

    async def send(self, message):
        self.sent.append(json.loads(message))

    async def recv(self):
        if not self.handshake_sent:
            self.handshake_sent = True
            return json.dumps({
                "type": "EVENT",
                "event_info": {"event": "HANDSHAKE_SUCCESS"},
            })
        await asyncio.Future()


class FakeConnection:
    def __init__(self, socket):
        self.socket = socket

    async def __aenter__(self):
        return self.socket

    async def __aexit__(self, *_):
        return False


@pytest.mark.smoke
def test_resubscribe_uses_exponential_backoff_and_resets_after_snapshot():
    from exchange.finam_stream_utils import _order_book_state_key_for_symbol

    symbol = "RIH7@RTSX"
    state_key = _order_book_state_key_for_symbol(symbol)
    broker = FakeBroker()
    broker._order_book_stream_resync_requested.add(state_key)
    broker._order_book_snapshot_required.add(state_key)
    broker._order_book_state[state_key] = {"bids": {}, "asks": {}}
    manager = FuturesMarketDataManager(broker, lambda event: None)
    manager.symbols = (symbol,)
    socket = FakeWebSocket()

    async def scenario():
        assert await manager._resubscribe_invalidated_order_books(socket, now_monotonic=100.0) == 1
        assert manager._order_book_resync_attempts[state_key] == 1
        broker._order_book_stream_resync_requested.add(state_key)
        assert await manager._resubscribe_invalidated_order_books(socket, now_monotonic=110.0) == 0
        assert await manager._resubscribe_invalidated_order_books(socket, now_monotonic=119.9) == 0
        assert await manager._resubscribe_invalidated_order_books(socket, now_monotonic=120.0) == 1
        assert manager._order_book_resync_attempts[state_key] == 2
        broker._order_book_snapshot_required.discard(state_key)
        await manager._resubscribe_invalidated_order_books(socket, now_monotonic=121.0)
        assert state_key not in manager._order_book_resync_attempts
        assert state_key not in broker._crossed_bbo_resubscribe_at

    asyncio.run(scenario())


def test_stop_awaits_consumer_even_when_stream_worker_failed():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    consumer_cancelled = asyncio.Event()

    async def failed_stream():
        raise RuntimeError("simulated stream finalizer failure")

    async def waiting_consumer():
        try:
            await asyncio.Future()
        except asyncio.CancelledError:
            consumer_cancelled.set()
            raise

    async def scenario():
        manager._stream_task = asyncio.create_task(failed_stream())
        manager._consumer_task = asyncio.create_task(waiting_consumer())
        # Let the stream task reach its failed terminal state before shutdown.
        await asyncio.sleep(0)
        stopped = await manager.stop()
        assert stopped["status"] == "STOPPED"
        assert consumer_cancelled.is_set()
        assert manager._stream_task is None
        assert manager._consumer_task is None

    asyncio.run(scenario())


@pytest.mark.smoke
def test_application_rejections_do_not_masquerade_as_transport_delivery_loss():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = ("RIH7@RTSX",)
    manager._counts["order_book"] = 5
    manager._counts["enqueued_order_book"] = 5
    manager._counts["processed_order_book"] = 3
    manager._counts["processing_rejected_order_book"] = 2
    integrity = manager.status()["delivery_integrity"]
    assert integrity["status"] == "CLEAN"
    assert integrity["order_book"]["application_rejected"] == 2
    assert integrity["order_book"]["application_filtered"] == 2
    assert integrity["order_book"]["loss_events"] == 0
    assert integrity["order_book"]["delivery_complete"] is True


def test_finam_symbols_require_exact_mic_and_are_deduplicated():
    assert validate_finam_symbols(["RIH7@RTSX", "RIH7@RTSX"]) == ("RIH7@RTSX",)
    for invalid in (["RIH7"], ["@RTSX"], ["RIH7@"], ["RIH7@RTSX EXTRA"]):
        try:
            validate_finam_symbols(invalid)
        except ValueError:
            pass
        else:
            raise AssertionError(f"invalid symbol was accepted: {invalid!r}")


def test_event_coalescing_never_replaces_a_different_mic():
    from exchange.finam_market_stream import _coalesce_queued_market_event

    queue = asyncio.Queue()
    queue.put_nowait({"event_type": "ORDER_BOOK", "ticker": "RIH7", "symbol": "RIH7@RTSX", "seq": 1})
    assert not _coalesce_queued_market_event(
        queue, {"event_type": "ORDER_BOOK", "ticker": "RIH7", "symbol": "RIH7@OTHER", "seq": 2}
    )
    assert _coalesce_queued_market_event(
        queue, {"event_type": "ORDER_BOOK", "ticker": "RIH7", "symbol": "RIH7@RTSX", "seq": 3}
    )
    assert list(queue._queue) == [
        {"event_type": "ORDER_BOOK", "ticker": "RIH7", "symbol": "RIH7@RTSX", "seq": 3}
    ]


def test_market_manager_handshakes_and_subscribes_to_book_and_trades(monkeypatch):
    socket = FakeWebSocket()
    calls = []

    def fake_connect(url, extra_headers=None, ping_interval=None, ping_timeout=None, open_timeout=None, ssl=None):
        calls.append({
            "url": url,
            "headers": extra_headers,
            "ping_interval": ping_interval,
            "ping_timeout": ping_timeout,
            "open_timeout": open_timeout,
            "ssl": ssl,
        })
        return FakeConnection(socket)

    monkeypatch.setattr("app.market_data.websockets.connect", fake_connect)
    broker = FakeBroker()
    manager = FuturesMarketDataManager(broker, lambda event: None)

    async def scenario():
        started = await manager.start(["RIH7@RTSX"])
        assert started["status"] == "STARTING"
        for _ in range(100):
            if manager.status()["status"] == "RUNNING":
                break
            await asyncio.sleep(0.001)
        assert manager.status()["status"] == "RUNNING"
        assert broker._order_book_snapshot_required == {"RIH7@RTSX"}
        assert len(calls) == 1
        assert calls[0]["url"] == broker.ws_endpoint
        assert calls[0]["headers"] == {"Authorization": "test-jwt"}
        import ssl as ssl_module
        assert isinstance(calls[0]["ssl"], ssl_module.SSLContext)
        assert calls[0]["ssl"].verify_mode == ssl_module.CERT_REQUIRED
        assert calls[0]["ssl"].check_hostname is True
        assert [item["type"] for item in socket.sent] == [
            "ORDER_BOOK", "INSTRUMENT_TRADES"
        ]
        assert all(item["action"] == "SUBSCRIBE" for item in socket.sent)
        assert all(item["data"]["symbol"] == "RIH7@RTSX" for item in socket.sent)
        diagnostics = manager.status()["subscription_diagnostics"]
        assert diagnostics["ORDER_BOOK"]["state"] == "REQUESTED"
        assert diagnostics["INSTRUMENT_TRADES"]["state"] == "REQUESTED"
        assert diagnostics["ORDER_BOOK"]["broker_acknowledged"] is False
        stopped = await manager.stop()
        assert stopped["status"] == "STOPPED"

    asyncio.run(scenario())



class DataWebSocket(FakeWebSocket):
    def __init__(self):
        super().__init__()
        self.data_sent = False

    async def recv(self):
        if not self.handshake_sent:
            return await super().recv()
        if not self.data_sent:
            self.data_sent = True
            return json.dumps({
                "type": "DATA",
                "subscription_type": "ORDER_BOOK",
                "data": {"symbol": "RIH7@RTSX"},
            })
        await asyncio.Future()


def test_websocket_ingress_timestamp_reaches_events_before_freshness_validation(monkeypatch):
    socket = DataWebSocket()
    monkeypatch.setattr(
        "app.market_data.websockets.connect",
        lambda url, extra_headers=None, ping_interval=None, ping_timeout=None, open_timeout=None, ssl=None:
            FakeConnection(socket),
    )
    broker = FakeBroker()
    broker._extract_order_book_updates = lambda envelope: [{
        "event_type": "ORDER_BOOK",
        "ticker": "RIH7",
        "symbol": "RIH7@RTSX",
    }]
    received = []
    manager = FuturesMarketDataManager(broker, received.append)

    async def scenario():
        await manager.start(["RIH7@RTSX"])
        for _ in range(500):
            if received:
                break
            await asyncio.sleep(0.001)
        assert len(received) == 1
        assert received[0]["received_monotonic"] > 0
        assert received[0]["received_monotonic"] <= time.monotonic()
        received_at = datetime.fromisoformat(
            received[0]["received_at_utc"].replace("Z", "+00:00")
        )
        assert received_at.tzinfo is not None
        assert received_at.utcoffset() == timezone.utc.utcoffset(received_at)
        assert received[0]["source"] == "FINAM_WS_ORDER_BOOK"
        assert manager.status()["counts"]["stale_dropped"] == 0
        assert manager.status()["feed_health"]["order_book"]["state"] == "FRESH"
        per_symbol = manager.status()["symbol_health"]["RIH7@RTSX"]["counts"]
        assert per_symbol["processed_order_book"] == 1
        assert per_symbol["processed_trades"] == 0
        await manager.stop()

    asyncio.run(scenario())



def test_market_ingress_rejects_unsupported_event_types_before_queueing():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = ("RIH7@RTSX",)

    async def scenario():
        await manager._enqueue({
            "event_type": "QUOTE_UPDATE",
            "symbol": "RIH7@RTSX",
            "received_monotonic": time.monotonic(),
        }, replaceable=False)
        assert manager.queue.empty()
        counts = manager.status()["counts"]
        assert counts["rejected"] == 1
        assert counts["invalid_event_type"] == 1
        assert counts["order_book"] == 0
        assert counts["trades"] == 0

        # Defense in depth for malformed events inserted by internal callers.
        await manager.queue.put({
            "event_type": "QUOTE_UPDATE",
            "symbol": "RIH7@RTSX",
            "received_monotonic": time.monotonic(),
            "_stream_generation": manager._stream_generation,
        })
        received = []
        manager.on_event = received.append
        consumer = asyncio.create_task(manager._consume())
        for _ in range(100):
            if manager.status()["counts"]["invalid_event_type"] == 2:
                break
            await asyncio.sleep(0.001)
        manager._stop.set()
        consumer.cancel()
        try:
            await consumer
        except asyncio.CancelledError:
            pass
        assert received == []
        assert manager.queue.empty()

    asyncio.run(scenario())


def test_market_manager_refuses_to_start_without_jwt():
    broker = FakeBroker()
    broker.jwt_token = ""
    manager = FuturesMarketDataManager(broker, lambda event: None)

    async def scenario():
        try:
            await manager.start(["RIH7@RTSX"])
        except RuntimeError as exc:
            assert "JWT" in str(exc)
        else:
            raise AssertionError("market manager started without JWT")

    asyncio.run(scenario())



def test_provider_trade_timestamp_age_is_measured_separately_from_receive_age():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = ("SIH7@RTSX",)
    base = {
        "symbol": "SIH7@RTSX",
        "timestamp": "2026-12-23T08:00:00Z",
        "timestamp_source": "TRADE_TIMESTAMP",
        "received_at_utc": "2026-12-23T08:00:02Z",
    }
    manager._record_provider_timestamp_age(base)
    manager._record_provider_timestamp_age({
        **base, "timestamp": "2026-12-23T07:59:40Z",
    })
    manager._record_provider_timestamp_age({
        **base, "timestamp": "2026-12-23T07:59:00Z",
    })
    manager._record_provider_timestamp_age({
        **base, "timestamp": "2026-12-23T08:00:05Z",
    })
    manager._record_provider_timestamp_age({
        **base, "timestamp_source": "ENVELOPE_TIMESTAMP",
    })
    manager._record_provider_timestamp_age({
        **base, "timestamp_source": "MISSING", "timestamp": None,
    })
    counts = manager.status()["counts"]
    assert counts["provider_timestamp_age_le_3s"] == 2
    assert counts["provider_timestamp_age_3_30s"] == 1
    assert counts["provider_timestamp_age_gt_30s"] == 1
    assert counts["provider_timestamp_future"] == 1
    assert counts["provider_timestamp_source_trade_timestamp"] == 4
    assert counts["provider_timestamp_source_envelope_timestamp"] == 1
    assert counts["provider_timestamp_source_missing"] == 1
    per_symbol = manager.status()["symbol_health"]["SIH7@RTSX"]["provider_timestamp_diagnostics"]
    assert per_symbol["provider_timestamp_age_le_3s"] == 2
    assert per_symbol["provider_timestamp_age_3_30s"] == 1
    assert per_symbol["provider_timestamp_age_gt_30s"] == 1
    assert per_symbol["provider_timestamp_future"] == 1
    assert per_symbol["provider_timestamp_source_trade_timestamp"] == 4
    assert per_symbol["timestamp_lag_samples"] == 5
    assert per_symbol["timestamp_lag_last_sec"] == 2.0
    assert per_symbol["timestamp_lag_max_sec"] == 62.0
    assert per_symbol["timestamp_lag_min_sec"] == -3.0

    manager.symbols = ("SIH7@RTSX", "CRH7@RTSX")
    manager._record_provider_timestamp_age({
        **base, "symbol": "CRH7@RTSX", "timestamp": "2026-12-23T07:59:55Z",
    })
    health = manager.status()["symbol_health"]
    other_symbol = health["CRH7@RTSX"]["provider_timestamp_diagnostics"]
    assert other_symbol["timestamp_lag_samples"] == 1
    assert other_symbol["timestamp_lag_last_sec"] == 7.0
    assert health["SIH7@RTSX"]["provider_timestamp_diagnostics"]["timestamp_lag_samples"] == 5


def test_consumer_queue_lag_is_bounded_and_scoped_by_symbol_and_feed():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = ("SIH7@RTSX", "CRH7@RTSX")
    manager._record_consumer_queue_lag("SIH7@RTSX", "trades", 0.125)
    manager._record_consumer_queue_lag("SIH7@RTSX", "trades", 2.5)
    manager._record_consumer_queue_lag("SIH7@RTSX", "order_book", 0.04)
    manager._record_consumer_queue_lag("CRH7@RTSX", "trades", 0.8)

    health = manager.status()["symbol_health"]
    si = health["SIH7@RTSX"]["consumer_queue_lag"]
    cr = health["CRH7@RTSX"]["consumer_queue_lag"]
    assert si["trades"]["samples"] == 2
    assert si["trades"]["last_sec"] == 2.5
    assert si["trades"]["max_sec"] == 2.5
    assert si["trades"]["min_sec"] == 0.125
    assert si["trades"]["latency_buckets"] == {
        "le_1ms": 0, "le_5ms": 0, "le_10ms": 0, "le_50ms": 0,
        "le_100ms": 0, "le_500ms": 1, "gt_500ms": 1,
    }
    assert si["trades"]["p95_bucket"] == "gt_500ms"
    assert si["trades"]["p95_upper_bound_sec"] is None
    assert si["order_book"]["samples"] == 1
    assert si["order_book"]["last_sec"] == 0.04
    assert cr["trades"]["samples"] == 1
    assert cr["trades"]["last_sec"] == 0.8
    assert "order_book" not in cr


def test_consumer_queue_lag_ignores_invalid_samples():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    for value in (-0.1, float("nan"), float("inf")):
        manager._record_consumer_queue_lag("SIH7@RTSX", "trades", value)
    assert "SIH7@RTSX" not in manager._consumer_queue_lag


def test_symbol_health_exposes_order_book_recovery_without_relaxing_readiness():
    from exchange.finam_stream_utils import _order_book_state_key_for_symbol

    symbol = "SIH7@RTSX"
    state_key = _order_book_state_key_for_symbol(symbol)
    broker = FakeBroker()
    broker._order_book_snapshot_required.add(state_key)
    broker._order_book_stream_resync_requested.add(state_key)
    broker._crossed_bbo_since[state_key] = time.monotonic() - 4.0
    manager = FuturesMarketDataManager(broker, lambda event: None)
    manager.symbols = (symbol,)

    health = manager.status()["symbol_health"][symbol]
    recovery = health["order_book_recovery"]
    assert recovery["snapshot_required"] is True
    assert recovery["resubscribe_pending"] is True
    assert recovery["resubscribe_attempts"] == 0
    assert recovery["crossed_bbo_active"] is True
    assert recovery["crossed_bbo_duration_sec"] >= 4.0
    assert "ORDER_BOOK_FULL_SNAPSHOT_REQUIRED" in health["readiness_reasons"]
    assert health["ready_for_paper"] is False


def test_symbol_health_distinguishes_waiting_for_provider_snapshot_after_resubscribe():
    from exchange.finam_stream_utils import _order_book_state_key_for_symbol

    symbol = "SIH7@RTSX"
    state_key = _order_book_state_key_for_symbol(symbol)
    broker = FakeBroker()
    broker._order_book_snapshot_required.add(state_key)
    broker._crossed_bbo_resubscribe_at[state_key] = time.monotonic() - 15.0
    manager = FuturesMarketDataManager(broker, lambda event: None)
    manager.symbols = (symbol,)
    manager._order_book_resync_attempts[state_key] = 1

    recovery = manager.status()["symbol_health"][symbol]["order_book_recovery"]
    assert recovery["state"] == "WAITING_FOR_PROVIDER_SNAPSHOT"
    assert recovery["snapshot_required"] is True
    assert recovery["resubscribe_pending"] is False
    assert recovery["resubscribe_attempts"] == 1
    assert recovery["last_resubscribe_age_sec"] >= 15.0
    assert recovery["retry_cooldown_sec"] == 20.0
    assert recovery["retry_cooldown_remaining_sec"] is None


def test_provider_trade_timestamp_does_not_guess_numeric_units_or_timezone():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager._record_provider_timestamp_age({
        "timestamp": "1798000000",
        "received_at_utc": "2026-12-23T08:00:00Z",
    })
    manager._record_provider_timestamp_age({
        "timestamp": "2026-12-23T08:00:00",
        "received_at_utc": "2026-12-23T08:00:00Z",
    })
    counts = manager.status()["counts"]
    assert counts["provider_timestamp_unclassified"] == 1
    assert counts["provider_timestamp_timezone_missing"] == 1


def test_market_manager_drops_stale_queued_events_before_research():
    broker = FakeBroker()
    received = []
    manager = FuturesMarketDataManager(broker, received.append, max_book_age_sec=1.5)

    async def scenario():
        await manager.queue.put({
            "event_type": "ORDER_BOOK",
            "ticker": "RIH7",
            "received_monotonic": time.monotonic() - 5.0,
            "_stream_generation": manager._stream_generation,
        })
        task = asyncio.create_task(manager._consume())
        for _ in range(100):
            if manager.status()["counts"]["stale_dropped"]:
                break
            await asyncio.sleep(0.001)
        manager._stop.set()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        assert received == []
        assert manager.status()["counts"]["stale_dropped"] == 1

    asyncio.run(scenario())


def test_market_manager_drops_non_finite_receive_timestamps():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)

    async def scenario():
        manager._stop = asyncio.Event()
        for received in (float("nan"), float("inf")):
            await manager.queue.put({
                "event_type": "ORDER_BOOK",
                "ticker": "RIH7",
                "received_monotonic": received,
                "_stream_generation": manager._stream_generation,
            })
        task = asyncio.create_task(manager._consume())
        for _ in range(100):
            if manager.status()["counts"]["stale_dropped"] == 2:
                break
            await asyncio.sleep(0.001)
        manager._stop.set()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        assert manager.status()["counts"]["stale_dropped"] == 2

    asyncio.run(scenario())


def test_market_manager_reports_book_and_trade_freshness_independently():
    broker = FakeBroker()
    manager = FuturesMarketDataManager(broker, lambda event: None)
    now = time.monotonic()
    manager._last_event_monotonic = {"order_book": now, "trades": None}
    health = manager.status()["feed_health"]
    assert health["order_book"]["state"] == "FRESH"
    assert health["order_book"]["fresh"] is True
    assert health["trades"]["state"] == "WAITING_FOR_DATA"
    assert health["trades"]["fresh"] is False



def test_feed_health_advances_only_after_successful_event_processing():
    received = []
    manager = FuturesMarketDataManager(
        FakeBroker(), received.append, max_book_age_sec=1.5,
        max_trade_age_sec=3.0,
    )

    async def scenario():
        event = {
            "event_type": "ORDER_BOOK",
            "ticker": "RIH7",
            "received_monotonic": time.monotonic(),
        }
        await manager._enqueue(event, replaceable=True)
        assert manager.status()["feed_health"]["order_book"]["state"] == "WAITING_FOR_DATA"
        task = asyncio.create_task(manager._consume())
        for _ in range(100):
            if received:
                break
            await asyncio.sleep(0.001)
        health = manager.status()
        assert health["feed_health"]["order_book"]["state"] == "FRESH"
        assert health["ready_for_paper"] is False
        assert "MARKET_DATA_DISCONNECTED" in health["readiness_reasons"]
        manager._stop.set()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    asyncio.run(scenario())


def test_feed_health_does_not_refresh_when_research_rejects_event():
    def reject(_event):
        raise ValueError("invalid event")

    manager = FuturesMarketDataManager(FakeBroker(), reject)

    async def scenario():
        await manager._enqueue({
            "event_type": "INSTRUMENT_TRADE",
            "received_monotonic": time.monotonic(),
        }, replaceable=False)
        task = asyncio.create_task(manager._consume())
        for _ in range(100):
            if manager.status()["counts"]["rejected"]:
                break
            await asyncio.sleep(0.001)
        assert manager.status()["feed_health"]["trades"]["state"] == "WAITING_FOR_DATA"
        manager._stop.set()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    asyncio.run(scenario())


def test_feed_health_does_not_refresh_when_runtime_explicitly_rejects_event():
    manager = FuturesMarketDataManager(FakeBroker(), lambda _event: False)

    async def scenario():
        await manager._enqueue({
            "event_type": "INSTRUMENT_TRADE",
            "received_monotonic": time.monotonic(),
        }, replaceable=False)
        task = asyncio.create_task(manager._consume())
        for _ in range(100):
            if manager.status()["counts"]["rejected"]:
                break
            await asyncio.sleep(0.001)
        status = manager.status()
        assert status["counts"]["rejected"] == 1
        assert status["feed_health"]["trades"]["state"] == "WAITING_FOR_DATA"
        manager._stop.set()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    asyncio.run(scenario())


def test_symbol_feed_health_is_independent_and_requires_both_streams():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager._connected = True
    manager.symbols = ("RIH7@RTSX", "SIH7@RTSX")
    _mark_all_subscriptions_requested(manager)
    now = time.monotonic()
    manager._symbol_event_monotonic = {
        "RIH7@RTSX": {"order_book": now, "trades": now},
        "SIH7@RTSX": {"order_book": now, "trades": None},
    }
    health = manager.status()["symbol_health"]
    assert health["RIH7@RTSX"]["ready_for_paper"] is True
    assert health["RIH7@RTSX"]["order_book"]["fresh"] is True
    assert health["RIH7@RTSX"]["trades"]["fresh"] is True
    assert health["SIH7@RTSX"]["ready_for_paper"] is False
    assert health["SIH7@RTSX"]["trades"]["state"] == "WAITING_FOR_DATA"
    assert health["SIH7@RTSX"]["readiness_reasons"] == ["TRADES_NOT_FRESH"]


def test_symbol_feed_health_advances_only_for_successfully_processed_symbol():
    received = []
    manager = FuturesMarketDataManager(FakeBroker(), received.append)
    manager.symbols = ("RIH7@RTSX", "SIH7@RTSX")
    manager._symbol_event_monotonic = {
        "RIH7@RTSX": {"order_book": None, "trades": None},
        "SIH7@RTSX": {"order_book": None, "trades": None},
    }

    async def scenario():
        await manager._enqueue({
            "event_type": "INSTRUMENT_TRADE", "ticker": "RIH7", "symbol": "RIH7@RTSX",
            "received_monotonic": time.monotonic(),
        }, replaceable=False)
        task = asyncio.create_task(manager._consume())
        for _ in range(100):
            if received:
                break
            await asyncio.sleep(0.001)
        health = manager.status()["symbol_health"]
        assert health["RIH7@RTSX"]["trades"]["fresh"] is True
        assert health["SIH7@RTSX"]["trades"]["state"] == "WAITING_FOR_DATA"
        manager._stop.set()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass

    asyncio.run(scenario())


def test_same_ticker_on_different_mics_has_independent_health():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager._connected = True
    now = time.monotonic()
    manager.symbols = ("RIH7@RTSX", "RIH7@OTHER")
    _mark_all_subscriptions_requested(manager)
    manager._symbol_event_monotonic = {
        "RIH7@RTSX": {"order_book": now, "trades": now},
        "RIH7@OTHER": {"order_book": now, "trades": None},
    }
    health = manager.status()["symbol_health"]
    assert health["RIH7@RTSX"]["ready_for_paper"] is True
    assert health["RIH7@OTHER"]["ready_for_paper"] is False
    assert health["RIH7@OTHER"]["readiness_reasons"] == ["TRADES_NOT_FRESH"]


def test_disconnect_invalidates_all_per_symbol_feed_freshness():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = ("RIH7@RTSX",)
    manager._symbol_event_monotonic = {
        "RIH7@RTSX": {"order_book": time.monotonic(), "trades": time.monotonic()},
    }
    manager._last_event_monotonic = {
        "order_book": time.monotonic(), "trades": time.monotonic(),
    }

    async def scenario():
        await manager._notify_disconnect()
        status = manager.status()
        assert status["symbol_health"]["RIH7@RTSX"]["order_book"]["state"] == "WAITING_FOR_DATA"
        assert status["symbol_health"]["RIH7@RTSX"]["trades"]["state"] == "WAITING_FOR_DATA"
        assert status["feed_health"]["order_book"]["state"] == "WAITING_FOR_DATA"
        assert status["feed_health"]["trades"]["state"] == "WAITING_FOR_DATA"

    asyncio.run(scenario())



def test_disconnect_invalidation_is_idempotent_across_exception_and_finally_cleanup():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = ("RIH7@RTSX",)
    manager._symbol_event_monotonic = {
        "RIH7@RTSX": {"order_book": time.monotonic(), "trades": time.monotonic()},
    }
    manager._last_event_monotonic = {
        "order_book": time.monotonic(), "trades": time.monotonic(),
    }
    manager._disconnect_callback_active = True
    generation_before = manager.status()["stream_generation"]

    async def scenario():
        await manager._notify_disconnect()
        generation_after_first = manager.status()["stream_generation"]
        assert generation_after_first == generation_before + 1
        assert manager.status()["feed_health"]["order_book"]["state"] == "WAITING_FOR_DATA"
        await manager._notify_disconnect()
        assert manager.status()["stream_generation"] == generation_after_first
        assert manager.status()["counts"]["session_dropped"] == 0
        assert manager._disconnect_callback_active is False

    asyncio.run(scenario())



def test_recovered_stream_requires_fresh_book_and_trades_for_every_contract():
    received = []
    manager = FuturesMarketDataManager(FakeBroker(), received.append)
    symbols = ("RIH7@RTSX", "SIH7@RTSX")
    manager.symbols = symbols
    manager._connected = True
    manager._disconnect_invalidated = False
    manager._symbol_event_monotonic = {
        symbol: {"order_book": time.monotonic(), "trades": time.monotonic()}
        for symbol in symbols
    }
    manager._last_event_monotonic = {
        "order_book": time.monotonic(), "trades": time.monotonic(),
    }

    async def scenario():
        await manager._notify_disconnect()
        disconnected = manager.status()
        assert disconnected["connected"] is False
        assert disconnected["ready_for_paper"] is False
        assert all(
            item["ready_for_paper"] is False
            for item in disconnected["symbol_health"].values()
        )

        # A successful handshake restores transport connectivity only; it
        # must not restore freshness inherited from the previous session.
        manager._connected = True
        manager._disconnect_invalidated = False
        manager._disconnect_callback_active = True
        _mark_all_subscriptions_requested(manager)
        recovered = manager.status()
        assert recovered["ready_for_paper"] is False
        assert all(
            item["order_book"]["state"] == "WAITING_FOR_DATA"
            and item["trades"]["state"] == "WAITING_FOR_DATA"
            for item in recovered["symbol_health"].values()
        )

        manager._stop = asyncio.Event()
        consumer = asyncio.create_task(manager._consume())
        for symbol in symbols:
            await manager._enqueue({
                "event_type": "ORDER_BOOK", "symbol": symbol,
                "received_monotonic": time.monotonic(),
            }, replaceable=True)
            await manager._enqueue({
                "event_type": "INSTRUMENT_TRADE", "symbol": symbol,
                "received_monotonic": time.monotonic(),
            }, replaceable=False)
        await asyncio.wait_for(manager.queue.join(), timeout=1.0)
        ready = manager.status()
        assert len(received) == 4
        assert ready["ready_for_paper"] is True
        assert all(item["ready_for_paper"] for item in ready["symbol_health"].values())
        manager._stop.set()
        consumer.cancel()
        try:
            await consumer
        except asyncio.CancelledError:
            pass

    asyncio.run(scenario())

def test_successful_reconnect_rearms_exactly_one_disconnect_invalidation():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager._disconnect_invalidated = True
    generation_before = manager.status()["stream_generation"]

    async def scenario():
        manager._connected = True
        manager._disconnect_invalidated = False
        manager._disconnect_callback_active = True
        await manager._notify_disconnect()
        assert manager.status()["stream_generation"] == generation_before + 1
        manager._disconnect_invalidated = False
        manager._connected = True
        manager._disconnect_callback_active = True
        await manager._notify_disconnect()
        assert manager.status()["stream_generation"] == generation_before + 2

    asyncio.run(scenario())


def test_disconnect_drains_queued_events_from_previous_stream_generation():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)

    async def scenario():
        await manager._enqueue({
            "event_type": "ORDER_BOOK",
            "ticker": "RIH7",
            "received_monotonic": time.monotonic(),
        }, replaceable=True)
        assert manager.queue.qsize() == 1
        await manager._notify_disconnect()
        assert manager.queue.empty()
        assert manager.status()["counts"]["session_dropped"] == 1

    asyncio.run(scenario())


def test_consumer_rejects_event_without_stream_generation():
    received = []
    manager = FuturesMarketDataManager(FakeBroker(), received.append)

    async def scenario():
        manager._stop = asyncio.Event()
        await manager.queue.put({
            "event_type": "ORDER_BOOK",
            "ticker": "RIH7",
            "received_monotonic": time.monotonic(),
        })
        task = asyncio.create_task(manager._consume())
        for _ in range(100):
            if manager.status()["counts"]["session_dropped"]:
                break
            await asyncio.sleep(0.001)
        manager._stop.set()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        assert received == []
        assert manager.status()["counts"]["session_dropped"] == 1
        assert manager.status()["feed_health"]["order_book"]["state"] == "WAITING_FOR_DATA"

    asyncio.run(scenario())


def test_consumer_rejects_event_tagged_with_old_stream_generation():
    received = []
    manager = FuturesMarketDataManager(FakeBroker(), received.append)

    async def scenario():
        manager._stop = asyncio.Event()
        await manager.queue.put({
            "event_type": "ORDER_BOOK",
            "ticker": "RIH7",
            "received_monotonic": time.monotonic(),
            "_stream_generation": manager._stream_generation - 1,
        })
        task = asyncio.create_task(manager._consume())
        for _ in range(100):
            if manager.status()["counts"]["session_dropped"]:
                break
            await asyncio.sleep(0.001)
        manager._stop.set()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        assert received == []
        assert manager.status()["counts"]["session_dropped"] == 1

    asyncio.run(scenario())

def test_consumer_rejects_invalid_stream_generation_types():
    received = []
    manager = FuturesMarketDataManager(FakeBroker(), received.append)

    async def scenario():
        manager._stop = asyncio.Event()
        invalid_generations = (True, False, "0", None, manager._stream_generation + 1)
        for generation in invalid_generations:
            await manager.queue.put({
                "event_type": "ORDER_BOOK",
                "ticker": "RIH7",
                "received_monotonic": time.monotonic(),
                "_stream_generation": generation,
            })
        task = asyncio.create_task(manager._consume())
        for _ in range(100):
            if manager.status()["counts"]["session_dropped"] == len(invalid_generations):
                break
            await asyncio.sleep(0.001)
        manager._stop.set()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        status = manager.status()
        assert received == []
        assert status["counts"]["session_dropped"] == len(invalid_generations)
        assert status["feed_health"]["order_book"]["state"] == "WAITING_FOR_DATA"

    asyncio.run(scenario())


class DisconnectOnceWebSocket(FakeWebSocket):
    def __init__(self):
        super().__init__()
        self.recv_count = 0

    async def recv(self):
        self.recv_count += 1
        if self.recv_count == 1:
            return await super().recv()
        raise ConnectionError("simulated Finam disconnect")


def test_reconnect_refreshes_jwt_and_replays_all_subscriptions(monkeypatch):
    sockets = [DisconnectOnceWebSocket(), FakeWebSocket()]
    calls = []

    def fake_connect(url, extra_headers=None, ping_interval=None, ping_timeout=None, open_timeout=None, ssl=None):
        socket = sockets[len(calls)]
        calls.append({"headers": extra_headers, "socket": socket})
        return FakeConnection(socket)

    monkeypatch.setattr("app.market_data.websockets.connect", fake_connect)
    broker = FakeBroker()
    disconnects = []
    manager = FuturesMarketDataManager(
        broker, lambda event: None, on_disconnect=lambda: disconnects.append("disconnect")
    )

    async def scenario():
        await manager.start(["RIH7@RTSX", "SIH7@RTSX"])
        for _ in range(2500):
            if broker.connect_calls and manager.status()["status"] == "RUNNING":
                break
            await asyncio.sleep(0.001)
        assert broker.connect_calls == 0
        assert len(calls) == 2
        assert disconnects == ["disconnect"]
        assert calls[0]["headers"] == {"Authorization": "test-jwt"}
        assert calls[1]["headers"] == {"Authorization": "test-jwt"}
        expected = [
            (kind, symbol)
            for kind in ("ORDER_BOOK", "INSTRUMENT_TRADES")
            for symbol in ("RIH7@RTSX", "SIH7@RTSX")
        ]
        for call in calls:
            sent = call["socket"].sent
            assert [(item["type"], item["data"]["symbol"]) for item in sent] == expected
            assert all(item["action"] == "SUBSCRIBE" for item in sent)
        assert broker._order_book_snapshot_required == {"RIH7@RTSX", "SIH7@RTSX"}
        recovered = manager.status()
        assert recovered["stream_generation"] == 2
        for kind in ("ORDER_BOOK", "INSTRUMENT_TRADES"):
            diagnostic = recovered["subscription_diagnostics"][kind]
            assert diagnostic["current"] is True
            assert diagnostic["stream_generation"] == recovered["stream_generation"]
            assert diagnostic["state"] == "REQUESTED"
            assert diagnostic["requested"] == diagnostic["expected"] == 2
            assert diagnostic["broker_acknowledged"] is False
        assert all(
            item["subscriptions"] == {
                "current": True,
                "order_book_requested": True,
                "trades_requested": True,
            }
            for item in recovered["symbol_health"].values()
        )
        await manager.stop()
        assert disconnects == ["disconnect", "disconnect"]

    asyncio.run(scenario())



def test_market_manager_rejects_invalid_freshness_and_queue_configuration():
    invalid = (
        {"max_book_age_sec": 0},
        {"max_book_age_sec": -1},
        {"max_book_age_sec": float("nan")},
        {"max_book_age_sec": float("inf")},
        {"max_book_age_sec": True},
        {"max_trade_age_sec": 0},
        {"max_trade_age_sec": float("nan")},
        {"max_trade_age_sec": True},
        {"queue_capacity": 0},
        {"queue_capacity": 1.5},
        {"queue_capacity": True},
        {"max_queue_depth_for_ready": 0},
        {"max_queue_depth_for_ready": 1.5},
        {"max_queue_depth_for_ready": True},
        {"queue_put_timeout_sec": 0},
        {"queue_put_timeout_sec": -1},
        {"queue_put_timeout_sec": float("nan")},
        {"queue_put_timeout_sec": True},
    )
    for options in invalid:
        try:
            FuturesMarketDataManager(FakeBroker(), lambda event: None, **options)
        except ValueError:
            pass
        else:
            raise AssertionError(f"invalid market manager config accepted: {options!r}")



def test_market_queue_uses_configured_capacity_and_bounds_ready_threshold():
    manager = FuturesMarketDataManager(
        FakeBroker(), lambda event: None,
        queue_capacity=7, max_queue_depth_for_ready=5,
    )
    assert manager.queue.maxsize == 7
    assert manager.status()["queue_diagnostics"]["ready_threshold"] == 5
    try:
        FuturesMarketDataManager(
            FakeBroker(), lambda event: None,
            queue_capacity=7, max_queue_depth_for_ready=8,
        )
    except ValueError as exc:
        assert "cannot exceed queue_capacity" in str(exc)
    else:
        raise AssertionError("ready threshold above queue capacity was accepted")


def test_malformed_broker_payloads_are_rejected_without_transport_failure():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    envelope = {"type": "DATA"}

    def raises(_):
        raise ValueError("bad payload")

    assert manager._extract_events_safely(raises, envelope) == []
    assert manager._extract_events_safely(lambda _: None, envelope) == []
    assert manager._extract_events_safely(lambda _: [{"event_type": "ORDER_BOOK"}, None, "bad"], envelope) == [
        {"event_type": "ORDER_BOOK"}
    ]
    assert manager.status()["counts"]["rejected"] == 4

    try:
        manager._extract_events_safely(
            lambda _: (_ for _ in ()).throw(RuntimeError("internal extractor defect")),
            envelope,
        )
    except RuntimeError as exc:
        assert str(exc) == "internal extractor defect"
    else:
        raise AssertionError("unexpected extractor failures must not be hidden")

    assert manager._decode_envelope("{broken") is None
    assert manager._decode_envelope("[]") is None
    assert manager._decode_envelope('{"type":"DATA"}') == {"type": "DATA"}
    counts = manager.status()["counts"]
    assert counts["malformed_json"] == 1
    assert counts["malformed_envelope"] == 1


def test_unconfigured_symbol_is_rejected_before_it_can_refresh_feed_health():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = ("RIH7@RTSX",)
    manager._symbol_event_monotonic = {
        "RIH7@RTSX": {"order_book": None, "trades": None},
    }

    async def scenario():
        await manager._enqueue({
            "event_type": "ORDER_BOOK",
            "symbol": "RIH7@OTHER",
            "received_monotonic": time.monotonic(),
        }, replaceable=True)
        assert manager.queue.empty()
        status = manager.status()
        assert status["counts"]["unconfigured_symbol"] == 1
        assert status["feed_health"]["order_book"]["state"] == "WAITING_FOR_DATA"
        assert status["symbol_health"]["RIH7@RTSX"]["ready_for_paper"] is False

    asyncio.run(scenario())


def test_global_paper_readiness_requires_every_subscribed_contract():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager._connected = True
    now = time.monotonic()
    manager.symbols = ("RIH7@RTSX", "SIH7@RTSX")
    _mark_all_subscriptions_requested(manager)
    manager._last_event_monotonic = {"order_book": now, "trades": now}
    manager._symbol_event_monotonic = {
        "RIH7@RTSX": {"order_book": now, "trades": now},
        "SIH7@RTSX": {"order_book": now, "trades": None},
    }

    status = manager.status()
    assert status["symbol_health"]["RIH7@RTSX"]["ready_for_paper"] is True
    assert status["symbol_health"]["SIH7@RTSX"]["ready_for_paper"] is False
    assert status["symbol_health"]["RIH7@RTSX"]["order_book"]["max_age_sec"] == manager.max_book_age_sec
    assert status["symbol_health"]["RIH7@RTSX"]["trades"]["max_age_sec"] == manager.max_trade_age_sec
    assert status["ready_for_paper"] is False
    assert "CONTRACT_MARKET_DATA_NOT_READY" in status["readiness_reasons"]


def test_market_readiness_requires_current_complete_subscription_requests():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = ("RIH7@RTSX",)
    manager._connected = True
    now = time.monotonic()
    manager._symbol_event_monotonic = {
        "RIH7@RTSX": {"order_book": now, "trades": now},
    }
    # Global readiness independently requires fresh aggregate feed timestamps.
    manager._last_event_monotonic = {"order_book": now, "trades": now}

    blocked = manager.status()
    assert blocked["symbol_health"]["RIH7@RTSX"]["ready_for_paper"] is False
    assert "SUBSCRIPTION_DIAGNOSTICS_NOT_CURRENT" in blocked["symbol_health"]["RIH7@RTSX"]["readiness_reasons"]

    manager._reset_subscription_diagnostics()
    manager._subscription_requested["ORDER_BOOK"].add("RIH7@RTSX")
    partial = manager.status()
    assert "TRADES_SUBSCRIPTION_NOT_REQUESTED" in partial["symbol_health"]["RIH7@RTSX"]["readiness_reasons"]
    assert "SUBSCRIPTION_REQUESTS_INCOMPLETE" in partial["readiness_reasons"]

    manager._subscription_requested["INSTRUMENT_TRADES"].add("RIH7@RTSX")
    ready = manager.status()
    assert ready["symbol_health"]["RIH7@RTSX"]["ready_for_paper"] is True
    assert ready["ready_for_paper"] is True


def test_market_queue_saturation_fails_closed_instead_of_blocking_forever():
    from app.market_data import MarketDataQueueSaturated

    manager = FuturesMarketDataManager(
        FakeBroker(), lambda event: None,
        queue_capacity=1, max_queue_depth_for_ready=1,
        queue_put_timeout_sec=0.01,
    )
    manager.symbols = ("RIH7@RTSX",)

    async def scenario():
        await manager._enqueue({
            "event_type": "INSTRUMENT_TRADE",
            "symbol": "RIH7@RTSX",
            "received_monotonic": time.monotonic(),
        }, replaceable=False)
        try:
            await manager._enqueue({
                "event_type": "INSTRUMENT_TRADE",
                "symbol": "RIH7@RTSX",
                "received_monotonic": time.monotonic(),
            }, replaceable=False)
        except MarketDataQueueSaturated as exc:
            assert str(exc) == "MARKET_DATA_QUEUE_SATURATED"
        else:
            raise AssertionError("saturated queue must fail closed after its deadline")
        assert manager.queue.qsize() == 1
        status = manager.status()
        assert status["counts"]["queue_saturated"] == 1
        assert status["queue_diagnostics"]["capacity"] == 1
        assert status["queue_diagnostics"]["high_watermark"] == 1
        assert status["queue_diagnostics"]["put_timeout_sec"] == 0.01
        assert status["queue_diagnostics"]["last_saturation_age_sec"] is not None

    asyncio.run(scenario())


def test_replaceable_book_event_still_coalesces_before_saturation_guard():
    manager = FuturesMarketDataManager(
        FakeBroker(), lambda event: None,
        queue_capacity=1, max_queue_depth_for_ready=1,
        queue_put_timeout_sec=0.01,
    )
    manager.symbols = ("RIH7@RTSX",)

    async def scenario():
        await manager._enqueue({
            "event_type": "ORDER_BOOK", "symbol": "RIH7@RTSX",
            "received_monotonic": time.monotonic(), "bid_levels": [[100, 1]],
            "ask_levels": [[101, 1]],
        }, replaceable=True)
        await manager._enqueue({
            "event_type": "ORDER_BOOK", "symbol": "RIH7@RTSX",
            "received_monotonic": time.monotonic(), "bid_levels": [[100, 2]],
            "ask_levels": [[101, 2]],
        }, replaceable=True)
        assert manager.status()["counts"]["coalesced"] == 1
        assert manager.queue.qsize() == 1

    asyncio.run(scenario())


def test_market_queue_high_watermark_tracks_accepted_depth_only():
    manager = FuturesMarketDataManager(
        FakeBroker(), lambda event: None,
        queue_capacity=3, max_queue_depth_for_ready=2,
    )
    manager.symbols = ("RIH7@RTSX",)

    async def scenario():
        for index in range(2):
            await manager._enqueue({
                "event_type": "INSTRUMENT_TRADE",
                "symbol": "RIH7@RTSX",
                "received_monotonic": time.monotonic(),
                "trade_id": str(index),
            }, replaceable=False)
        status = manager.status()
        assert status["queue_depth"] == 2
        assert status["queue_diagnostics"]["high_watermark"] == 2
        assert status["queue_diagnostics"]["capacity"] == 3
        assert status["queue_diagnostics"]["last_saturation_age_sec"] is None

    asyncio.run(scenario())


def test_stop_drains_pending_events_and_rejects_late_ingress():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = ("RIH7@RTSX",)

    async def scenario():
        for index in range(3):
            await manager._enqueue({
                "event_type": "INSTRUMENT_TRADE",
                "symbol": "RIH7@RTSX",
                "received_monotonic": time.monotonic(),
                "trade_id": str(index),
            }, replaceable=False)
        assert manager.queue.qsize() == 3

        status = await manager.stop()
        assert status["status"] == "STOPPED"
        assert status["queue_depth"] == 0
        assert status["counts"]["session_dropped"] == 3
        assert manager.queue._unfinished_tasks == 0
        await asyncio.wait_for(manager.queue.join(), timeout=0.1)

        await manager._enqueue({
            "event_type": "ORDER_BOOK",
            "symbol": "RIH7@RTSX",
            "received_monotonic": time.monotonic(),
        }, replaceable=True)
        assert manager.queue.empty()
        assert manager.status()["counts"]["session_dropped"] == 4

        # A fresh explicit start reopens ingress with a new stop event.
        manager._stop = asyncio.Event()
        await manager._enqueue({
            "event_type": "ORDER_BOOK",
            "symbol": "RIH7@RTSX",
            "received_monotonic": time.monotonic(),
        }, replaceable=True)
        assert manager.queue.qsize() == 1
        manager._drain_queue()

    asyncio.run(scenario())

def test_market_session_start_resets_invalid_event_type_counter(monkeypatch):
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = ("RIH7@RTSX",)
    manager._counts["invalid_event_type"] = 7
    manager._counts["malformed_json"] = 5
    manager._counts["malformed_envelope"] = 4
    manager._counts["unsupported_subscription"] = 3

    async def idle_task():
        await manager._stop.wait()

    monkeypatch.setattr(manager, "_consume", idle_task)
    monkeypatch.setattr(manager, "_run_stream", idle_task)

    async def scenario():
        await manager.start(("RIH7@RTSX",))
        counts = manager.status()["counts"]
        assert counts["invalid_event_type"] == 0
        assert counts["malformed_json"] == 0
        assert counts["malformed_envelope"] == 0
        assert counts["unsupported_subscription"] == 0
        await manager.stop()

    asyncio.run(scenario())


def test_subscription_diagnostics_are_scoped_to_stream_generation():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = ("RIH7@RTSX", "SIH7@RTSX")

    async def scenario():
        await manager._subscribe(FakeWebSocket())
        first = manager.status()["subscription_diagnostics"]
        first_generation = first["ORDER_BOOK"]["stream_generation"]
        assert first["ORDER_BOOK"]["current"] is True
        assert first["ORDER_BOOK"]["requested"] == 2

        await manager._notify_disconnect()
        invalidated = manager.status()["subscription_diagnostics"]
        assert invalidated["ORDER_BOOK"]["stream_generation"] == first_generation
        assert invalidated["ORDER_BOOK"]["current"] is False

        manager._reset_subscription_diagnostics()
        retry = manager.status()["subscription_diagnostics"]
        assert retry["ORDER_BOOK"]["stream_generation"] == manager.status()["stream_generation"]
        assert retry["ORDER_BOOK"]["current"] is True
        assert retry["ORDER_BOOK"]["requested"] == 0
        assert retry["ORDER_BOOK"]["missing_requests"] == ["RIH7@RTSX", "SIH7@RTSX"]
        assert retry["INSTRUMENT_TRADES"]["requested"] == 0

    asyncio.run(scenario())


def test_subscription_diagnostics_preserve_partial_send_without_claiming_ack():
    class FailingSocket:
        def __init__(self):
            self.sent = 0

        async def send(self, message):
            self.sent += 1
            if self.sent == 2:
                raise OSError("socket write failed")

    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = ("RIH7@RTSX", "SIH7@RTSX")

    async def scenario():
        try:
            await manager._subscribe(FailingSocket())
        except OSError:
            pass
        else:
            raise AssertionError("failed subscription send was hidden")
        diagnostics = manager.status()["subscription_diagnostics"]
        assert diagnostics["ORDER_BOOK"]["requested"] == 1
        assert diagnostics["ORDER_BOOK"]["missing_requests"] == ["SIH7@RTSX"]
        assert diagnostics["ORDER_BOOK"]["state"] == "PARTIAL"
        assert diagnostics["INSTRUMENT_TRADES"]["state"] == "NOT_REQUESTED"
        assert diagnostics["ORDER_BOOK"]["broker_acknowledged"] is False

    asyncio.run(scenario())



def test_restart_retires_orphaned_consumer_after_terminal_stream(monkeypatch):
    broker = FakeBroker()
    manager = FuturesMarketDataManager(broker, lambda event: None)
    old_consumer_cancelled = asyncio.Event()

    async def old_consumer():
        try:
            await asyncio.Future()
        finally:
            old_consumer_cancelled.set()

    async def completed_stream():
        return None

    async def waiting_stream():
        await asyncio.Future()

    async def scenario():
        old_consumer_task = asyncio.create_task(old_consumer())
        old_stream_task = asyncio.create_task(completed_stream())
        await old_stream_task
        manager._consumer_task = old_consumer_task
        manager._stream_task = old_stream_task
        manager._run_stream = waiting_stream

        started = await manager.start(["RIH7@RTSX"])
        assert started["status"] == "STARTING"
        assert old_consumer_task.done()
        assert old_consumer_cancelled.is_set()
        assert manager._consumer_task is not old_consumer_task
        assert manager._stream_task is not old_stream_task
        await manager.stop()

    asyncio.run(scenario())



def test_delivery_integrity_counts_processed_market_events():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = ("RIH7@RTSX",)

    async def scenario():
        consumer = asyncio.create_task(manager._consume())
        try:
            await manager._enqueue({
                "event_type": "ORDER_BOOK", "symbol": "RIH7@RTSX",
                "received_monotonic": time.monotonic(),
            }, replaceable=True)
            await manager._enqueue({
                "event_type": "INSTRUMENT_TRADE", "symbol": "RIH7@RTSX",
                "received_monotonic": time.monotonic(),
            }, replaceable=False)
            await asyncio.wait_for(manager.queue.join(), timeout=1.0)
        finally:
            manager._stop.set()
            consumer.cancel()
            try:
                await consumer
            except asyncio.CancelledError:
                pass

    asyncio.run(scenario())
    integrity = manager.status()["delivery_integrity"]
    assert integrity["status"] == "CLEAN"
    assert integrity["order_book"]["received"] == 1
    assert integrity["order_book"]["enqueued"] == 1
    assert integrity["order_book"]["processed"] == 1
    assert integrity["order_book"]["loss_detected"] is False
    assert integrity["trades"]["received"] == 1
    assert integrity["trades"]["enqueued"] == 1
    assert integrity["trades"]["processed"] == 1
    assert integrity["trades"]["delivery_complete"] is True


def test_delivery_integrity_distinguishes_coalesced_book_snapshots_from_trade_loss():
    manager = FuturesMarketDataManager(
        FakeBroker(), lambda event: None, queue_capacity=1,
        max_queue_depth_for_ready=1,
    )
    manager.symbols = ("RIH7@RTSX",)

    async def scenario():
        await manager._enqueue({
            "event_type": "ORDER_BOOK", "symbol": "RIH7@RTSX",
            "received_monotonic": time.monotonic(), "snapshot_id": 1,
        }, replaceable=True)
        await manager._enqueue({
            "event_type": "ORDER_BOOK", "symbol": "RIH7@RTSX",
            "received_monotonic": time.monotonic(), "snapshot_id": 2,
        }, replaceable=True)
        consumer = asyncio.create_task(manager._consume())
        try:
            await asyncio.wait_for(manager.queue.join(), timeout=1.0)
        finally:
            manager._stop.set()
            consumer.cancel()
            try:
                await consumer
            except asyncio.CancelledError:
                pass

    asyncio.run(scenario())
    book = manager.status()["delivery_integrity"]["order_book"]
    assert book["received"] == 2
    assert book["enqueued"] == 2
    assert book["processed"] == 1
    assert book["intentional_snapshot_replacements"] == 1
    assert book["pending"] == 0
    assert book["loss_detected"] is False


def test_trade_queue_saturation_is_reported_as_unenqueued_data():
    from app.market_data import MarketDataQueueSaturated

    manager = FuturesMarketDataManager(
        FakeBroker(), lambda event: None,
        queue_capacity=1, max_queue_depth_for_ready=1, queue_put_timeout_sec=0.01,
    )
    manager.symbols = ("RIH7@RTSX",)

    async def scenario():
        await manager._enqueue({
            "event_type": "INSTRUMENT_TRADE", "symbol": "RIH7@RTSX",
            "received_monotonic": time.monotonic(),
        }, replaceable=False)
        try:
            await manager._enqueue({
                "event_type": "INSTRUMENT_TRADE", "symbol": "RIH7@RTSX",
                "received_monotonic": time.monotonic(),
            }, replaceable=False)
        except MarketDataQueueSaturated:
            pass
        else:
            raise AssertionError("a saturated trade queue must fail closed")

    asyncio.run(scenario())
    trades = manager.status()["delivery_integrity"]["trades"]
    assert trades["received"] == 2
    assert trades["enqueued"] == 1
    assert trades["not_enqueued"] == 1
    assert trades["queue_saturated"] == 1
    assert trades["loss_detected"] is True

def test_enqueue_assigns_per_symbol_sequence_without_fabricating_receive_time():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = ("RIH7@RTSX",)
    clock = 123.456

    async def scenario():
        await manager._enqueue({
            "event_type": "INSTRUMENT_TRADE",
            "symbol": "RIH7@RTSX",
            "received_monotonic": clock,
            "trade_id": "one",
        }, replaceable=False)
        await manager._enqueue({
            "event_type": "INSTRUMENT_TRADE",
            "symbol": "RIH7@RTSX",
            "received_monotonic": clock,
            "trade_id": "two",
        }, replaceable=False)
        first = manager.queue.get_nowait()
        second = manager.queue.get_nowait()
        assert first["received_monotonic"] == clock
        assert second["received_monotonic"] == clock
        assert first["receive_sequence"] == 1
        assert second["receive_sequence"] == 2

    asyncio.run(scenario())


class RejectHandshakeWebSocket(FakeWebSocket):
    async def recv(self):
        if not self.handshake_sent:
            self.handshake_sent = True
            return json.dumps({"type": "ERROR", "error": "unauthorized"})
        await asyncio.Future()


def test_reconnect_refreshes_jwt_only_after_explicit_handshake_rejection(monkeypatch):
    sockets = [RejectHandshakeWebSocket(), FakeWebSocket()]
    calls = []

    def fake_connect(url, extra_headers=None, ping_interval=None, ping_timeout=None, open_timeout=None, ssl=None):
        socket = sockets[len(calls)]
        calls.append({"headers": extra_headers, "socket": socket})
        return FakeConnection(socket)

    monkeypatch.setattr("app.market_data.websockets.connect", fake_connect)
    broker = FakeBroker()
    manager = FuturesMarketDataManager(broker, lambda event: None)

    async def scenario():
        await manager.start(["RIH7@RTSX"])
        for _ in range(2500):
            if broker.connect_calls and manager.status()["status"] == "RUNNING":
                break
            await asyncio.sleep(0.001)
        assert broker.connect_calls == 1
        assert len(calls) == 2
        assert calls[0]["headers"] == {"Authorization": "test-jwt"}
        assert calls[1]["headers"] == {"Authorization": "refreshed-jwt"}
        assert manager.status()["connected"] is True
        await manager.stop()

    asyncio.run(scenario())


def test_symbol_readiness_stays_blocked_until_full_order_book_snapshot():
    symbol = "RIH7@RTSX"
    healthy_symbol = "SiH7@RTSX"
    broker = FakeBroker()
    manager = FuturesMarketDataManager(broker, lambda event: None)
    manager.symbols = (symbol, healthy_symbol)
    manager._connected = True
    manager._reset_subscription_diagnostics()
    for kind in ("ORDER_BOOK", "INSTRUMENT_TRADES"):
        manager._subscription_requested[kind].update(manager.symbols)
    now = time.monotonic()
    manager._symbol_event_monotonic = {
        item: {"order_book": now, "trades": now}
        for item in manager.symbols
    }
    broker._order_book_snapshot_required.add(symbol)

    blocked = manager.status()
    symbol_status = blocked["symbol_health"][symbol]
    assert symbol_status["ready_for_paper"] is False
    assert "ORDER_BOOK_FULL_SNAPSHOT_REQUIRED" in symbol_status["readiness_reasons"]
    assert symbol_status["order_book"]["full_snapshot_required"] is True
    assert blocked["symbol_health"][healthy_symbol]["ready_for_paper"] is True
    assert blocked["ready_for_paper"] is False

    # Only the parser's full-snapshot acceptance clears this contract's gate.
    broker._order_book_snapshot_required.discard(symbol)
    recovered = manager.status()
    assert all(
        recovered["symbol_health"][item]["ready_for_paper"]
        for item in manager.symbols
    )
    assert recovered["ready_for_paper"] is True

def test_market_status_exposes_websocket_connection_attempts_and_uptime():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager._connection_attempts = 4
    manager._connected = True
    manager._connection_started_monotonic = time.monotonic() - 3.0
    diagnostics = manager.status()["connection_diagnostics"]
    assert diagnostics["attempts"] == 4
    assert diagnostics["reconnects"] == 3
    assert diagnostics["current_uptime_sec"] >= 3.0
    assert diagnostics["connected_since_elapsed_sec"] >= 3.0
    assert diagnostics["last_disconnect_age_sec"] is None


def test_notify_disconnect_resets_per_symbol_accepted_counts_for_new_connection():
    symbol = "RIH7@RTSX"
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = (symbol,)
    manager._connected = True
    manager._symbol_event_monotonic = {
        symbol: {"order_book": time.monotonic(), "trades": time.monotonic()}
    }
    manager._symbol_processed_counts = {
        symbol: {"order_book": 12, "trades": 7}
    }
    manager._consumer_queue_lag = {
        symbol: {"trades": {"samples": 12, "throughput_events_per_sec": 4.0}}
    }
    manager._consumer_processing_time = {
        symbol: {"trades": {"samples": 9, "throughput_events_per_sec": 3.0}}
    }

    async def scenario():
        await manager._notify_disconnect()
        status = manager.status()
        health = status["symbol_health"][symbol]
        assert health["counts"]["processed_order_book"] == 0
        assert health["counts"]["processed_trades"] == 0
        assert health["order_book"]["age_sec"] is None
        assert health["trades"]["age_sec"] is None
        assert health["consumer_queue_lag"] == {}
        assert health["consumer_processing_time"] == {}

    asyncio.run(scenario())


def test_old_async_callback_cannot_repopulate_consumer_metrics_after_reconnect():
    entered = asyncio.Event()
    release = asyncio.Event()

    async def on_event(event):
        entered.set()
        await release.wait()

    manager = FuturesMarketDataManager(FakeBroker(), on_event)
    manager.symbols = ( "SIH7@RTSX", )

    async def scenario():
        consumer = asyncio.create_task(manager._consume())
        try:
            await manager._enqueue({
                "event_type": "INSTRUMENT_TRADE",
                "symbol": "SIH7@RTSX",
                "received_monotonic": time.monotonic(),
            }, replaceable=False)
            await asyncio.wait_for(entered.wait(), timeout=1.0)
            await manager._notify_disconnect()
            release.set()
            await asyncio.wait_for(manager.queue.join(), timeout=1.0)
            health = manager.status()["symbol_health"]["SIH7@RTSX"]
            assert health["consumer_queue_lag"] == {}
            assert health["consumer_processing_time"] == {}
        finally:
            release.set()
            manager._stop.set()
            consumer.cancel()
            try:
                await consumer
            except asyncio.CancelledError:
                pass

    asyncio.run(scenario())


def test_aggregate_freshness_summary_exposes_one_stale_symbol_even_when_global_feed_is_fresh():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager._connected = True
    manager.symbols = ("CRH7@RTSX", "SIH7@RTSX")
    _mark_all_subscriptions_requested(manager)
    now = time.monotonic()
    manager._last_event_monotonic = {"order_book": now, "trades": now}
    manager._symbol_event_monotonic = {
        "CRH7@RTSX": {"order_book": now, "trades": now},
        "SIH7@RTSX": {"order_book": now, "trades": now - 10.0},
    }

    status = manager.status()
    summary = status["symbol_summary"]

    # The global last-event clock can still look fresh because CRH7 is active.
    assert status["feed_health"]["trades"]["fresh"] is True
    assert summary["state"] == "PARTIALLY_FRESH"
    assert summary["symbols_total"] == 2
    assert summary["symbols_with_fresh_order_book"] == 2
    assert summary["symbols_with_fresh_trades"] == 1
    assert summary["symbols_with_both_feeds_fresh"] == 1
    assert summary["symbols_not_fresh"] == ["SIH7@RTSX"]
    assert summary["symbols_ready_for_paper"] == 1
    assert status["ready_for_paper"] is False


def test_symbol_freshness_summary_does_not_claim_ready_when_no_symbol_is_configured():
    status = FuturesMarketDataManager(FakeBroker(), lambda event: None).status()
    assert status["symbol_summary"]["state"] == "NO_SYMBOLS"
    assert status["symbol_summary"]["symbols_total"] == 0
    assert status["symbol_summary"]["symbols_with_both_feeds_fresh"] == 0



def test_consumer_queue_lag_reports_observed_throughput(monkeypatch):
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = ("SIH7@RTSX",)
    clock = iter((200.0, 203.0, 205.0))
    monkeypatch.setattr("app.market_data.time.monotonic", lambda: next(clock))

    manager._record_consumer_queue_lag("SIH7@RTSX", "trades", 0.002)
    manager._record_consumer_queue_lag("SIH7@RTSX", "trades", 0.003)

    metrics = manager.status()["symbol_health"]["SIH7@RTSX"]["consumer_queue_lag"]["trades"]
    assert metrics["samples"] == 2
    assert metrics["observed_elapsed_sec"] == 3.0
    assert metrics["throughput_events_per_sec"] == 0.667
    assert not any(key.startswith("_") for key in metrics)


def test_explicit_stream_restart_resets_per_symbol_consumer_diagnostics():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager._consumer_queue_lag = {
        "SIH7@RTSX": {"trades": {"samples": 12, "throughput_events_per_sec": 4.0}}
    }
    manager._consumer_processing_time = {
        "SIH7@RTSX": {"trades": {"samples": 9, "throughput_events_per_sec": 3.0}}
    }

    async def waiting_stream():
        await asyncio.Future()

    async def scenario():
        manager._run_stream = waiting_stream
        await manager.start(["SIH7@RTSX"])
        try:
            health = manager.status()["symbol_health"]["SIH7@RTSX"]
            assert health["consumer_queue_lag"] == {}
            assert health["consumer_processing_time"] == {}
        finally:
            await manager.stop()

    asyncio.run(scenario())
