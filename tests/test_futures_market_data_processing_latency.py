"""Tests for bounded per-symbol market-data consumer processing diagnostics."""
import asyncio
import time

from app.market_data import FuturesMarketDataManager


class FakeBroker:
    jwt_token = "test-jwt"


def test_consumer_processing_time_is_tracked_per_symbol_and_feed():
    seen = []

    def on_event(event):
        time.sleep(0.004)
        seen.append((event["symbol"], event["event_type"]))

    manager = FuturesMarketDataManager(FakeBroker(), on_event)
    manager.symbols = ("SIH7@RTSX", "CRH7@RTSX")

    async def scenario():
        consumer = asyncio.create_task(manager._consume())
        try:
            for symbol, event_type in (
                ("SIH7@RTSX", "ORDER_BOOK"),
                ("SIH7@RTSX", "INSTRUMENT_TRADE"),
                ("CRH7@RTSX", "INSTRUMENT_TRADE"),
            ):
                await manager._enqueue({
                    "event_type": event_type,
                    "symbol": symbol,
                    "received_monotonic": time.monotonic(),
                }, replaceable=event_type == "ORDER_BOOK")
            await asyncio.wait_for(manager.queue.join(), timeout=1.0)
        finally:
            manager._stop.set()
            consumer.cancel()
            try:
                await consumer
            except asyncio.CancelledError:
                pass

    asyncio.run(scenario())
    health = manager.status()["symbol_health"]
    assert len(seen) == 3
    assert health["SIH7@RTSX"]["consumer_processing_time"]["order_book"]["samples"] == 1
    assert health["SIH7@RTSX"]["consumer_processing_time"]["trades"]["samples"] == 1
    assert health["CRH7@RTSX"]["consumer_processing_time"]["trades"]["samples"] == 1
    assert "order_book" not in health["CRH7@RTSX"]["consumer_processing_time"]
    for symbol in ("SIH7@RTSX", "CRH7@RTSX"):
        for metrics in health[symbol]["consumer_processing_time"].values():
            assert metrics["min_sec"] >= 0
            assert metrics["max_sec"] >= metrics["min_sec"]
            assert metrics["last_sec"] >= 0


def test_async_consumer_callback_duration_includes_awaited_work():
    async def on_event(event):
        await asyncio.sleep(0.05)

    manager = FuturesMarketDataManager(FakeBroker(), on_event)
    manager.symbols = ("SIH7@RTSX",)

    async def scenario():
        consumer = asyncio.create_task(manager._consume())
        try:
            await manager._enqueue({
                "event_type": "INSTRUMENT_TRADE",
                "symbol": "SIH7@RTSX",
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
    metrics = manager.status()["symbol_health"]["SIH7@RTSX"][
        "consumer_processing_time"
    ]["trades"]
    assert metrics["samples"] == 1
    assert metrics["last_sec"] >= 0.02
    assert metrics["processed"] == 1
    assert sum(metrics["latency_buckets"].values()) == 1
    bucket_upper_bounds = {
        "le_1ms": 0.001, "le_5ms": 0.005, "le_10ms": 0.01,
        "le_50ms": 0.05, "le_100ms": 0.1, "le_500ms": 0.5,
        "gt_500ms": None,
    }
    assert metrics["p95_bucket"] in bucket_upper_bounds
    assert metrics["p95_upper_bound_sec"] == bucket_upper_bounds[metrics["p95_bucket"]]



def test_consumer_processing_diagnostics_count_rejections_and_errors():
    calls = 0

    def on_event(event):
        nonlocal calls
        calls += 1
        if calls == 1:
            return False
        raise RuntimeError("expected test callback failure")

    manager = FuturesMarketDataManager(FakeBroker(), on_event)
    manager.symbols = ("SIH7@RTSX",)

    async def scenario():
        consumer = asyncio.create_task(manager._consume())
        try:
            for _ in range(2):
                await manager._enqueue({
                    "event_type": "INSTRUMENT_TRADE",
                    "symbol": "SIH7@RTSX",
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
    metrics = manager.status()["symbol_health"]["SIH7@RTSX"][
        "consumer_processing_time"
    ]["trades"]
    assert metrics["samples"] == 2
    assert metrics["rejected"] == 1
    assert metrics["error"] == 1
    assert metrics["processed"] == 0
    assert sum(metrics["latency_buckets"].values()) == 2



def test_consumer_processing_reports_observed_throughput(monkeypatch):
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = ("SIH7@RTSX",)
    clock = iter((100.0, 102.0, 105.0, 108.0))
    monkeypatch.setattr("app.market_data.time.monotonic", lambda: next(clock))

    manager._record_consumer_processing_time("SIH7@RTSX", "trades", 0.002, "PROCESSED")
    manager._record_consumer_processing_time("SIH7@RTSX", "trades", 0.003, "PROCESSED")
    manager._record_consumer_processing_time("SIH7@RTSX", "trades", 0.004, "PROCESSED")

    metrics = manager.status()["symbol_health"]["SIH7@RTSX"][
        "consumer_processing_time"
    ]["trades"]
    assert metrics["samples"] == 3
    assert metrics["observed_elapsed_sec"] == 5.0
    assert metrics["throughput_events_per_sec"] == 0.6
    assert not any(key.startswith("_") for key in metrics)


def test_consumer_queue_depth_diagnostics_track_average_and_high_watermark():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = ("SIH7@RTSX",)

    manager._record_consumer_queue_depth("SIH7@RTSX", "trades", 3)
    manager._record_consumer_queue_depth("SIH7@RTSX", "trades", 0)
    manager._record_consumer_queue_depth("SIH7@RTSX", "trades", 6)

    metrics = manager.status()["symbol_health"]["SIH7@RTSX"][
        "consumer_queue_lag"
    ]["trades"]
    assert metrics["queue_depth_samples"] == 3
    assert metrics["pending_events_last"] == 6
    assert metrics["pending_events_max"] == 6
    assert metrics["pending_events_avg"] == 3.0
    assert not any(key.startswith("_") for key in metrics)


def test_consumer_queue_depth_diagnostics_ignore_invalid_values():
    manager = FuturesMarketDataManager(FakeBroker(), lambda event: None)
    manager.symbols = ("SIH7@RTSX",)

    for value in (-1, 1.5, True, "2"):
        manager._record_consumer_queue_depth("SIH7@RTSX", "trades", value)

    assert manager.status()["symbol_health"]["SIH7@RTSX"][
        "consumer_queue_lag"
    ] == {}

