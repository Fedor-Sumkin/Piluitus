import asyncio

from app.runtime import FuturesRuntime


SYMBOLS = ("RIH7@RTSX", "SIH7@RTSX")


class _MarketManager:
    def status(self):
        clean_report = {
            "received": 10, "enqueued": 10, "processed": 10,
            "not_enqueued": 0, "stale_dropped": 0, "session_dropped": 0,
            "processing_rejected": 0, "processing_errors": 0,
            "queue_saturated": 0, "pending": 0, "loss_events": 0,
            "delivery_complete": True,
        }
        return {
            "status": "RUNNING", "connected": True, "queue_depth": 0,
            "symbol_health": {
                symbol: {"ready_for_paper": True} for symbol in SYMBOLS
            },
            "delivery_integrity": {
                "status": "CLEAN",
                "order_book": dict(clean_report),
                "trades": dict(clean_report),
            },
        }


def _runtime(tmp_path):
    runtime = FuturesRuntime(
        paper_config={"enabled": False},
        market_data_config={
            "paper_state_database_path": str(tmp_path / "paper.sqlite3"),
            "research_journal_path": str(tmp_path / "research.sqlite3"),
            "paper_soak_duration_sec": 10,
            "paper_soak_sample_interval_sec": 5,
            "paper_soak_max_sample_gap_sec": 10,
        },
    )
    runtime.research_journal.start()
    runtime.market_manager = _MarketManager()
    runtime._paper_readiness = lambda: {
        "status": "READY_FOR_EXPLICIT_START",
        "market_data_ready": True,
        "ready_contract_count": 2,
        "contracts": [
            {"symbol": symbol, "ready": True, "selected_for_paper": True}
            for symbol in SYMBOLS
        ],
    }
    runtime.paper_worker.start(
        armed=True,
        readiness={
            "status": "READY_FOR_EXPLICIT_START",
            "enabled": True,
            "ready_contract_count": 2,
        },
        processor=lambda item: {"status": "NOOP"},
        position_manager=lambda item: {"status": "NO_OPEN_POSITION"},
        started_at="2026-12-15T10:00:00+00:00",
    )
    return runtime


def test_runtime_starts_and_stops_explicit_soak_without_starting_or_routing_orders(tmp_path):
    runtime = _runtime(tmp_path)

    async def scenario():
        started = await runtime.start_paper_soak()
        assert started["status"] == "RUNNING"
        assert started["symbols"] == list(SYMBOLS)
        assert runtime.paper_worker.status()["running"] is True
        assert started["delivery"]["order_book"]["processed"] == 10
        await asyncio.to_thread(runtime.research_journal.queue.join)
        import sqlite3
        connection = sqlite3.connect(str(runtime.research_journal._shard_path(1)))
        try:
            rows = connection.execute(
                "SELECT payload_json FROM system_metrics "
                "WHERE component = 'FUTURES_PAPER_SOAK_SAMPLE'"
            ).fetchall()
        finally:
            connection.close()
        assert len(rows) == 1
        import json
        sample = json.loads(rows[0][0])
        assert sample["sample_number"] == 1
        assert sample["contract_readiness"]["ready_contract_count"] == 2
        assert sample["market_data"]["delivery_integrity"]["status"] == "CLEAN"
        assert sample["paper"]["activity"]["execution_routed"] is False

        stopped = await runtime.stop_paper_soak()
        assert stopped["status"] == "STOPPED"
        assert stopped["reasons"] == ["PAPER_SOAK_STOPPED_BEFORE_COMPLETION"]
        assert runtime.paper_worker.status()["running"] is True

    asyncio.run(scenario())


def test_runtime_refuses_soak_without_two_ready_selected_contracts(tmp_path):
    runtime = _runtime(tmp_path)
    runtime._paper_readiness = lambda: {
        "status": "READY_FOR_EXPLICIT_START",
        "ready_contract_count": 1,
        "contracts": [
            {"symbol": SYMBOLS[0], "ready": True, "selected_for_paper": True},
        ],
    }

    async def scenario():
        try:
            await runtime.start_paper_soak()
        except RuntimeError as exc:
            assert str(exc) == "PAPER_SOAK_MINIMUM_CONTRACTS_NOT_MET"
        else:
            raise AssertionError("soak must require at least two ready contracts")
        assert runtime._paper_soak_monitor.status()["status"] == "IDLE"

    asyncio.run(scenario())



def test_runtime_refuses_soak_without_running_diagnostic_journal(tmp_path):
    runtime = _runtime(tmp_path)
    closed = runtime.research_journal.close(timeout_sec=15)
    assert closed["running"] is False

    async def scenario():
        try:
            await runtime.start_paper_soak()
        except RuntimeError as exc:
            assert str(exc) == "PAPER_SOAK_DIAGNOSTIC_JOURNAL_NOT_RUNNING"
        else:
            raise AssertionError("soak must require a running diagnostic journal")
        assert runtime._paper_soak_monitor.status()["status"] == "IDLE"

    asyncio.run(scenario())


def test_runtime_fails_soak_when_sample_cannot_be_persisted(tmp_path):
    runtime = _runtime(tmp_path)
    runtime.research_journal.record_system_metrics = lambda component, payload: False

    async def scenario():
        result = await runtime.start_paper_soak()
        assert result["status"] == "FAILED"
        assert result["reasons"] == ["SOAK_DIAGNOSTIC_JOURNAL_ENQUEUE_FAILED"]

    asyncio.run(scenario())
