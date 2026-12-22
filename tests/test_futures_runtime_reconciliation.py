import asyncio

import pytest

from app.runtime import FuturesRuntime


class FakeFinam:
    async def discover_accounts(self):
        return "DEMO-ACCOUNT"

    async def get_account(self, account_id):
        assert account_id == "DEMO-ACCOUNT"
        return {"positions": []}

    async def get_orders(self, account_id):
        assert account_id == "DEMO-ACCOUNT"
        return {"orders": []}


def test_runtime_performs_read_only_account_reconciliation_and_persists_audit(tmp_path):
    async def scenario():
        runtime = FuturesRuntime(
            market_data_config={
                "paper_state_database_path": str(tmp_path / "paper.sqlite3"),
                "diagnostics_storage_path": "",
            },
        )
        runtime.broker = FakeFinam()
        runtime._connected = True
        try:
            result = await runtime.reconcile_account()
            assert result["status"] == "CONSISTENT"
            assert result["trusted"] is True
            assert result["snapshot_complete"] is True
            assert result["account_scope"] == "MATCHED"
            assert result["consistent"] is True
            assert result["read_only"] is True
            assert result["state_repair_performed"] is False
            assert result["order_actions_performed"] is False
            history = runtime.paper_state.reconciliation_history(limit=5)
            assert len(history) == 1
            assert history[0]["trusted"] is True
            assert history[0]["consistent"] is True
        finally:
            await runtime.close()

        restarted = FuturesRuntime(
            market_data_config={
                "paper_state_database_path": str(tmp_path / "paper.sqlite3"),
                "diagnostics_storage_path": "",
            },
        )
        try:
            restored = restarted.status()["paper"]["account_reconciliation"]
            assert restored["audit_id"] == result["audit_id"]
            assert restored["status"] == "CONSISTENT"
            assert restored["trusted"] is True
            assert restored["consistent"] is True
            assert restored["restored_from_history"] is True
            assert restored["freshness"] == "HISTORICAL_REQUIRES_NEW_RECONCILIATION"
        finally:
            await restarted.close()

    asyncio.run(scenario())


def test_account_discovery_transport_failure_is_sanitized_and_persisted(tmp_path):
    class FailingDiscoveryFinam(FakeFinam):
        def __init__(self):
            self.account_reads = 0
            self.order_reads = 0

        async def discover_accounts(self):
            raise RuntimeError("sensitive-session-payload")

        async def get_account(self, account_id):
            self.account_reads += 1
            raise AssertionError("account read must not follow failed discovery")

        async def get_orders(self, account_id):
            self.order_reads += 1
            raise AssertionError("order read must not follow failed discovery")

    async def scenario():
        runtime = FuturesRuntime(
            market_data_config={
                "paper_state_database_path": str(tmp_path / "paper.sqlite3"),
                "diagnostics_storage_path": "",
            },
        )
        finam = FailingDiscoveryFinam()
        runtime.broker = finam
        runtime._connected = True
        before = runtime.paper_state.export_state()
        try:
            result = await runtime.reconcile_account()
            assert result["status"] == "BLOCKED"
            assert result["trusted"] is False
            assert result["consistent"] is False
            assert result["source"] == "FINAM_ACCOUNT_DISCOVERY"
            assert result["snapshot_complete"] is False
            assert result["reasons"] == ["FINAM_ACCOUNT_DISCOVERY_FAILED:RuntimeError"]
            assert "sensitive-session-payload" not in repr(result)
            assert result["read_only"] is True
            assert result["state_repair_performed"] is False
            assert result["order_actions_performed"] is False
            assert finam.account_reads == 0
            assert finam.order_reads == 0
            assert runtime.paper_state.export_state() == before
            history = runtime.paper_state.reconciliation_history(limit=5)
            assert len(history) == 1
            assert history[0]["source"] == "FINAM_ACCOUNT_DISCOVERY"
            assert history[0]["trusted"] is False
            assert history[0]["consistent"] is False
            assert history[0]["reasons"] == ("FINAM_ACCOUNT_DISCOVERY_FAILED:RuntimeError",)
            assert runtime.status()["paper"]["account_reconciliation"]["audit_id"] == result["audit_id"]
        finally:
            await runtime.close()

        restarted = FuturesRuntime(
            market_data_config={
                "paper_state_database_path": str(tmp_path / "paper.sqlite3"),
                "diagnostics_storage_path": "",
            },
        )
        try:
            restored = restarted.status()["paper"]["account_reconciliation"]
            assert restored["source"] == "FINAM_ACCOUNT_DISCOVERY"
            assert restored["snapshot_complete"] is False
            assert restored["account_scope"] == "BLOCKED"
            assert restored["restored_from_history"] is True
            assert restored["freshness"] == "HISTORICAL_REQUIRES_NEW_RECONCILIATION"
        finally:
            await restarted.close()

    asyncio.run(scenario())


@pytest.mark.parametrize(
    ("discovered", "expected_reason"),
    [
        (["DEMO-ACCOUNT", "OTHER-ACCOUNT"], "FINAM_ACCOUNT_ID_AMBIGUOUS_OR_INVALID"),
        ({"account_id": "DEMO-ACCOUNT"}, "FINAM_ACCOUNT_ID_AMBIGUOUS_OR_INVALID"),
        (True, "FINAM_ACCOUNT_ID_AMBIGUOUS_OR_INVALID"),
        ("   ", "FINAM_ACCOUNT_ID_EMPTY"),
        (None, "FINAM_ACCOUNT_ID_AMBIGUOUS_OR_INVALID"),
    ],
)
def test_account_discovery_requires_one_unambiguous_identifier(
    tmp_path, discovered, expected_reason,
):
    class AmbiguousDiscoveryFinam(FakeFinam):
        def __init__(self):
            self.account_reads = 0
            self.order_reads = 0

        async def discover_accounts(self):
            return discovered

        async def get_account(self, account_id):
            self.account_reads += 1
            raise AssertionError("account read must not follow invalid discovery")

        async def get_orders(self, account_id):
            self.order_reads += 1
            raise AssertionError("order read must not follow invalid discovery")

    async def scenario():
        runtime = FuturesRuntime(
            market_data_config={
                "paper_state_database_path": str(tmp_path / "paper.sqlite3"),
                "diagnostics_storage_path": "",
            },
        )
        finam = AmbiguousDiscoveryFinam()
        runtime.broker = finam
        runtime._connected = True
        try:
            result = await runtime.reconcile_account()
            assert result["status"] == "BLOCKED"
            assert result["trusted"] is False
            assert result["consistent"] is False
            assert result["reasons"] == [expected_reason]
            assert result["snapshot_complete"] is False
            assert finam.account_reads == 0
            assert finam.order_reads == 0
            history = runtime.paper_state.latest_reconciliation()
            assert history is not None
            assert history["source"] == "FINAM_ACCOUNT_DISCOVERY"
            assert history["reasons"] == (expected_reason,)
        finally:
            await runtime.close()

    asyncio.run(scenario())


def test_runtime_refuses_account_reconciliation_without_finam_authentication(tmp_path):
    async def scenario():
        runtime = FuturesRuntime(
            market_data_config={
                "paper_state_database_path": str(tmp_path / "paper.sqlite3"),
                "diagnostics_storage_path": "",
            },
        )
        with pytest.raises(RuntimeError, match="authentication"):
            await runtime.reconcile_account()
        await runtime.close()

    asyncio.run(scenario())


def test_latest_reconciliation_returns_newest_event_after_restart(tmp_path):
    from datetime import datetime, timedelta, timezone

    from futures.portfolio_state import FuturesPaperStateStore

    path = tmp_path / "history.sqlite3"
    store = FuturesPaperStateStore(path)
    first = datetime.now(timezone.utc)
    first_id = store.record_reconciliation(
        source="FINAM_READ_ONLY", trusted=True, consistent=True,
        reasons=(), observed_at=first, attempted_at=first,
    )
    second = first + timedelta(seconds=1)
    second_id = store.record_reconciliation(
        source="FINAM_READ_ONLY", trusted=False, consistent=False,
        reasons=("POSITION_MISMATCH:SI-3.27@RTSX",),
        observed_at=second, attempted_at=second,
    )

    reopened = FuturesPaperStateStore(path)
    latest = reopened.latest_reconciliation()
    assert latest is not None
    assert latest["id"] == second_id
    assert latest["id"] != first_id
    assert latest["trusted"] is False
    assert latest["consistent"] is False
    assert latest["reasons"] == ("POSITION_MISMATCH:SI-3.27@RTSX",)


def test_runtime_audits_paper_ledger_on_startup_and_blocks_bad_state(tmp_path):
    import sqlite3

    from futures.portfolio_state import FuturesPaperStateStore

    path = tmp_path / "paper.sqlite3"
    store = FuturesPaperStateStore(path)
    with sqlite3.connect(path) as db:
        db.execute("UPDATE account SET fees_total='99' WHERE singleton=1")

    runtime = FuturesRuntime(
        paper_config={
            "enabled": True,
            "starting_equity": "50000",
            "risk_per_trade_pct": "0.01",
            "max_daily_loss_pct": "0.03",
            "max_margin_utilization_pct": "0.25",
            "max_consecutive_losses": 5,
            "max_open_positions": 2,
            "fees": {
                "SI-3.27@RTSX": {
                    "currency": "RUB",
                    "fee_scope": "FINAM_CLIENT_ACTUAL", "source_url": "https://example.test/finam-client-tariff.pdf", "effective_from": "2026-01-01", "round_trip_per_contract": "0.90",
                    "execution_per_contract": "0.45",
                    "exit_per_contract": "0.45",
                    "source": "TEST_VERIFIED_TARIFF",
                    "verified": True,
                }
            },
        },
        market_data_config={
            "paper_state_database_path": str(path),
            "diagnostics_storage_path": "",
        },
    )
    try:
        paper = runtime.status()["paper"]
        assert paper["ledger_audit"]["available"] is True
        assert paper["ledger_audit"]["consistent"] is False
        assert any("ACCOUNT_FEES_MISMATCH" in x for x in paper["ledger_audit"]["issues"])
        assert paper["readiness"]["status"] == "BLOCKED"
        assert paper["readiness"]["ready_contract_count"] == 0
        assert "PAPER_LEDGER_INCONSISTENT" in paper["readiness"]["reasons"]
    finally:
        asyncio.run(runtime.close())


def test_account_read_failure_is_incomplete_and_never_claims_matched_scope(tmp_path):
    class FailingAccountReadFinam(FakeFinam):
        def __init__(self):
            self.orders_reads = 0

        async def get_account(self, account_id):
            raise TimeoutError("sensitive-account-response")

        async def get_orders(self, account_id):
            self.orders_reads += 1
            raise AssertionError("orders must not be read after account endpoint failure")

    async def scenario():
        database = tmp_path / "paper.sqlite3"
        runtime = FuturesRuntime(
            market_data_config={
                "paper_state_database_path": str(database),
                "diagnostics_storage_path": "",
            },
        )
        finam = FailingAccountReadFinam()
        runtime.broker = finam
        runtime._connected = True
        before = runtime.paper_state.export_state()
        try:
            result = await runtime.reconcile_account()
            assert result["status"] == "BLOCKED"
            assert result["trusted"] is False
            assert result["consistent"] is False
            assert result["source"] == "FINAM_READ_ONLY"
            assert result["account_scope"] == "BLOCKED"
            assert result["snapshot_complete"] is False
            assert "SNAPSHOT_INCOMPLETE" in result["reasons"]
            assert "FINAM_ACCOUNT_READ_FAILED:TimeoutError" in result["snapshot_reasons"]
            assert "sensitive-account-response" not in repr(result)
            assert result["read_only"] is True
            assert result["state_repair_performed"] is False
            assert result["order_actions_performed"] is False
            assert finam.orders_reads == 0
            assert runtime.paper_state.export_state() == before
            history = runtime.paper_state.reconciliation_history(limit=1)
            assert len(history) == 1
            assert history[0]["source"] == "FINAM_READ_ONLY"
            assert "SNAPSHOT_INCOMPLETE" in history[0]["reasons"]
        finally:
            await runtime.close()

        restarted = FuturesRuntime(
            market_data_config={
                "paper_state_database_path": str(database),
                "diagnostics_storage_path": "",
            },
        )
        try:
            restored = restarted.status()["paper"]["account_reconciliation"]
            assert restored["snapshot_complete"] is False
            assert restored["account_scope"] == "BLOCKED"
            assert restored["restored_from_history"] is True
        finally:
            await restarted.close()

    asyncio.run(scenario())


def test_runtime_blocks_and_persists_wrong_finam_account_scope(tmp_path):
    class WrongAccountFinam(FakeFinam):
        async def get_account(self, account_id):
            assert account_id == "DEMO-ACCOUNT"
            return {"account_id": "OTHER-ACCOUNT", "positions": []}

    async def scenario():
        runtime = FuturesRuntime(
            market_data_config={
                "paper_state_database_path": str(tmp_path / "paper.sqlite3"),
                "diagnostics_storage_path": "",
            },
        )
        runtime.broker = WrongAccountFinam()
        runtime._connected = True
        try:
            result = await runtime.reconcile_account()
            assert result["status"] == "BLOCKED"
            assert result["trusted"] is False
            assert result["consistent"] is False
            assert result["account_scope"] == "BLOCKED"
            assert result["snapshot_complete"] is False
            assert "ACCOUNT_ID_MISMATCH:ACCOUNT_RESPONSE" in result["reasons"]
            history = runtime.paper_state.latest_reconciliation()
            assert history is not None
            assert history["trusted"] is False
            assert history["consistent"] is False
        finally:
            await runtime.close()

    asyncio.run(scenario())




def test_runtime_blocks_and_persists_snapshot_when_jwt_rotates_mid_read(tmp_path):
    class RotatingSessionFinam(FakeFinam):
        def __init__(self):
            self.jwt_token = "jwt-old"
            self._account_id_jwt = "jwt-old"
            self.account_id = "DEMO-ACCOUNT"
            self.orders_calls = 0

        async def get_account(self, account_id):
            assert account_id == "DEMO-ACCOUNT"
            self.jwt_token = "jwt-new"
            return {"positions": []}

        async def get_orders(self, account_id):
            self.orders_calls += 1
            raise AssertionError("orders must not be fetched after session rotation")

    async def scenario():
        runtime = FuturesRuntime(
            market_data_config={
                "paper_state_database_path": str(tmp_path / "paper.sqlite3"),
                "diagnostics_storage_path": "",
            },
        )
        finam = RotatingSessionFinam()
        runtime.broker = finam
        runtime._connected = True
        try:
            result = await runtime.reconcile_account()
            assert result["status"] == "BLOCKED"
            assert result["trusted"] is False
            assert result["consistent"] is False
            assert result["account_scope"] == "BLOCKED"
            assert result["snapshot_complete"] is False
            assert "FINAM_SESSION_CHANGED_DURING_SNAPSHOT" in result["reasons"]
            history = runtime.paper_state.latest_reconciliation()
            assert history is not None
            assert history["trusted"] is False
            assert history["consistent"] is False
            assert finam.orders_calls == 0
        finally:
            await runtime.close()

    asyncio.run(scenario())


def test_finampaper_mismatch_is_diagnostic_and_never_mutates_local_paper_ledger(tmp_path):
    from datetime import date
    from decimal import Decimal

    from futures.contracts import FuturesContractSpec
    from futures.paper_execution import FuturesPaperExecutionReport, FuturesPaperFill
    from futures.paper_service import FuturesPaperExecutionService

    async def scenario():
        runtime = FuturesRuntime(
            market_data_config={
                "paper_state_database_path": str(tmp_path / "paper.sqlite3"),
                "diagnostics_storage_path": "",
            },
        )
        spec = FuturesContractSpec(
            symbol="SI-3.27@RTSX", exchange="RTSX", currency="RUB",
            price_tick=Decimal("1"), tick_value=Decimal("10"),
            tick_value_source="MOEX_OFFICIAL",
            quantity_step=1, minimum_quantity=1,
            initial_margin_long=Decimal("1000"), initial_margin_short=Decimal("1000"),
            expiration_date=date(2027, 3, 18), last_trade_date=date(2027, 3, 18),
            is_tradable=True, metadata_source="FINAM+MOEX",
        )
        report = FuturesPaperExecutionReport(
            symbol=spec.symbol, side="BUY",
            requested_quantity=1, filled_quantity=1, remaining_quantity=0,
            status="FILLED", average_price=Decimal("100"), total_fee=Decimal("1"),
            fills=(FuturesPaperFill(1, Decimal("100"), Decimal("1"), "TEST_BOOK", exchange_fee=Decimal("1"), broker_commission=Decimal("0")),),
            latency_ms=Decimal("0"), adverse_selection_ticks=Decimal("0"),
            reason="LOCAL_PAPER_TEST", slippage_ticks=Decimal("0"),
        )
        committed = FuturesPaperExecutionService(runtime.paper_state).commit_report(
            spec=spec, order_id="local-paper-only-order", report=report,
        )
        assert committed.order.status == "FILLED"
        before = runtime.paper_state.export_state()
        assert runtime.paper_state.audit_ledger().consistent

        runtime.broker = FakeFinam()
        runtime._connected = True
        try:
            result = await runtime.reconcile_account()
            assert result["status"] == "BLOCKED"
            # The broker snapshot is complete and trustworthy; it is blocked
            # only because its external position does not match local PAPER.
            assert result["trusted"] is True
            assert result["consistent"] is False
            assert any(
                reason.startswith("POSITION_MISMATCH:SI-3.27@RTSX:")
                for reason in result["reasons"]
            )
            assert result["read_only"] is True
            assert result["state_repair_performed"] is False
            assert result["order_actions_performed"] is False

            # Only the reconciliation history may change. Local simulator
            # orders, positions, fees and PnL remain exactly as before.
            assert runtime.paper_state.export_state() == before
            assert runtime.paper_state.audit_ledger().consistent
            history = runtime.paper_state.reconciliation_history(limit=5)
            assert len(history) == 1
            assert history[0]["trusted"] is True
            assert history[0]["consistent"] is False
        finally:
            await runtime.close()

    asyncio.run(scenario())



def test_runtime_reconciliation_excludes_non_futures_market_positions_and_orders(tmp_path):
    class MixedMarketFinam(FakeFinam):
        async def get_account(self, account_id):
            assert account_id == "DEMO-ACCOUNT"
            return {
                "positions": [
                    {"symbol": "SBER@MISX", "quantity": {"value": "50"}},
                ],
            }

        async def get_orders(self, account_id):
            assert account_id == "DEMO-ACCOUNT"
            return {
                "orders": [{
                    "order_id": "equity-order",
                    "status": "ORDER_STATUS_UNKNOWN",
                    "order": {
                        "symbol": "SBER@MISX",
                        "side": "SIDE_BUY",
                        "quantity": {"value": "10"},
                    },
                }],
            }

    async def scenario():
        runtime = FuturesRuntime(
            allowed_mics=("RTSX",),
            market_data_config={
                "paper_state_database_path": str(tmp_path / "paper.sqlite3"),
                "diagnostics_storage_path": "",
            },
        )
        runtime.broker = MixedMarketFinam()
        runtime._connected = True
        before = runtime.paper_state.export_state()
        try:
            result = await runtime.reconcile_account()
            assert result["status"] == "CONSISTENT"
            assert result["trusted"] is True
            assert result["consistent"] is True
            assert result["snapshot_complete"] is True
            assert result["account_scope"] == "MATCHED"
            assert result["allowed_mics"] == ["RTSX"]
            assert result["positions_count"] == 0
            assert result["orders_count"] == 0
            assert result["excluded_non_futures_position_count"] == 1
            assert result["excluded_non_futures_order_count"] == 1
            assert result["excluded_non_futures_mics"] == ["MISX"]
            assert runtime.paper_state.export_state() == before
            assert result["read_only"] is True
            assert result["state_repair_performed"] is False
            assert result["order_actions_performed"] is False
        finally:
            await runtime.close()

    asyncio.run(scenario())
