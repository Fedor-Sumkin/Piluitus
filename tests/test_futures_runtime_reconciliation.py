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
                    "round_trip_per_contract": "0.90",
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
