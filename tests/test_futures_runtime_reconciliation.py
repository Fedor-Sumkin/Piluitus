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
