from __future__ import annotations

from decimal import Decimal
from types import SimpleNamespace

from app.runtime import FuturesRuntime


def _ready_readiness(symbols):
    return {
        "enabled": True,
        "status": "READY_FOR_EXPLICIT_START",
        "market_data_ready": True,
        "ready_contract_count": len(symbols),
        "contracts": [
            {"symbol": symbol, "ready": True, "selected_for_paper": True}
            for symbol in symbols
        ],
    }


def test_automatic_paper_waits_for_strategy_warmup_then_starts(tmp_path):
    symbols = ("RIH7@RTSX", "SIH7@RTSX")
    runtime = FuturesRuntime(
        market_data_config={
            "auto_start_paper": True,
            "auto_start_min_strategy_contracts": 2,
            "paper_state_database_path": str(tmp_path / "paper.sqlite"),
        },
    )
    readiness = _ready_readiness(symbols)
    runtime._paper_readiness = lambda: readiness
    diagnostics = {"closed_bar_counts": {symbols[0]: 8, symbols[1]: 7}}
    runtime.research = SimpleNamespace(
        structure_policy=SimpleNamespace(min_bars=8),
        diagnostics=lambda: diagnostics,
    )
    started = []
    runtime.start_paper = lambda *, automatic=False: (
        started.append(automatic) or {"worker_started": True}
    )

    waiting = runtime._maybe_auto_start_paper()
    assert waiting["status"] == "COLLECTING_STRATEGY_HISTORY"
    assert waiting["reasons"] == ["STRATEGY_WARMUP_INCOMPLETE"]
    assert started == []

    diagnostics["closed_bar_counts"][symbols[1]] = 8
    running = runtime._maybe_auto_start_paper()
    assert running["status"] == "RUNNING"
    assert started == [True]


def test_auto_paper_stays_blocked_while_paper_policy_is_disabled(tmp_path):
    runtime = FuturesRuntime(
        paper_config={"enabled": False, "starting_equity": "50000"},
        market_data_config={
            "auto_start_paper": True,
            "paper_state_database_path": str(tmp_path / "paper.sqlite"),
        },
    )
    state = runtime._maybe_auto_start_paper()
    assert state["status"] == "WAITING_FOR_CONFIGURATION"
    assert "FUTURES_PAPER_DISABLED" in state["reasons"]


def test_operator_pause_prevents_automatic_paper_restart(tmp_path):
    runtime = FuturesRuntime(
        market_data_config={
            "auto_start_paper": True,
            "paper_state_database_path": str(tmp_path / "paper.sqlite"),
        },
    )
    runtime._paper_auto_paused = True
    state = runtime._maybe_auto_start_paper()
    assert state["status"] == "PAUSED_BY_OPERATOR"


def test_dashboard_balance_uses_only_completed_trade_cycles(tmp_path):
    runtime = FuturesRuntime(
        paper_config={"enabled": False, "starting_equity": "50000"},
        market_data_config={"paper_state_database_path": str(tmp_path / "paper.sqlite")},
    )

    class Portfolio:
        closed_pnl = Decimal("0")
        completed = []

        def completed_trade_totals(self):
            return {"count": len(self.completed), "realized_pnl": self.closed_pnl}

        def list_positions(self):
            return ()

        def list_completed_trades(self, *, limit=100):
            return tuple(self.completed[:limit])

    runtime.paper_state = Portfolio()
    first = runtime._paper_portfolio_status()
    assert first["balance"] == "50000"
    assert first["closed_trade_pnl"] == "0"
    assert first["open_pnl_included"] is False

    runtime.paper_state.closed_pnl = Decimal("-125")
    runtime.paper_state.completed = [{
        "symbol": "RIH7@RTSX", "realized_pnl": "-125",
        "closed_at": "2026-12-16T10:00:00+00:00",
    }]
    second = runtime._paper_portfolio_status()
    assert second["balance"] == "49875"
    assert second["closed_trade_pnl"] == "-125"
    assert second["completed_trade_count"] == 1


def test_auto_paper_can_be_disabled_by_setting(tmp_path):
    runtime = FuturesRuntime(
        market_data_config={
            "auto_start_paper": False,
            "paper_state_database_path": str(tmp_path / "paper.sqlite"),
        },
    )

    state = runtime._maybe_auto_start_paper()

    assert state["status"] == "DISABLED"
    assert runtime.paper_worker.status()["running"] is False
    assert runtime.status()["paper"]["execution_routed"] is False
    assert runtime.status()["paper"]["order_submission_enabled"] is False
