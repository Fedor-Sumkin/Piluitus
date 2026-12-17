"""Project test taxonomy used by local pytest and GitHub Actions."""

from __future__ import annotations

from pathlib import Path

import pytest


SMOKE_MODULES = {
    "test_central_config.py",
    "test_config_book_unit.py",
    "test_exchange_component_boundaries.py",
    "test_finam_asset_metadata.py",
    "test_finam_order_book_parser_diagnostics.py",
    "test_futures_app_runtime.py",
    "test_futures_contract_model.py",
    "test_futures_contract_registry.py",
    "test_futures_finam_account.py",
    "test_futures_finam_adapter.py",
    "test_futures_finam_order_flow.py",
    "test_futures_market_data_manager.py",
    "test_futures_order_flow.py",
    "test_futures_paper_control.py",
    "test_futures_paper_execution.py",
    "test_futures_paper_exit_manager.py",
    "test_futures_paper_gate.py",
    "test_futures_paper_policy.py",
    "test_futures_paper_readiness.py",
    "test_futures_portfolio_risk.py",
    "test_futures_portfolio_state.py",
    "test_futures_reconciliation.py",
    "test_futures_session_calendar.py",
    "test_project_layout.py",
}

LEGACY_MODULES = {
    "test_db_paper_position_restore.py",
    "test_paper_session_archive.py",
    "test_paper_session_reset_safety.py",
    "test_storage_aof.py",
    "test_telegram_paper_controls.py",
    "test_telegram_runtime_retry.py",
    "test_trade_journal_integrity.py",
}

LEGACY_TESTS = {
    (
        "test_finam_order_book_parser_diagnostics.py",
        "test_position_rest_snapshot_is_limited_to_misx_equities",
    ),
}

INTEGRATION_MODULES = {
    "test_futures_app_runtime.py",
    "test_futures_paper_soak_runtime.py",
    "test_futures_research_paper_bridge.py",
    "test_futures_runtime_reconciliation.py",
}


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Assign stable category markers without changing test behavior."""
    for item in items:
        filename = Path(str(item.path)).name

        if filename.startswith("test_futures_"):
            item.add_marker(pytest.mark.futures)
        if "finam" in filename:
            item.add_marker(pytest.mark.finam)
        if "paper" in filename:
            item.add_marker(pytest.mark.paper)
        if filename in INTEGRATION_MODULES:
            item.add_marker(pytest.mark.integration)
        if filename in SMOKE_MODULES:
            item.add_marker(pytest.mark.smoke)
        if filename.startswith("test_telegram_"):
            item.add_marker(pytest.mark.telegram)

        if filename in LEGACY_MODULES or (filename, item.name) in LEGACY_TESTS:
            item.add_marker(pytest.mark.legacy)

        if not any(
            marker in item.keywords
            for marker in ("futures", "finam", "paper", "integration", "legacy")
        ):
            item.add_marker(pytest.mark.infrastructure)
