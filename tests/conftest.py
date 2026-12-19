"""Project test taxonomy used by local pytest and GitHub Actions."""

from __future__ import annotations

from pathlib import Path

import pytest


# Small critical modules are included in full.
SMOKE_MODULES = {
    "test_central_config.py",
    "test_config_book_unit.py",
    "test_exchange_component_boundaries.py",
    "test_finam_asset_metadata.py",
    "test_finam_order_book_parser_diagnostics.py",
    "test_futures_contract_model.py",
    "test_futures_repo_hygiene.py",
    "test_futures_console.py",
    "test_futures_auto_paper.py",
    "test_futures_paper_control.py",
    "test_futures_paper_gate.py",
    "test_futures_paper_policy.py",
    "test_futures_paper_readiness.py",
    "test_futures_portfolio_risk.py",
    "test_futures_reconciliation.py",
    "test_futures_session_calendar.py",
    "test_futures_paper_soak.py",
    "test_futures_paper_soak_runtime.py",
    "test_futures_research_journal.py",
    "test_futures_structured_logging.py",
    "test_session_log_rotation.py",
    "test_thematic_log_routing.py",
    "test_project_layout.py",
}

# Large modules contribute selected safety-critical scenarios to the fast lane.
SMOKE_TESTS = {
    "test_futures_finam_account.py": {
        "test_non_futures_mic_positions_and_orders_are_excluded_from_futures_snapshot",
        "test_unqualified_finam_position_symbol_fails_closed",
        "test_unqualified_finam_order_symbol_fails_closed",
    },
    "test_futures_app_runtime.py": {
        "test_runtime_starts_disarmed_without_network_or_worker",
        "test_finam_auth_is_explicit_and_does_not_enable_paper",
        "test_exchange_event_freshness_is_clamped_to_paper_feed_freshness",
        "test_exchange_time_guard_is_enabled_by_default_and_can_be_explicitly_disabled",
        "test_stale_exchange_order_book_invalidates_finam_delta_chain",
        "test_contract_refresh_filters_mic_and_requires_exact_unit_binding",
        "test_paper_start_requires_explicit_ready_config_and_stop_disarms",
        "test_market_events_are_validated_against_active_exact_subscriptions",
        "test_paper_readiness_is_blocked_until_live_market_feed_is_healthy",
        "test_runtime_session_refresh_reports_non_trade_finam_intervals",
        "test_runtime_status_exposes_automation_task_and_operational_log_health",
        "test_http_api_rejects_cross_site_state_changes",
    },
    "test_futures_contract_registry.py": {
        "test_registry_blocks_unknown_tick_value_margin_and_expiration_date",
        "test_registry_requires_explicit_mic_even_when_root_is_unique",
        "test_registry_never_resolves_unknown_mic_to_another_venue",
        "test_registry_blocks_every_contract_when_finam_catalog_is_incomplete",
        "test_registry_exposes_and_blocks_cross_source_metadata_conflicts",
        "test_contract_price_tick_bands_reject_overlaps_and_invalid_ranges",
    },
    "test_futures_finam_adapter.py": {
        "test_parse_finam_future_metadata_without_inventing_tick_value",
        "test_finam_client_discovers_futures_using_exact_mic_and_readonly_account",
        "test_futures_discovery_excludes_non_rtsx_mics_before_metadata_calls",
        "test_futures_discovery_falls_back_to_full_active_catalog",
        "test_finam_adapter_rejects_symbol_mic_mismatch",
        "test_tick_value_conflict_is_a_readiness_blocker_even_without_reviewed_reference",
    },
    "test_futures_finam_order_flow.py": {
        "test_book_lots_are_converted_only_by_explicit_verified_multiplier",
        "test_dynamic_tick_band_is_used_for_spread_ticks",
        "test_invalid_provider_book_is_rejected",
        "test_out_of_order_book_invalidates_previous_snapshot",
        "test_non_increasing_book_receive_clock_is_rejected",
        "test_order_flow_accepts_same_frame_books_with_increasing_receive_sequence",
        "test_order_flow_accepts_same_frame_trades_with_increasing_receive_sequence",
    },
    "test_futures_market_data_manager.py": {
        "test_market_manager_handshakes_and_subscribes_to_book_and_trades",
        "test_market_manager_drops_stale_queued_events_before_research",
        "test_symbol_feed_health_is_independent_and_requires_both_streams",
        "test_disconnect_invalidates_all_per_symbol_feed_freshness",
        "test_reconnect_refreshes_jwt_and_replays_all_subscriptions",
        "test_market_queue_saturation_fails_closed_instead_of_blocking_forever",
        "test_delivery_integrity_distinguishes_coalesced_book_snapshots_from_trade_loss",
        "test_enqueue_assigns_per_symbol_sequence_without_fabricating_receive_time",
    },
    "test_futures_paper_execution.py": {
        "test_market_buy_sweeps_only_available_depth_and_reports_partial_fill",
        "test_stale_or_non_contract_book_is_rejected",
        "test_market_execution_applies_explicit_slippage_in_exchange_ticks",
        "test_market_execution_charges_strateg_broker_rate_on_each_actual_fill",
    },
    "test_futures_paper_exit_manager.py": {
        "test_stop_loss_closes_position_using_bid_depth",
        "test_stale_book_never_generates_exit_fill",
        "test_breakeven_and_trailing_stop_only_move_in_protective_direction",
        "test_exit_manager_rejects_book_from_a_different_mic",
        "test_exit_outcome_recording_is_idempotent_by_paper_order_id",
    },
    "test_futures_paper_service.py": {
        "test_simulated_fills_are_committed_and_restart_replay_is_idempotent",
        "test_partial_commit_recovers_missing_fill_after_restart",
        "test_report_is_persisted_atomically_before_any_fill",
        "test_recovery_rejects_same_root_contract_from_another_mic",
        "test_ledger_audit_detects_persisted_fill_diverging_from_execution_report",
    },
    "test_futures_portfolio_state.py": {
        "test_open_partial_close_and_fee_aware_realized_pnl",
        "test_duplicate_fill_is_idempotent",
        "test_reconciliation_detects_missing_and_mismatched_positions",
        "test_fill_transaction_rolls_back_every_ledger_change_on_accounting_failure",
        "test_ledger_audit_is_read_only",
        "test_paper_ledger_rejects_unqualified_contract_identity",
    },
    "test_futures_research.py": {
        "test_builds_only_completed_bars_from_trade_prints",
        "test_disconnect_reset_discards_book_structure_and_bar_continuity",
        "test_unconfigured_symbol_is_not_processed",
        "test_research_rejects_malformed_trade_without_marking_it_accepted",
        "test_trade_bar_builder_accepts_multiple_prints_from_one_frame",
        "test_trade_bar_builder_rejects_repeated_receive_sequence",
    },
    "test_finam_instrument_trades.py": {
        "test_normalizes_numeric_protobuf_side_and_integer_fallback_trade_id",
    },
    "test_futures_runtime_reconciliation.py": {
        "test_runtime_performs_read_only_account_reconciliation_and_persists_audit",
        "test_runtime_blocks_and_persists_wrong_finam_account_scope",
        "test_finampaper_mismatch_is_diagnostic_and_never_mutates_local_paper_ledger",
    },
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
        else:
            selected = SMOKE_TESTS.get(filename, set())
            original_name = getattr(item, "originalname", item.name)
            if original_name in selected:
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
