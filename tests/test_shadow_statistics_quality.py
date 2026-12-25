from __future__ import annotations

from unittest.mock import patch

from strategy.shadow_outcomes import ShadowForwardTracker


def completed_label(candidate_id: str, result: str, *, net: float = 0.0) -> dict:
    return {
        "candidate_id": candidate_id,
        "ticker": "SBER",
        "side": "BUY",
        "horizon_sec": 60,
        "shadow_eligible": True,
        "result": result,
        "net_executable_return_pct": net,
        "gross_executable_return_pct": net + 0.05 if result == "OK" else 0.0,
    }


def fresh_quote() -> dict:
    return {
        "bid": 99.9,
        "ask": 100.1,
        "bid_ask_available": 1.0,
        "spread_available": 1.0,
        "bid_quote_age_sec": 0.1,
        "ask_quote_age_sec": 0.1,
        "bbo_max_age_sec": 2.0,
        "spread_pct": 0.2,
    }


def test_shadow_statistics_report_label_quality_rates_without_mixing_return_denominator():
    tracker = ShadowForwardTracker(horizons_seconds=(60,))
    restored = tracker.restore_completed_labels([
        completed_label("candidate-ok-win", "OK", net=0.2),
        completed_label("candidate-ok-loss", "OK", net=-0.1),
        completed_label("candidate-late", "LABEL_LATE"),
        completed_label("candidate-no-bbo", "NO_FRESH_BBO"),
    ])

    assert restored == 4
    stats = tracker.statistics_snapshot()["eligible"]
    assert stats["labels"] == 4
    assert stats["ok"] == 2
    assert stats["late"] == 1
    assert stats["no_fresh_bbo"] == 1
    assert stats["ok_rate_pct"] == 50.0
    assert stats["late_rate_pct"] == 25.0
    assert stats["no_fresh_bbo_rate_pct"] == 25.0
    # Return quality remains calculated only from executable OK labels.
    assert stats["positive_rate_pct"] == 50.0
    assert stats["average_net_return_pct"] == 0.05


def test_shadow_operational_snapshot_exposes_pending_backlog_by_ticker():
    tracker = ShadowForwardTracker(horizons_seconds=(60,))
    with patch("strategy.shadow_outcomes.time.monotonic", return_value=100.0):
        first = tracker.record_candidate(
            "SBER", "BUY", fresh_quote(), {"score": 90.0, "eligible": True}
        )
        second = tracker.record_candidate(
            "GAZP", "SELL", fresh_quote(), {"score": 85.0, "eligible": False}
        )

    assert first and second
    operational = tracker.statistics_snapshot()["operational"]
    assert operational["pending_candidates"] == 2
    assert operational["pending_tickers"] == 2
    assert operational["pending_by_ticker"] == {"GAZP": 1, "SBER": 1}
    assert operational["completed_label_identities_retained"] == 0
    assert operational["completed_label_identity_capacity"] == tracker.completed_label_capacity


def test_shadow_label_quality_rates_are_zero_safe_for_empty_tracker():
    stats = ShadowForwardTracker().statistics_snapshot()
    assert stats["eligible"]["ok_rate_pct"] == 0.0
    assert stats["eligible"]["late_rate_pct"] == 0.0
    assert stats["eligible"]["no_fresh_bbo_rate_pct"] == 0.0
    assert stats["operational"]["pending_candidates"] == 0



def test_shadow_segments_signal_candidate_vs_final_decision_and_verdict_status():
    tracker = ShadowForwardTracker(horizons_seconds=(60,))
    label = completed_label("candidate-signal-hold", "OK", net=-0.08)
    label.update({
        "signal_linked": True,
        "signal_attribution_state": "LINKED",
        "signal_verdict_id": "verdict-signal-hold",
        "signal_engine_version": "stock-signal-v2",
        "signal_candidate_decision": "BUY",
        "signal_decision": "HOLD",
        "signal_status": "BLOCKED",
        "signal_verdict_status": "BLOCKED",
        "signal_reason_code": "SPREAD_TOO_WIDE",
        "signal_block_reasons": ["SPREAD_TOO_WIDE"],
    })

    assert tracker.restore_completed_labels([label]) == 1
    segments = tracker.statistics_snapshot()["segments"]
    assert segments["signal_candidate_decision=BUY"]["labels"] == 1
    assert segments["signal_decision=HOLD"]["labels"] == 1
    assert segments["signal_verdict_status=BLOCKED"]["labels"] == 1
    assert segments["signal_candidate_vs_final=BUY|HOLD"]["average_net_return_pct"] == -0.08
    assert segments["horizon_signal_candidate_vs_final=60s|BUY|HOLD"]["labels"] == 1
    assert segments["signal_block=SPREAD_TOO_WIDE"]["labels"] == 1
    assert segments["signal_engine=stock-signal-v2"]["labels"] == 1
    assert segments["signal_reason_code=SPREAD_TOO_WIDE"]["labels"] == 1
    assert segments["signal_execution_status=NOT_REQUESTED"]["labels"] == 1
    assert segments["signal_score_band=unavailable"]["labels"] == 1





def test_shadow_signal_attribution_counts_and_excludes_untrusted_decision_segments():
    tracker = ShadowForwardTracker(horizons_seconds=(60,))
    linked = completed_label("candidate-linked", "OK", net=0.12)
    linked.update({
        "signal_linked": True,
        "signal_attribution_state": "LINKED",
        "signal_verdict_id": "verdict-linked",
        "signal_engine_version": "stock-signal-v2",
        "signal_candidate_decision": "BUY",
        "signal_decision": "BUY",
        "signal_status": "APPROVED",
        "signal_verdict_status": "APPROVED",
        "signal_execution_status": "OPENED",
    })
    pending = completed_label("candidate-pending", "OK", net=-0.04)
    pending.update({
        "signal_linked": False,
        "signal_attribution_state": "PENDING",
        "signal_verdict_id": None,
        "signal_decision": "BUY",
    })
    not_evaluated = completed_label("candidate-not-evaluated", "OK", net=0.03)
    not_evaluated.update({
        "signal_linked": False,
        "signal_attribution_state": "NOT_EVALUATED",
        "signal_verdict_id": None,
        "signal_status": "NOT_EVALUATED",
    })
    legacy = completed_label("candidate-legacy", "OK", net=0.01)
    legacy.update({
        "signal_linked": True,
        "signal_decision": "BUY",
        "signal_status": "APPROVED",
    })
    invalid = completed_label("candidate-invalid", "OK", net=-0.02)
    invalid.update({
        "signal_linked": True,
        "signal_attribution_state": "LINKED",
        "signal_verdict_id": "",
        "signal_decision": "BUY",
        "signal_status": "APPROVED",
    })

    assert tracker.restore_completed_labels([linked, pending, not_evaluated, legacy, invalid]) == 5
    snapshot = tracker.statistics_snapshot()
    attribution = snapshot["signal_attribution"]
    assert attribution["states"] == {
        "LINKED": 1,
        "PENDING": 1,
        "NOT_EVALUATED": 1,
        "LEGACY": 1,
        "INVALID": 1,
    }
    assert attribution["total_labels"] == 5
    assert attribution["linked_execution_statuses"]["OPENED"] == 1
    assert snapshot["segments"]["signal_decision=BUY"]["labels"] == 1
    assert snapshot["segments"]["signal_attribution_state=PENDING"]["labels"] == 1
    assert snapshot["segments"]["signal_attribution_state=NOT_EVALUATED"]["labels"] == 1
    assert snapshot["segments"]["signal_attribution_state=LEGACY"]["labels"] == 1
    assert snapshot["segments"]["signal_attribution_state=INVALID"]["labels"] == 1
    assert "signal_decision=UNAVAILABLE" not in snapshot["segments"]


def test_invalid_linked_signal_direction_is_excluded_from_signal_cohorts():
    tracker = ShadowForwardTracker(horizons_seconds=(60,))
    label = completed_label("candidate-invalid-direction", "OK", net=0.2)
    label.update({
        "signal_linked": True,
        "signal_attribution_state": "LINKED",
        "signal_verdict_id": "verdict-invalid-direction",
        "signal_candidate_decision": "BUY",
        "signal_decision": "SELL",
        "signal_status": "APPROVED",
        "signal_execution_status": "PENDING",
    })

    assert tracker.restore_completed_labels([label]) == 1
    snapshot = tracker.statistics_snapshot()
    assert snapshot["signal_attribution"]["states"]["INVALID"] == 1
    assert "signal_decision=SELL" not in snapshot["segments"]
    assert snapshot["segments"]["signal_attribution_state=INVALID"]["labels"] == 1


def test_signal_attribution_counters_reset_with_clean_session():
    tracker = ShadowForwardTracker(horizons_seconds=(60,))
    label = completed_label("candidate-attribution-reset", "OK")
    label.update({
        "signal_linked": True,
        "signal_attribution_state": "LINKED",
        "signal_verdict_id": "verdict-attribution-reset",
        "signal_candidate_decision": "BUY",
        "signal_decision": "BUY",
        "signal_status": "APPROVED",
        "signal_execution_status": "PENDING",
    })
    assert tracker.restore_completed_labels([label]) == 1
    assert tracker.statistics_snapshot()["signal_attribution"]["states"]["LINKED"] == 1

    tracker.clear()
    attribution = tracker.statistics_snapshot()["signal_attribution"]
    assert attribution["total_labels"] == 0
    assert all(value == 0 for value in attribution["states"].values())
    assert all(value == 0 for value in attribution["linked_execution_statuses"].values())


def test_shadow_segment_capacity_reports_omitted_dimensions_without_unbounded_growth():
    tracker = ShadowForwardTracker(horizons_seconds=(60,))
    tracker.max_segment_groups = 2
    labels = [
        completed_label("candidate-capacity-1", "OK", net=0.1),
        completed_label("candidate-capacity-2", "OK", net=-0.1),
    ]

    assert tracker.restore_completed_labels(labels) == 2
    snapshot = tracker.statistics_snapshot()
    capacity = snapshot["segment_capacity"]

    assert capacity["groups_retained"] == 2
    assert capacity["groups_limit"] == 2
    assert capacity["capacity_utilization_pct"] == 100.0
    assert capacity["labels_with_omitted_segments"] == 2
    assert capacity["omitted_segment_key_updates"] > 0
    assert len(snapshot["segments"]) == 2
    assert snapshot["eligible"]["labels"] == 2


def test_shadow_segment_capacity_counters_reset_with_clean_session():
    tracker = ShadowForwardTracker(horizons_seconds=(60,))
    tracker.max_segment_groups = 1
    assert tracker.restore_completed_labels([
        completed_label("candidate-capacity-reset", "OK", net=0.1),
    ]) == 1
    assert tracker.statistics_snapshot()["segment_capacity"]["labels_with_omitted_segments"] == 1

    tracker.clear()
    capacity = tracker.statistics_snapshot()["segment_capacity"]
    assert capacity["groups_retained"] == 0
    assert capacity["labels_with_omitted_segments"] == 0
    assert capacity["omitted_segment_key_updates"] == 0
