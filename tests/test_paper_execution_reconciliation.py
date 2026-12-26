"""Exact trade-ID and replay-session execution reconciliation tests."""
from __future__ import annotations

import unittest
from datetime import datetime, timezone

from strategy.paper_execution_reconciliation import build_actual_vs_replay_reconciliation


def actual_trade(**overrides):
    row = {
        "id": "PAPER-1",
        "mode": "PAPER",
        "status": "CLOSED",
        "bbo_replay_session_id": "REPLAY-SESSION-1",
        "ticker": "SBER",
        "side": "BUY",
        "volume": 10,
        "pnl": 100.0,
        "exit_price": 101.0,
        "total_commission_rub": 12.0,
        "entry_execution_shortfall_rub": 1.0,
        "exit_execution_shortfall_rub": 2.0,
        "exit_depth_impact_rub": 1.5,
        "exit_partial_fill_count": 2,
        "exit_fill_model": "DEPTH_PARTIALS_PLUS_FINAL_DEPTH_FILL",
        "exit_reason": "TAKE_PROFIT",
    }
    row.update(overrides)
    return row


def replay_trade(**overrides):
    row = {
        "position_id": "PAPER-1",
        "session_id": "REPLAY-SESSION-1",
        "ticker": "SBER",
        "side": "BUY",
        "scenarios": [
            {
                "name": "BASELINE_SL_TP",
                "exit": {
                    "reason": "TAKE_PROFIT",
                    "fill_price_after_slippage": 100.9,
                    "net_pnl_rub": 90.0,
                    "total_commission_rub": 10.0,
                    "event_sequence": 77,
                    "bbo_age_sec": 0.25,
                },
            }
        ],
    }
    row.update(overrides)
    return row


class PaperExecutionReconciliationTests(unittest.TestCase):
    def test_matches_exact_trade_and_replay_session_and_reports_fill_deltas(self) -> None:
        result = build_actual_vs_replay_reconciliation(
            [actual_trade()],
            {"trades": [replay_trade()]},
        )

        self.assertEqual(result["matched_exact_identity"], 1)
        self.assertEqual(result["counts_by_status"]["MATCHED_EXACT_ID_AND_SESSION"], 1)
        self.assertEqual(result["pnl_delta"]["total_rub"], 10.0)
        self.assertEqual(result["pnl_delta"]["actual_better"], 1)
        self.assertEqual(result["actual_exit_advantage"]["total_rub"], 1.0)
        row = result["trades"][0]
        self.assertEqual(row["actual_exit_partial_fill_count"], 2)
        self.assertEqual(row["actual_exit_depth_impact_rub"], 1.5)
        self.assertEqual(row["commission_delta_actual_minus_replay_rub"], 2.0)

    def test_exit_time_delta_uses_aware_timestamps_only(self) -> None:
        actual = actual_trade(
            exit_timestamp=datetime.fromtimestamp(1001.0, timezone.utc).isoformat()
        )
        replay = replay_trade()
        replay["scenarios"][0]["exit"]["event_time_epoch"] = 1000.0
        result = build_actual_vs_replay_reconciliation(
            [actual], {"trades": [replay]}
        )
        self.assertEqual(
            result["trades"][0]["exit_time_delta_actual_minus_replay_sec"], 1.0
        )

        naive = actual_trade(exit_timestamp="1970-01-01T00:16:41")
        result_naive = build_actual_vs_replay_reconciliation(
            [naive], {"trades": [replay]}
        )
        self.assertIsNone(
            result_naive["trades"][0]["exit_time_delta_actual_minus_replay_sec"]
        )

    def test_same_ticker_does_not_match_different_trade_id_or_session(self) -> None:
        result = build_actual_vs_replay_reconciliation(
            [actual_trade()],
            {"trades": [replay_trade(position_id="PAPER-OTHER")]},
        )

        self.assertEqual(result["matched_exact_identity"], 0)
        self.assertEqual(result["counts_by_status"]["NO_REPLAY_POSITION"], 1)
        self.assertEqual(result["pnl_delta"]["observations"], 0)

        wrong_session = build_actual_vs_replay_reconciliation(
            [actual_trade()],
            {"trades": [replay_trade(session_id="REPLAY-SESSION-OTHER")]},
        )
        self.assertEqual(wrong_session["matched_exact_identity"], 0)
        self.assertEqual(wrong_session["counts_by_status"]["NO_REPLAY_POSITION"], 1)

    def test_missing_identity_and_duplicate_identity_are_never_joined(self) -> None:
        actual = actual_trade()
        missing_actual = actual_trade(id="", bbo_replay_session_id="")
        duplicate = actual_trade()
        result = build_actual_vs_replay_reconciliation(
            [actual, duplicate, missing_actual],
            {"trades": [replay_trade()]},
        )

        self.assertEqual(result["duplicate_actual_identities"], 1)
        self.assertEqual(result["counts_by_status"]["DUPLICATE_ACTUAL_IDENTITY"], 2)
        self.assertEqual(result["counts_by_status"]["MISSING_ACTUAL_REPLAY_IDENTITY"], 1)
        self.assertEqual(result["matched_exact_identity"], 0)

    def test_replay_rejection_is_distinct_from_missing_replay_position(self) -> None:
        result = build_actual_vs_replay_reconciliation(
            [actual_trade()],
            {
                "trades": [],
                "rejected_positions": [{
                    "position_id": "PAPER-1",
                    "session_id": "REPLAY-SESSION-1",
                    "reason": "missing finite entry fields",
                }],
            },
        )
        self.assertEqual(result["counts_by_status"]["REPLAY_POSITION_REJECTED"], 1)
        self.assertEqual(result["counts_by_status"]["NO_REPLAY_POSITION"], 0)
        self.assertEqual(
            result["trades"][0]["replay_rejection_reason"],
            "missing finite entry fields",
        )

    def test_duplicate_replay_scenario_is_not_silently_accepted(self) -> None:
        replay = replay_trade()
        replay["scenarios"].append(dict(replay["scenarios"][0]))
        result = build_actual_vs_replay_reconciliation(
            [actual_trade()], {"trades": [replay]}
        )
        self.assertEqual(
            result["counts_by_status"]["DUPLICATE_REPLAY_SCENARIO"], 1
        )
        self.assertEqual(result["matched_exact_identity"], 1)
        self.assertEqual(result["pnl_delta"]["observations"], 0)

    def test_invalid_replay_exit_economics_is_not_counted_as_a_match(self) -> None:
        replay = replay_trade()
        replay["scenarios"][0]["exit"]["net_pnl_rub"] = float("nan")
        result = build_actual_vs_replay_reconciliation(
            [actual_trade()], {"trades": [replay]}
        )
        self.assertEqual(result["counts_by_status"]["REPLAY_EXIT_DATA_INVALID"], 1)
        self.assertEqual(result["matched_exact_identity"], 1)
        self.assertEqual(result["pnl_delta"]["observations"], 0)

    def test_non_positive_replay_fill_price_requires_review(self) -> None:
        replay = replay_trade()
        replay["scenarios"][0]["exit"]["fill_price_after_slippage"] = 0
        result = build_actual_vs_replay_reconciliation(
            [actual_trade()], {"trades": [replay]}
        )
        self.assertEqual(result["counts_by_status"]["REPLAY_EXIT_DATA_INVALID"], 1)
        self.assertEqual(result["matched_exact_identity"], 1)

    def test_missing_replay_exit_is_not_imputed_as_zero_pnl(self) -> None:
        replay = replay_trade(scenarios=[{"name": "BASELINE_SL_TP", "exit": None}])
        result = build_actual_vs_replay_reconciliation(
            [actual_trade()],
            {"trades": [replay]},
        )

        self.assertEqual(result["counts_by_status"]["NO_REPLAY_EXIT"], 1)
        self.assertEqual(result["pnl_delta"]["observations"], 0)
        self.assertIsNone(result["pnl_delta"]["total_rub"])

    def test_legacy_mode_less_paper_trade_is_included_by_explicit_paper_id(self) -> None:
        legacy = actual_trade(id="PAPER_LEGACY_1", mode="")
        replay = replay_trade(position_id="PAPER_LEGACY_1")
        result = build_actual_vs_replay_reconciliation(
            [legacy],
            {"trades": [replay]},
        )
        self.assertEqual(result["actual_closed_paper_trades"], 1)
        self.assertEqual(result["matched_exact_identity"], 1)

    def test_non_paper_and_open_trades_are_excluded(self) -> None:
        result = build_actual_vs_replay_reconciliation(
            [
                actual_trade(mode="LIVE"),
                actual_trade(status="OPEN"),
            ],
            {"trades": [replay_trade()]},
        )

        self.assertEqual(result["actual_closed_paper_trades"], 0)
        self.assertEqual(result["matched_exact_identity"], 0)

    def test_exact_identity_with_wrong_ticker_or_side_is_not_economically_compared(self):
        for replay in (
            replay_trade(ticker="GAZP"),
            replay_trade(side="SELL"),
            replay_trade(ticker="", side="BUY"),
        ):
            with self.subTest(replay=replay):
                result = build_actual_vs_replay_reconciliation(
                    [actual_trade()], {"trades": [replay]}
                )
                self.assertEqual(result["matched_exact_identity"], 1)
                self.assertEqual(
                    result["counts_by_status"]["REPLAY_CONTRACT_MISMATCH"], 1
                )
                self.assertEqual(result["pnl_delta"]["observations"], 0)
                self.assertEqual(
                    result["trades"][0]["status"], "REPLAY_CONTRACT_MISMATCH"
                )

    def test_exchange_qualified_actual_ticker_matches_replay_root_symbol(self):
        result = build_actual_vs_replay_reconciliation(
            [actual_trade(ticker="SBER@MISX")],
            {"trades": [replay_trade(ticker="SBER")]},
        )
        self.assertEqual(result["matched_exact_identity"], 1)
        self.assertEqual(result["counts_by_status"]["MATCHED_EXACT_ID_AND_SESSION"], 1)
        self.assertEqual(result["pnl_delta"]["observations"], 1)

    def test_duplicate_rejected_identity_is_not_resolved_by_last_row_wins(self):
        result = build_actual_vs_replay_reconciliation(
            [actual_trade()],
            {"trades": [], "rejected_positions": [
                {"position_id": "PAPER-1", "session_id": "REPLAY-SESSION-1", "reason": "A"},
                {"position_id": "PAPER-1", "session_id": "REPLAY-SESSION-1", "reason": "B"},
            ]},
        )
        self.assertEqual(
            result["counts_by_status"]["DUPLICATE_REPLAY_REJECTION_IDENTITY"], 1
        )
        self.assertEqual(result["trades"][0]["status"], "DUPLICATE_REPLAY_REJECTION_IDENTITY")
        self.assertEqual(result["pnl_delta"]["observations"], 0)

    def test_malformed_replay_and_rejection_rows_are_counted(self):
        result = build_actual_vs_replay_reconciliation(
            [actual_trade(), None],
            {"trades": [replay_trade(), None], "rejected_positions": [None]},
        )
        self.assertEqual(result["malformed_actual_rows"], 1)
        self.assertEqual(result["malformed_replay_rows"], 1)
        self.assertEqual(result["malformed_rejected_position_rows"], 1)

    def test_reconciliation_rejects_invalid_limit_and_batch(self):
        for invalid_limit in (True, -1, 1.5, "10", None):
            with self.subTest(limit=invalid_limit):
                with self.assertRaises(ValueError):
                    build_actual_vs_replay_reconciliation(
                        [actual_trade()], {"trades": [replay_trade()]},
                        limit=invalid_limit,
                    )
        with self.assertRaises(ValueError):
            build_actual_vs_replay_reconciliation([actual_trade()], [])


if __name__ == "__main__":
    unittest.main()
