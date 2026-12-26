from __future__ import annotations

import unittest

from strategy.paper_session_audit import audit_paper_session


def open_trade(trade_id="PAPER-OPEN-1", **overrides):
    row = {
        "id": trade_id,
        "_journal_key_id": trade_id,
        "mode": "PAPER",
        "status": "OPEN",
        "ticker": "SBER",
        "side": "BUY",
        "entry_price": 100.0,
        "initial_stop_loss": 99.0,
        "stop_loss": 99.5,
        "take_profit": 102.0,
        "volume": 10,
        "original_volume": 10,
        "lots": 1,
        "lot_size": 10,
        "paper_trailing_armed": True,
        "paper_trailing_high_water_price": 101.0,
    }
    row.update(overrides)
    return row


def closed_trade(trade_id="PAPER-CLOSED-1", **overrides):
    row = {
        "id": trade_id,
        "_journal_key_id": trade_id,
        "mode": "PAPER",
        "status": "CLOSED",
        "ticker": "SBER",
        "side": "BUY",
        "volume": 10,
        "entry_price": 100.0,
        "exit_price": 102.0,
        "pnl": 20.0,
        "total_commission_rub": 1.0,
        "exit_reason": "TAKE_PROFIT",
    }
    row.update(overrides)
    return row


class PaperSessionAuditTests(unittest.TestCase):
    def test_valid_open_and_closed_records_produce_healthy_session(self):
        opened = open_trade()
        closed = closed_trade()
        result = audit_paper_session([opened, closed], [closed], [closed])
        self.assertTrue(result["healthy"])
        self.assertTrue(result["complete"])
        self.assertEqual(result["status"], "HEALTHY")
        self.assertEqual(result["open_positions_verified"], 1)
        self.assertEqual(result["open_positions_requiring_review"], 0)

    def test_open_trade_storage_key_mismatch_requires_review(self):
        opened = open_trade(_journal_key_id="PAPER-KEY-1")
        result = audit_paper_session([opened], [], [])
        self.assertFalse(result["healthy"])
        self.assertEqual(result["status"], "ISSUES_FOUND")
        self.assertIn(
            "JOURNAL_TRADE_ID_MISMATCH",
            result["open_position_audits"][0]["reasons"],
        )

    def test_invalid_protective_geometry_requires_review(self):
        opened = open_trade(stop_loss=103.0)
        result = audit_paper_session([opened], [], [])
        self.assertFalse(result["healthy"])
        self.assertIn(
            "INVALID_SL_TP_GEOMETRY",
            result["open_position_audits"][0]["reasons"],
        )

    def test_stale_review_positions_keep_session_unhealthy(self):
        stale = open_trade(status="STALE_REVIEW")
        result = audit_paper_session([stale], [], [])
        self.assertFalse(result["healthy"])
        self.assertEqual(result["stale_review_positions"], 1)
        self.assertEqual(result["status"], "ISSUES_FOUND")

    def test_close_journal_retention_is_incomplete_not_corruption(self):
        older = closed_trade("PAPER-OLD")
        retained = closed_trade("PAPER-NEW")
        result = audit_paper_session(
            [older, retained],
            [retained],
            [retained],
            closed_journal_limit=1,
            history_journal_limit=1,
        )
        self.assertTrue(result["healthy"])
        self.assertFalse(result["complete"])
        self.assertEqual(result["status"], "INCOMPLETE_RETENTION")

    def test_close_journal_conflict_propagates_to_session_verdict(self):
        authoritative = closed_trade()
        conflicting = closed_trade(pnl=999.0)
        result = audit_paper_session(
            [authoritative], [conflicting], [authoritative]
        )
        self.assertFalse(result["healthy"])
        self.assertEqual(result["status"], "ISSUES_FOUND")
        self.assertGreater(result["issue_count"], 0)

    def test_live_records_are_excluded_from_open_position_audit(self):
        live = open_trade("LIVE-1", mode="LIVE")
        result = audit_paper_session([live], [], [])
        self.assertTrue(result["healthy"])
        self.assertEqual(result["open_positions_audited"], 0)

    def test_duplicate_open_ticker_quarantines_all_colliding_positions(self):
        first = open_trade("PAPER-ONE")
        second = open_trade("PAPER-TWO", ticker="SBER@TQBR")
        result = audit_paper_session([first, second], [], [])
        self.assertFalse(result["healthy"])
        self.assertEqual(result["duplicate_open_tickers"], 1)
        self.assertEqual(result["open_positions_verified"], 0)
        self.assertEqual(result["open_positions_requiring_review"], 2)
        for row in result["open_position_audits"]:
            self.assertIn("DUPLICATE_OPEN_TICKER", row["reasons"])

    def test_duplicate_open_trade_id_and_storage_key_are_reported(self):
        first = open_trade("PAPER-DUP")
        second = open_trade("PAPER-DUP")
        result = audit_paper_session([first, second], [], [])
        self.assertFalse(result["healthy"])
        self.assertEqual(result["duplicate_open_trade_ids"], 1)
        self.assertEqual(result["duplicate_open_journal_keys"], 1)
        for row in result["open_position_audits"]:
            self.assertIn("DUPLICATE_OPEN_TRADE_ID", row["reasons"])
            self.assertIn("DUPLICATE_OPEN_JOURNAL_KEY", row["reasons"])

    def test_unsupported_paper_trade_status_is_not_silently_ignored(self):
        row = open_trade(status="PENDING_UNKNOWN")
        result = audit_paper_session([row], [], [])
        self.assertFalse(result["healthy"])
        self.assertEqual(result["unsupported_trade_statuses"], 1)
        self.assertEqual(result["open_positions_audited"], 0)
        self.assertIn(
            "UNSUPPORTED_PAPER_TRADE_STATUS",
            result["open_position_audits"][0]["reasons"],
        )

    def test_duplicate_ticker_check_is_independent_of_exchange_suffix(self):
        first = open_trade("PAPER-ONE", ticker="SBER@TQBR")
        second = open_trade("PAPER-TWO", ticker="SBER@TQBR")
        result = audit_paper_session([second, first], [], [])
        self.assertEqual(result["duplicate_open_tickers"], 1)
        self.assertEqual(result["open_positions_requiring_review"], 2)

    def test_malformed_trade_rows_are_reported_without_crashing(self):
        result = audit_paper_session([None], [], [])
        self.assertFalse(result["healthy"])
        self.assertEqual(result["malformed_paper_trade_rows"], 1)

    def test_trade_record_container_must_not_be_a_mapping_or_string(self):
        for invalid in ({}, "bad", None):
            with self.subTest(value=invalid):
                with self.assertRaises(ValueError):
                    audit_paper_session(invalid, [], [])


    def test_open_and_closed_rows_with_same_trade_id_require_review(self):
        opened = open_trade("PAPER-LIFECYCLE-CONFLICT")
        closed = closed_trade("PAPER-LIFECYCLE-CONFLICT")
        result = audit_paper_session([opened, closed], [closed], [closed])
        self.assertFalse(result["healthy"])
        self.assertEqual(result["paper_trade_id_state_conflicts"], 1)
        self.assertEqual(
            result["paper_trade_id_state_conflict_ids"],
            ["PAPER-LIFECYCLE-CONFLICT"],
        )
        self.assertIn(
            "PAPER_TRADE_ID_STATE_CONFLICT",
            result["open_position_audits"][0]["reasons"],
        )
        self.assertEqual(result["open_positions_requiring_review"], 1)

    def test_open_and_stale_rows_with_same_id_are_not_treated_as_independent(self):
        opened = open_trade("PAPER-STALE-CONFLICT")
        stale = open_trade("PAPER-STALE-CONFLICT", status="STALE_REVIEW")
        result = audit_paper_session([opened, stale], [], [])
        self.assertFalse(result["healthy"])
        self.assertEqual(result["duplicate_paper_trade_ids"], 1)
        self.assertEqual(result["paper_trade_id_state_conflicts"], 1)
        self.assertIn(
            "PAPER_TRADE_ID_STATE_CONFLICT",
            result["open_position_audits"][0]["reasons"],
        )

    def test_legacy_paper_key_with_live_payload_is_a_mode_identity_conflict(self):
        opened = open_trade(
            "LIVE-PAYLOAD-ID", _journal_key_id="PAPER_LEGACY_KEY", mode="LIVE"
        )
        result = audit_paper_session([opened], [], [])
        self.assertFalse(result["healthy"])
        self.assertEqual(result["paper_mode_identity_conflicts"], 1)
        self.assertIn(
            "PAPER_KEY_LIVE_MODE_CONFLICT",
            result["open_position_audits"][0]["reasons"],
        )

    def test_closed_legacy_paper_key_with_live_payload_is_still_reported(self):
        closed = closed_trade(
            "LIVE-CLOSED-ID", _journal_key_id="PAPER_LEGACY_CLOSED", mode="LIVE"
        )
        result = audit_paper_session([closed], [], [])
        self.assertFalse(result["healthy"])
        self.assertEqual(result["paper_mode_identity_conflicts"], 1)
        self.assertEqual(result["issue_count"], 1)

    def test_open_row_with_journal_key_reused_by_closed_row_requires_review(self):
        opened = open_trade("PAPER-OPEN-KEY", _journal_key_id="PAPER-SHARED-KEY")
        closed = closed_trade("PAPER-CLOSED-KEY", _journal_key_id="PAPER-SHARED-KEY")
        result = audit_paper_session([opened, closed], [closed], [closed])
        self.assertFalse(result["healthy"])
        self.assertEqual(result["duplicate_paper_journal_keys"], 1)
        self.assertIn(
            "DUPLICATE_PAPER_JOURNAL_KEY",
            result["open_position_audits"][0]["reasons"],
        )


if __name__ == "__main__":
    unittest.main()
