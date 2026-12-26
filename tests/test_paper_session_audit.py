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

    def test_malformed_trade_rows_are_reported_without_crashing(self):
        result = audit_paper_session([None], [], [])
        self.assertFalse(result["healthy"])
        self.assertEqual(result["malformed_paper_trade_rows"], 1)

    def test_trade_record_container_must_not_be_a_mapping_or_string(self):
        for invalid in ({}, "bad", None):
            with self.subTest(value=invalid):
                with self.assertRaises(ValueError):
                    audit_paper_session(invalid, [], [])


if __name__ == "__main__":
    unittest.main()
