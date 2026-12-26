import unittest

from strategy.paper_journal_audit import audit_paper_close_journals


def trade(trade_id="PAPER-1", **overrides):
    row = {
        "id": trade_id,
        "mode": "PAPER",
        "status": "CLOSED",
        "ticker": "SBER",
        "side": "BUY",
        "volume": 10,
        "entry_price": 250.0,
        "exit_price": 252.0,
        "pnl": 20.0,
        "total_commission_rub": 1.0,
        "exit_reason": "TAKE_PROFIT",
    }
    row.update(overrides)
    return row


class PaperJournalAuditTests(unittest.TestCase):
    def test_consistent_close_is_healthy_and_complete(self):
        row = trade()
        result = audit_paper_close_journals([row], [row], [row])
        self.assertTrue(result["healthy"])
        self.assertTrue(result["complete"])
        self.assertEqual(result["status"], "HEALTHY")
        self.assertEqual(result["issue_count"], 0)

    def test_missing_rows_are_reported_before_retention_limit(self):
        result = audit_paper_close_journals(
            [trade()], [], [], closed_journal_limit=2, history_journal_limit=2,
        )
        self.assertFalse(result["healthy"])
        self.assertTrue(result["complete"])
        self.assertEqual(
            {item["code"] for item in result["issues"]},
            {"MISSING_CLOSED_JOURNAL_ENTRY", "MISSING_HISTORY_ENTRY"},
        )

    def test_saturated_journals_classify_absent_old_rows_as_retention_limited(self):
        old = trade("PAPER-OLD")
        retained_closed = trade("PAPER-CLOSED-RETAINED")
        retained_history = trade("PAPER-HISTORY-RETAINED")
        result = audit_paper_close_journals(
            [old, retained_closed, retained_history],
            [retained_closed, retained_history],
            [retained_history, retained_closed],
            closed_journal_limit=2,
            history_journal_limit=2,
        )
        self.assertTrue(result["healthy"])
        self.assertFalse(result["complete"])
        self.assertEqual(result["status"], "INCOMPLETE_RETENTION")
        self.assertEqual(result["issue_count"], 0)
        self.assertEqual(result["retention_limited_missing_closed_journal_entries"], 1)
        self.assertEqual(result["retention_limited_missing_history_entries"], 1)
        self.assertEqual(
            result["retention_limited_missing_entries"]["CLOSED_JOURNAL"],
            ["PAPER-OLD"],
        )

    def test_saturation_is_evaluated_independently_per_journal(self):
        row = trade()
        other = trade("PAPER-OTHER")
        result = audit_paper_close_journals(
            [row, other],
            [row, other],
            [row],
            closed_journal_limit=2,
            history_journal_limit=2,
        )
        self.assertFalse(result["healthy"])
        self.assertTrue(result["complete"])
        self.assertEqual(
            {item["code"] for item in result["issues"]},
            {"MISSING_HISTORY_ENTRY"},
        )
        self.assertEqual(result["retention_limited_missing_history_entries"], 0)

    def test_duplicate_and_orphan_journal_entries_are_reported(self):
        row = trade()
        orphan = trade("PAPER-ORPHAN")
        result = audit_paper_close_journals([row], [row, row, orphan], [row])
        codes = {item["code"] for item in result["issues"]}
        self.assertIn("DUPLICATE_CLOSED_JOURNAL_ENTRY", codes)
        self.assertIn("ORPHAN_CLOSED_JOURNAL_ENTRY", codes)

    def test_conflicting_economics_are_reported(self):
        row = trade()
        bad = trade(pnl=999.0)
        result = audit_paper_close_journals([row], [bad], [row])
        self.assertFalse(result["healthy"])
        self.assertIn(
            "CONFLICTING_CLOSED_JOURNAL_PAYLOAD",
            {item["code"] for item in result["issues"]},
        )

    def test_live_rows_are_excluded(self):
        live = trade("LIVE-1", mode="LIVE")
        result = audit_paper_close_journals([live], [live], [live])
        self.assertTrue(result["healthy"])
        self.assertEqual(result["authoritative_closed_paper_trades"], 0)

    def test_malformed_rows_fail_health_without_crashing(self):
        row = trade()
        result = audit_paper_close_journals([row], ["{bad-json"], [row])
        self.assertFalse(result["healthy"])
        self.assertEqual(result["malformed_closed_journal_rows"], 1)

    def test_embedded_trade_id_must_match_storage_key_identity(self):
        row = trade("PAPER-PAYLOAD-ID", _journal_key_id="PAPER-KEY-ID")
        result = audit_paper_close_journals(
            [row],
            [trade("PAPER-PAYLOAD-ID")],
            [trade("PAPER-PAYLOAD-ID")],
        )
        self.assertFalse(result["healthy"])
        self.assertEqual(
            sum(
                item["code"] == "TRADE_ID_STORAGE_KEY_MISMATCH"
                for item in result["issues"]
            ),
            2,
        )

    def test_duplicate_authoritative_ids_are_not_silently_accepted(self):
        row = trade()
        result = audit_paper_close_journals([row, dict(row)], [row], [row])
        self.assertFalse(result["healthy"])
        self.assertIn(
            "DUPLICATE_AUTHORITATIVE_CLOSED_RECORD",
            {item["code"] for item in result["issues"]},
        )

    def test_invalid_retention_limits_are_rejected(self):
        for invalid in (True, False, 0, -1, 1.5, "2", None):
            with self.subTest(limit=invalid):
                with self.assertRaises(ValueError):
                    audit_paper_close_journals(
                        [], [], [], closed_journal_limit=invalid,
                    )


if __name__ == "__main__":
    unittest.main()
