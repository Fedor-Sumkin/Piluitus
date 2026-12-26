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
    def test_consistent_close_is_healthy(self):
        row = trade()
        result = audit_paper_close_journals([row], [row], [row])
        self.assertTrue(result["healthy"])
        self.assertEqual(result["issue_count"], 0)

    def test_missing_rows_are_reported_per_journal(self):
        result = audit_paper_close_journals([trade()], [], [])
        self.assertFalse(result["healthy"])
        self.assertEqual(
            {item["code"] for item in result["issues"]},
            {"MISSING_CLOSED_JOURNAL_ENTRY", "MISSING_HISTORY_ENTRY"},
        )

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
        result = audit_paper_close_journals([row], [trade("PAPER-PAYLOAD-ID")], [trade("PAPER-PAYLOAD-ID")])
        self.assertFalse(result["healthy"])
        self.assertEqual(
            sum(item["code"] == "TRADE_ID_STORAGE_KEY_MISMATCH" for item in result["issues"]),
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


if __name__ == "__main__":
    unittest.main()
