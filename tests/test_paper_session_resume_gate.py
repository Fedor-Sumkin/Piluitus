from __future__ import annotations

import unittest

from strategy.paper_startup_gate import paper_session_resume_block_reasons


def healthy_snapshot(**overrides):
    snapshot = {
        "paper_stale_count": 0,
        "live_trade_count": 0,
        "live_history_count": 0,
        "live_active_order_count": 0,
        "paper_session_audit": {"healthy": True, "complete": True, "status": "HEALTHY", "issue_count": 0},
    }
    snapshot.update(overrides)
    return snapshot


class PaperSessionResumeGateTests(unittest.TestCase):
    def test_healthy_complete_session_can_resume(self):
        self.assertEqual(paper_session_resume_block_reasons(healthy_snapshot()), [])

    def test_healthy_but_retention_incomplete_session_can_resume(self):
        snapshot = healthy_snapshot(
            paper_session_audit={
                "healthy": True, "complete": False,
                "status": "INCOMPLETE_RETENTION", "issue_count": 0,
            }
        )
        self.assertEqual(paper_session_resume_block_reasons(snapshot), [])

    def test_unhealthy_audit_blocks_resume_even_without_stale_rows(self):
        snapshot = healthy_snapshot(
            paper_session_audit={
                "healthy": False, "complete": True,
                "status": "ISSUES_FOUND", "issue_count": 2,
            }
        )
        reasons = paper_session_resume_block_reasons(snapshot)
        self.assertEqual(len(reasons), 1)
        self.assertIn("ISSUES_FOUND", reasons[0])
        self.assertIn("issues=2", reasons[0])

    def test_missing_audit_fails_closed(self):
        snapshot = healthy_snapshot()
        snapshot.pop("paper_session_audit")
        reasons = paper_session_resume_block_reasons(snapshot)
        self.assertTrue(any("аудит" in reason.lower() for reason in reasons))

    def test_stale_and_live_records_block_resume(self):
        snapshot = healthy_snapshot(
            paper_stale_count=1,
            live_trade_count=1,
            live_history_count=0,
            live_active_order_count=0,
        )
        reasons = paper_session_resume_block_reasons(snapshot)
        self.assertGreaterEqual(len(reasons), 2)
        self.assertTrue(any("STALE_REVIEW" in reason for reason in reasons))
        self.assertTrue(any("LIVE" in reason for reason in reasons))

    def test_invalid_snapshot_and_unknown_counts_fail_closed(self):
        self.assertTrue(paper_session_resume_block_reasons(None))
        snapshot = healthy_snapshot(paper_stale_count="unknown")
        self.assertTrue(paper_session_resume_block_reasons(snapshot))

    def test_unresolved_in_memory_positions_block_resume(self):
        reasons = paper_session_resume_block_reasons(
            healthy_snapshot(), unresolved_memory_positions=1
        )
        self.assertTrue(any("памяти процесса" in reason.lower() for reason in reasons))

    def test_unknown_in_memory_quarantine_count_fails_closed(self):
        reasons = paper_session_resume_block_reasons(
            healthy_snapshot(), unresolved_memory_positions="unknown"
        )
        self.assertTrue(reasons)


if __name__ == "__main__":
    unittest.main()
