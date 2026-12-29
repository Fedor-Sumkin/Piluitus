from __future__ import annotations

import json
import os
import tempfile
import unittest

from storage.db_manager import DBManager, _InMemory


class PaperSessionArchiveTests(unittest.IsolatedAsyncioTestCase):
    async def test_reset_archives_unresolved_positions_and_removes_them_from_active_session(self):
        with tempfile.TemporaryDirectory() as directory:
            client = _InMemory(aof_path=os.path.join(directory, "paper-test.aof"))
            db = DBManager()
            db._redis = client

            open_trade = {
                "id": "PAPER_OPEN_1", "mode": "PAPER", "status": "OPEN",
                "ticker": "SBER", "side": "BUY", "volume": 4,
                "entry_price": 296.53, "stop_loss": 295.75, "take_profit": 298.10,
            }
            stale_trade = {
                "id": "PAPER_STALE_1", "mode": "PAPER", "status": "STALE_REVIEW",
                "reconciliation_status": "REVIEW_REQUIRED",
                "ticker": "VTBR", "side": "BUY", "volume": 8,
                "entry_price": 60.32, "stop_loss": 60.16, "take_profit": 60.62,
            }
            closed_trade = {
                "id": "PAPER_CLOSED_1", "mode": "PAPER", "status": "CLOSED",
                "ticker": "GAZP", "side": "BUY", "pnl": 12.5,
            }
            for trade in (open_trade, stale_trade, closed_trade):
                await client.set(
                    f"piluitus:trade:{trade['id']}",
                    json.dumps(trade, ensure_ascii=False),
                )

            await client.lpush(
                "piluitus:active_orders",
                json.dumps({"id": "PAPER_OPEN_1", "mode": "PAPER"}),
            )
            await client.lpush(
                "piluitus:active_orders",
                json.dumps({"id": "PAPER_STALE_1", "mode": "PAPER"}),
            )
            await client.lpush(
                "piluitus:paper:closed_trades",
                json.dumps(closed_trade),
            )

            result = await db.clear_paper_session(run_id="paper-run-001")

            self.assertEqual(result["archived_open_paper_positions"], 1)
            self.assertEqual(result["archived_stale_paper_positions"], 1)
            self.assertEqual(result["archived_unresolved_paper_positions"], 2)
            self.assertIsNone(result["archived_run_id"])
            archived_raw = await client.get(
                "piluitus:paper:archive:session:legacy-pre-session"
            )
            archived = json.loads(archived_raw)
            self.assertEqual(archived["archive_type"], "PAPER_RUN")
            self.assertIsNone(archived["run_id"])
            self.assertEqual(archived["archive_id"], "legacy-pre-session")
            self.assertEqual(archived["next_run_id"], "paper-run-001")
            self.assertEqual(len(archived["paper_trades"]), 3)
            self.assertEqual(len(archived["paper_closed_journal_raw"]), 1)
            self.assertEqual(len(archived["paper_active_orders_raw"]), 2)
            self.assertIsNone(await client.get("piluitus:trade:PAPER_OPEN_1"))
            self.assertIsNone(await client.get("piluitus:trade:PAPER_STALE_1"))
            self.assertIsNone(await client.get("piluitus:trade:PAPER_CLOSED_1"))

            for trade_id, original_status in (
                ("PAPER_OPEN_1", "OPEN"),
                ("PAPER_STALE_1", "STALE_REVIEW"),
            ):
                raw_archive = await client.get(
                    f"piluitus:paper:archive:position:{trade_id}"
                )
                self.assertIsNotNone(raw_archive)
                archive = json.loads(raw_archive)
                self.assertEqual(archive["original_status"], original_status)
                self.assertEqual(archive["trade"]["id"], trade_id)
                self.assertFalse(archive["realized_pnl_created"])
                self.assertFalse(archive["exit_price_created"])

            self.assertEqual(
                await client.lrange("piluitus:active_orders", 0, -1), []
            )
            self.assertEqual(
                await client.lrange("piluitus:paper:closed_trades", 0, -1), []
            )
            snapshot = await db.get_paper_session_snapshot()
            self.assertEqual(snapshot["paper_trade_count"], 0)
            self.assertEqual(snapshot["paper_active_order_count"], 0)


    async def test_archive_uses_previous_active_run_id_and_records_next_run(self):
        with tempfile.TemporaryDirectory() as directory:
            client = _InMemory(aof_path=os.path.join(directory, "paper-test.aof"))
            db = DBManager()
            db._redis = client
            await client.set(
                "piluitus:paper:session:active",
                json.dumps({"run_id": "previous-run-007", "status": "RUNNING"}),
            )
            await client.set(
                "piluitus:trade:PAPER_OLD_1",
                json.dumps({
                    "id": "PAPER_OLD_1", "mode": "PAPER", "status": "CLOSED",
                    "ticker": "SBER", "side": "BUY", "pnl": 10.0,
                    "session_id": "previous-run-007",
                }),
            )

            result = await db.clear_paper_session(run_id="next-run-008")
            self.assertEqual(result["archived_run_id"], "previous-run-007")
            archived = json.loads(
                await client.get(
                    "piluitus:paper:archive:session:previous-run-007"
                )
            )
            self.assertEqual(archived["run_id"], "previous-run-007")
            self.assertEqual(archived["next_run_id"], "next-run-008")
            self.assertEqual(
                archived["previous_active_session"]["status"], "RUNNING"
            )
            self.assertEqual(
                archived["paper_trades"][0]["session_id"], "previous-run-007"
            )


    async def test_existing_archive_is_reused_without_overwriting(self):
        with tempfile.TemporaryDirectory() as directory:
            client = _InMemory(aof_path=os.path.join(directory, "paper-test.aof"))
            db = DBManager()
            db._redis = client
            await client.set(
                "piluitus:paper:session:active",
                json.dumps({"run_id": "paper-run-002", "status": "RUNNING"}),
            )
            await client.set(
                "piluitus:paper:archive:session:paper-run-002",
                json.dumps({"run_id": "paper-run-002", "marker": "original"}),
            )

            result = await db.clear_paper_session(run_id="paper-run-003")
            self.assertTrue(result["archive_reused"])

            preserved = json.loads(
                await client.get("piluitus:paper:archive:session:paper-run-002")
            )
            self.assertEqual(preserved["marker"], "original")


if __name__ == "__main__":
    unittest.main()
