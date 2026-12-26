from __future__ import annotations

import json
import unittest
from unittest.mock import AsyncMock, patch

from storage.db_manager import DBManager, RedisClient


class FakeRedis:
    def __init__(self, values):
        self.values = dict(values)

    async def scan(self, cursor=0, match=None, count=200):
        keys = [key.encode() for key in self.values if key.startswith("piluitus:paper:archive:position:")]
        return 0, keys

    async def get(self, key):
        return self.values.get(key)

    async def set(self, key, value, ex=None):
        self.values[key] = value
        return True

    async def delete(self, key):
        self.values.pop(key, None)
        return 1


def paper_trade(order_id="PAPER_1", status="OPEN", **overrides):
    row = {
        "id": order_id, "mode": "PAPER", "status": status,
        "ticker": "SBER", "side": "BUY", "entry_price": 100.0,
        "stop_loss": 99.0, "initial_stop_loss": 99.0,
        "take_profit": 102.0, "volume": 10, "lots": 1,
        "original_volume": 10, "original_lots": 1,
        "paper_trailing_enabled": True, "paper_trailing_armed": True,
        "paper_trailing_high_water_price": 101.0,
    }
    row.update(overrides)
    return row


class DBPaperPositionRestoreTests(unittest.IsolatedAsyncioTestCase):
    async def test_complete_open_position_is_restored_and_archive_removed(self):
        archive_key = "piluitus:paper:archive:position:PAPER_1"
        client = FakeRedis({archive_key: json.dumps({
            "trade_id": "PAPER_1", "original_status": "OPEN", "trade": paper_trade(),
        })})
        db = DBManager()
        db._redis = client

        async def write_trade(order_id, trade_dict, client=None, **kwargs):
            await client.set(f"piluitus:trade:{order_id}", json.dumps(trade_dict))

        with patch.object(RedisClient, "write_trade", new=AsyncMock(side_effect=write_trade)):
            result = await db.restore_archived_paper_positions()

        restored = json.loads(client.values["piluitus:trade:PAPER_1"])
        self.assertEqual(result["restored_open_positions"], 1)
        self.assertEqual(restored["status"], "OPEN")
        self.assertTrue(restored["restored_after_restart"])
        self.assertEqual(restored["paper_trailing_high_water_price"], 101.0)
        self.assertNotIn(archive_key, client.values)

    async def test_invalid_open_position_is_reinserted_as_stale_review(self):
        archive_key = "piluitus:paper:archive:position:PAPER_2"
        client = FakeRedis({archive_key: json.dumps({
            "trade_id": "PAPER_2", "original_status": "OPEN",
            "trade": paper_trade("PAPER_2", stop_loss=103.0),
        })})
        db = DBManager()
        db._redis = client

        async def write_trade(order_id, trade_dict, client=None, **kwargs):
            await client.set(f"piluitus:trade:{order_id}", json.dumps(trade_dict))

        with patch.object(RedisClient, "write_trade", new=AsyncMock(side_effect=write_trade)):
            result = await db.restore_archived_paper_positions()

        restored = json.loads(client.values["piluitus:trade:PAPER_2"])
        self.assertEqual(result["positions_requiring_review"], 1)
        self.assertEqual(restored["status"], "STALE_REVIEW")
        self.assertEqual(restored["reconciliation_status"], "REVIEW_REQUIRED")

    async def test_non_paper_archive_is_not_restored(self):
        archive_key = "piluitus:paper:archive:position:LIVE_1"
        client = FakeRedis({archive_key: json.dumps({
            "trade_id": "LIVE_1", "original_status": "OPEN",
            "trade": paper_trade("LIVE_1", mode="LIVE"),
        })})
        db = DBManager()
        db._redis = client
        with patch.object(RedisClient, "write_trade", new=AsyncMock()) as writer:
            result = await db.restore_archived_paper_positions()
        self.assertEqual(result["restored_open_positions"], 0)
        writer.assert_not_awaited()
        self.assertIn(archive_key, client.values)


    async def test_archive_identity_mismatch_is_retained_without_overwriting_trade(self):
        archive_key = "piluitus:paper:archive:position:PAPER_4"
        client = FakeRedis({archive_key: json.dumps({
            "trade_id": "PAPER_OTHER", "original_status": "OPEN",
            "trade": paper_trade("PAPER_4"),
        })})
        db = DBManager()
        db._redis = client
        with patch.object(RedisClient, "write_trade", new=AsyncMock()) as writer:
            result = await db.restore_archived_paper_positions()
        writer.assert_not_awaited()
        self.assertIn(archive_key, client.values)
        self.assertEqual(result["malformed_archives"], 1)
        self.assertEqual(result["unresolved_position_ids"], ["PAPER_OTHER"])

    async def test_duplicate_archive_ids_are_all_retained_without_restore(self):
        first = "piluitus:paper:archive:position:PAPER_DUP"
        second = "piluitus:paper:archive:position:PAPER_DUP_COPY"
        client = FakeRedis({
            first: json.dumps({"trade_id": "PAPER_DUP", "original_status": "OPEN",
                               "trade": paper_trade("PAPER_DUP")}),
            second: json.dumps({"trade_id": "PAPER_DUP", "original_status": "OPEN",
                                "trade": paper_trade("PAPER_DUP")}),
        })
        db = DBManager()
        db._redis = client
        with patch.object(RedisClient, "write_trade", new=AsyncMock()) as writer:
            result = await db.restore_archived_paper_positions()
        writer.assert_not_awaited()
        self.assertIn(first, client.values)
        self.assertIn(second, client.values)
        self.assertEqual(result["malformed_archives"], 2)
        self.assertEqual(result["unresolved_position_ids"], ["PAPER_DUP"])

    async def test_existing_trade_journal_row_is_never_overwritten(self):
        archive_key = "piluitus:paper:archive:position:PAPER_5"
        existing = paper_trade("PAPER_5", status="CLOSED", pnl=7.0)
        client = FakeRedis({
            archive_key: json.dumps({"trade_id": "PAPER_5", "original_status": "OPEN",
                                     "trade": paper_trade("PAPER_5")}),
            "piluitus:trade:PAPER_5": json.dumps(existing),
        })
        db = DBManager()
        db._redis = client
        with patch.object(RedisClient, "write_trade", new=AsyncMock()) as writer:
            result = await db.restore_archived_paper_positions()
        writer.assert_not_awaited()
        self.assertIn(archive_key, client.values)
        preserved = json.loads(client.values["piluitus:trade:PAPER_5"])
        self.assertEqual(preserved["status"], "CLOSED")
        self.assertEqual(preserved["pnl"], 7.0)
        self.assertEqual(result["malformed_archives"], 1)

    async def test_restore_retry_after_archive_delete_failure_is_idempotent(self):
        archive_key = "piluitus:paper:archive:position:PAPER_6"
        client = FakeRedis({archive_key: json.dumps({
            "trade_id": "PAPER_6", "original_status": "OPEN",
            "trade": paper_trade("PAPER_6"),
        })})
        db = DBManager()
        db._redis = client
        original_delete = client.delete
        failed_once = {"value": False}
        async def fail_archive_delete_once(key):
            if key == archive_key and not failed_once["value"]:
                failed_once["value"] = True
                raise RuntimeError("temporary delete failure")
            return await original_delete(key)
        client.delete = fail_archive_delete_once
        async def write_trade(order_id, trade_dict, client=None, **kwargs):
            await client.set(f"piluitus:trade:{order_id}", json.dumps(trade_dict))
        with patch.object(RedisClient, "write_trade", new=AsyncMock(side_effect=write_trade)):
            with self.assertRaises(RuntimeError):
                await db.restore_archived_paper_positions()
            result = await db.restore_archived_paper_positions()
        self.assertEqual(result["restored_open_positions"], 1)
        self.assertNotIn(archive_key, client.values)
        restored = json.loads(client.values["piluitus:trade:PAPER_6"])
        self.assertEqual(restored["restored_from_archive"], archive_key)


if __name__ == "__main__":
    unittest.main()
