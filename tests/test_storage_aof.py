"""Durability and atomicity tests for the local Redis-compatible AOF fallback."""
from __future__ import annotations

import asyncio
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from storage.db_manager import DBManager, _InMemory


class InMemoryAOFTests(unittest.IsolatedAsyncioTestCase):
    async def test_mutations_survive_reload_and_compaction(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "fallback.aof")
            store = _InMemory(path)

            await asyncio.gather(
                *(store.set(f"key:{index}", f"value:{index}") for index in range(40))
            )
            await asyncio.gather(
                *(store.lpush_trim("events", str(index), 7) for index in range(40))
            )
            await store.compact_aof()

            restored = _InMemory(path)
            for index in range(40):
                self.assertEqual(await restored.get(f"key:{index}"), f"value:{index}")
            events = await restored.lrange("events", 0, -1)
            self.assertEqual(len(events), 7)
            self.assertEqual(len(set(events)), 7)

    async def test_atomic_batch_list_write_survives_reload_and_preserves_newest_first_order(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "fallback.aof")
            store = _InMemory(path)
            await store.lpush_many_trim("shadow", ["oldest", "middle", "newest"], 5)
            await store.lpush_many_trim("shadow", ["new", "newer"], 4)

            self.assertEqual(
                await store.lrange("shadow", 0, -1),
                ["newer", "new", "newest", "middle"],
            )
            restored = _InMemory(path)
            self.assertEqual(
                await restored.lrange("shadow", 0, -1),
                ["newer", "new", "newest", "middle"],
            )

    async def test_failed_atomic_batch_write_does_not_mutate_memory(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = _InMemory(str(Path(directory) / "fallback.aof"))
            await store.lpush_many_trim("shadow", ["existing"], 5)
            before = await store.lrange("shadow", 0, -1)
            with patch.object(store, "_sync_write_aof", side_effect=OSError("disk full")):
                with self.assertRaises(OSError):
                    await store.lpush_many_trim("shadow", ["partial", "batch"], 5)
            self.assertEqual(await store.lrange("shadow", 0, -1), before)

    async def test_batch_journal_survives_compaction_and_restart(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "fallback.aof")
            store = _InMemory(path)
            await store.lpush_many_trim("shadow", ["oldest", "middle", "newest"], 5)
            await store.lpush_many_trim("shadow", ["new", "newer"], 4)
            await store.compact_aof()

            restored = _InMemory(path)
            self.assertEqual(
                await restored.lrange("shadow", 0, -1),
                ["newer", "new", "newest", "middle"],
            )

    async def test_compaction_encode_failure_preserves_previous_journal(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fallback.aof"
            store = _InMemory(str(path))
            await store.set("stable", "value")
            original = path.read_bytes()

            with self.assertRaises(ValueError):
                store._sync_compact_aof({"invalid": float("nan")})

            self.assertEqual(path.read_bytes(), original)
            self.assertEqual(
                sorted(item.name for item in Path(directory).iterdir()), ["fallback.aof"],
            )
            restored = _InMemory(str(path))
            self.assertEqual(await restored.get("stable"), "value")

    async def test_compaction_rejects_invalid_snapshot_without_replacing_journal(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fallback.aof"
            store = _InMemory(str(path))
            await store.set("stable", "value")
            original = path.read_bytes()
            invalid_snapshots = (
                {"bad-scalar": 7},
                {"bad-list": ["valid", object()]},
                {"": "empty-key"},
            )
            for snapshot in invalid_snapshots:
                with self.subTest(snapshot=snapshot):
                    with self.assertRaises(ValueError):
                        store._sync_compact_aof(snapshot)
                    self.assertEqual(path.read_bytes(), original)
                    self.assertEqual(
                        sorted(item.name for item in Path(directory).iterdir()),
                        ["fallback.aof"],
                    )
            valid_mixed_snapshot = {"stable": "value", "active": ["newest", "oldest"]}
            store._sync_compact_aof(valid_mixed_snapshot)
            restored = _InMemory(str(path))
            self.assertEqual(await restored.get("stable"), "value")
            self.assertEqual(await restored.lrange("active", 0, -1), ["newest", "oldest"])

    async def test_compaction_fsyncs_parent_directory_after_atomic_replace(self) -> None:
        if os.name == "nt":
            self.skipTest("Directory fsync is not supported on Windows")
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "fallback.aof")
            store = _InMemory(path)
            await store.set("stable", "value")
            real_fsync = os.fsync
            with patch("storage.db_manager.os.fsync", wraps=real_fsync) as fsync:
                await store.compact_aof()
            self.assertGreaterEqual(fsync.call_count, 2)

    async def test_batch_write_rejects_lossy_or_non_positive_limits(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = _InMemory(str(Path(directory) / "fallback.aof"))
            for invalid_limit in (True, False, 1.5, 0, -1, float("nan"), float("inf")):
                with self.subTest(max_len=invalid_limit):
                    with self.assertRaisesRegex(ValueError, "positive integer"):
                        await store.lpush_many_trim("shadow", ["row"], invalid_limit)
            self.assertEqual(await store.lrange("shadow", 0, -1), [])

    async def test_corrupt_legacy_trim_events_reject_lossy_limits(self) -> None:
        invalid_events = (
            {"cmd": "lpush_trim", "key": "events", "list_val": "row", "max_len": 1.5},
            {
                "cmd": "trade_write", "key": "trade", "val": "payload",
                "list_key": "active", "list_val": "row", "max_len": 1.5,
            },
            {"cmd": "lpush_trim", "key": "events", "list_val": "row", "max_len": True},
            {
                "cmd": "trade_write", "key": "trade", "val": "payload",
                "list_key": "active", "list_val": "row", "max_len": True,
            },
        )
        with tempfile.TemporaryDirectory() as directory:
            for index, event in enumerate(invalid_events):
                with self.subTest(event=event):
                    path = Path(directory) / f"corrupt-{index}.aof"
                    path.write_text(
                        json.dumps(event, allow_nan=False) + "\n",
                        encoding="utf-8",
                    )
                    store = _InMemory(str(path))
                    with self.assertRaisesRegex(RuntimeError, "fail-closed"):
                        await store.ping()

    async def test_corrupt_batch_event_with_fractional_limit_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fallback.aof"
            path.write_text(
                '{"cmd":"lpush_many_trim","key":"shadow","list_values":["row"],"max_len":1.5}\\n',
                encoding="utf-8",
            )
            store = _InMemory(str(path))
            with self.assertRaisesRegex(RuntimeError, "fail-closed"):
                await store.lrange("shadow", 0, -1)

    async def test_concurrent_compaction_does_not_lose_concurrent_writes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "fallback.aof")
            store = _InMemory(path)

            async def write_batch() -> None:
                for index in range(30):
                    await store.set(f"concurrent:{index}", str(index))

            await asyncio.gather(
                write_batch(),
                *(store.compact_aof() for _ in range(12)),
            )
            restored = _InMemory(path)
            for index in range(30):
                self.assertEqual(await restored.get(f"concurrent:{index}"), str(index))

    async def test_failed_disk_write_does_not_publish_mutation_in_memory(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = _InMemory(str(Path(directory) / "fallback.aof"))
            with patch.object(store, "_sync_write_aof", side_effect=OSError("disk full")):
                with self.assertRaises(OSError):
                    await store.set("must-not-appear", "value")
            self.assertIsNone(await store.get("must-not-appear"))

    async def test_corrupt_aof_fails_closed_instead_of_restoring_partial_state(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fallback.aof"
            path.write_text('{"cmd":"set","key":"good","val":"before"}\n{broken json}\n', encoding="utf-8")
            store = _InMemory(str(path))

            with self.assertRaisesRegex(RuntimeError, "fail-closed"):
                await store.get("good")
            with self.assertRaisesRegex(RuntimeError, "fail-closed"):
                await store.set("new", "value")
            with self.assertRaisesRegex(RuntimeError, "fail-closed"):
                await store.ping()

    async def test_active_position_read_fails_closed_on_corrupt_trade_record(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = _InMemory(str(Path(directory) / "fallback.aof"))
            await store.set("piluitus:trade:PAPER_CORRUPT", "{not-json")
            database = DBManager()
            database._redis = store

            with self.assertRaisesRegex(RuntimeError, "Некорректная запись активной позиции"):
                await database.get_active_positions()

    async def test_paper_session_snapshot_fails_closed_on_corrupt_trade_record(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = _InMemory(str(Path(directory) / "fallback.aof"))
            await store.set("piluitus:trade:PAPER_CORRUPT", "{not-json")
            database = DBManager()
            database._redis = store

            with self.assertRaisesRegex(RuntimeError, "Некорректная запись журнала сделок"):
                await database.get_paper_session_snapshot()

    async def test_atomic_trade_write_restores_trade_and_active_order_index(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = _InMemory(str(Path(directory) / "fallback.aof"))
            database = DBManager()
            database._redis = store
            trade = {
                "id": "PAPER_ATOMIC_1",
                "mode": "PAPER",
                "status": "OPEN",
                "ticker": "SBER",
                "volume": 10,
            }
            await database.log_trade("PAPER_ATOMIC_1", trade)

            restored = _InMemory(store.aof_path)
            trade_payload = await restored.get("piluitus:trade:PAPER_ATOMIC_1")
            self.assertIsNotNone(trade_payload)
            self.assertEqual(__import__("json").loads(trade_payload), trade)
            index_rows = await restored.lrange("piluitus:active_orders", 0, -1)
            self.assertEqual(len(index_rows), 1)
            index_item = __import__("json").loads(index_rows[0])
            self.assertEqual(index_item["id"], "PAPER_ATOMIC_1")
            self.assertEqual(index_item["data"], trade)



    async def test_corrupt_aof_event_payload_schemas_fail_closed(self) -> None:
        invalid_events = (
            {"cmd": "set", "key": "value", "val": {"unexpected": "object"}},
            {"cmd": "lpush", "key": "events", "val": 7},
            {"cmd": "del_many", "key": "__delete__", "keys": ["valid", ""]},
            {"cmd": "ltrim", "key": "events", "start": 0.5, "end": -1},
            {"cmd": "ltrim", "key": "events", "start": True, "end": -1},
            {
                "cmd": "trade_write", "key": "trade", "val": {"unexpected": "object"},
                "list_key": "active", "list_val": "row", "max_len": 5,
            },
        )
        with tempfile.TemporaryDirectory() as directory:
            for index, event in enumerate(invalid_events):
                with self.subTest(event=event):
                    path = Path(directory) / f"invalid-schema-{index}.aof"
                    path.write_text(
                        json.dumps(event, allow_nan=False) + "\n",
                        encoding="utf-8",
                    )
                    store = _InMemory(str(path))
                    with self.assertRaisesRegex(RuntimeError, "fail-closed"):
                        await store.ping()

    async def test_valid_ltrim_replay_preserves_redis_inclusive_bounds(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "fallback.aof"
            events = (
                {"cmd": "lpush", "key": "events", "val": "old"},
                {"cmd": "lpush", "key": "events", "val": "middle"},
                {"cmd": "lpush", "key": "events", "val": "new"},
                {"cmd": "ltrim", "key": "events", "start": 1, "end": -1},
            )
            path.write_text(
                "".join(json.dumps(event) + "\n" for event in events),
                encoding="utf-8",
            )
            store = _InMemory(str(path))
            self.assertEqual(await store.lrange("events", 0, -1), ["middle", "old"])

    async def test_list_write_limits_reject_fractional_and_boolean_values(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = _InMemory(str(Path(directory) / "fallback.aof"))
            for invalid_limit in (True, False, 1.5):
                with self.subTest(max_len=invalid_limit):
                    with self.assertRaisesRegex(ValueError, "integer"):
                        await store.lpush_trim("events", "row", invalid_limit)
                    with self.assertRaisesRegex(ValueError, "integer"):
                        await store.set_and_lpush_trim(
                            "trade", "{}", "active", "row", invalid_limit,
                        )
            self.assertEqual(await store.lrange("events", 0, -1), [])
            self.assertEqual(await store.lrange("active", 0, -1), [])


    async def test_list_operations_reject_wrongtype_before_journaling(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "wrongtype.aof"
            store = _InMemory(str(path))
            await store.set("scalar", "value")
            original_journal = path.read_text(encoding="utf-8")
            invalid_operations = (
                store.lpush("scalar", "row"),
                store.lpush_trim("scalar", "row", 5),
                store.lpush_many_trim("scalar", ["row"], 5),
                store.ltrim("scalar", 0, -1),
            )
            for operation in invalid_operations:
                with self.subTest(operation=operation):
                    with self.assertRaisesRegex(TypeError, "WRONGTYPE"):
                        await operation
            self.assertEqual(path.read_text(encoding="utf-8"), original_journal)
            self.assertEqual(await store.get("scalar"), "value")
            restored = _InMemory(str(path))
            self.assertEqual(await restored.get("scalar"), "value")

    async def test_atomic_trade_write_validates_list_target_before_mutation(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "trade-wrongtype.aof"
            store = _InMemory(str(path))
            await store.set("active", "not-a-list")
            original_journal = path.read_text(encoding="utf-8")
            with self.assertRaisesRegex(TypeError, "WRONGTYPE"):
                await store.set_and_lpush_trim(
                    "piluitus:trade:1", "{}", "active", "order", 10,
                )
            with self.assertRaisesRegex(ValueError, "must differ"):
                await store.set_and_lpush_trim(
                    "same", "{}", "same", "order", 10,
                )
            self.assertEqual(path.read_text(encoding="utf-8"), original_journal)
            self.assertIsNone(await store.get("piluitus:trade:1"))
            self.assertEqual(await store.get("active"), "not-a-list")
            restored = _InMemory(str(path))
            self.assertEqual(await restored.get("active"), "not-a-list")
            self.assertIsNone(await restored.get("piluitus:trade:1"))

    async def test_invalid_list_operation_arguments_do_not_append_aof(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "invalid-input.aof"
            store = _InMemory(str(path))
            invalid_calls = (
                store.set("", "value"),
                store.set("key", object()),
                store.lpush("list", object()),
                store.lpush_many_trim("", ["row"], 5),
                store.ltrim("list", 0.5, -1),
                store.ltrim("list", True, -1),
            )
            for operation in invalid_calls:
                with self.subTest(operation=operation):
                    with self.assertRaises(ValueError):
                        await operation
            self.assertFalse(path.exists())
            self.assertEqual(await store.lrange("list", 0, -1), [])

    async def test_read_operations_enforce_redis_key_types_and_integer_bounds(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = _InMemory(str(Path(directory) / "read-types.aof"))
            await store.set("scalar", "value")
            await store.lpush("list", "row")

            self.assertEqual(await store.get("scalar"), "value")
            self.assertIsNone(await store.get("missing"))
            self.assertEqual(await store.lrange("list", 0, -1), ["row"])

            with self.assertRaisesRegex(TypeError, "WRONGTYPE"):
                await store.get("list")
            with self.assertRaisesRegex(TypeError, "WRONGTYPE"):
                await store.lrange("scalar", 0, -1)

            for start, end in ((0.5, -1), (True, -1), (0, False)):
                with self.subTest(start=start, end=end):
                    with self.assertRaisesRegex(ValueError, "bounds must be integers"):
                        await store.lrange("list", start, end)

    async def test_replay_rejects_wrongtype_list_events_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "wrongtype-replay.aof"
            events = (
                {"cmd": "set", "key": "scalar", "val": "value"},
                {"cmd": "lpush", "key": "scalar", "val": "row"},
            )
            path.write_text(
                "".join(json.dumps(event) + "\n" for event in events),
                encoding="utf-8",
            )
            store = _InMemory(str(path))
            with self.assertRaisesRegex(RuntimeError, "fail-closed"):
                await store.ping()

    async def test_atomic_paper_close_persists_trade_and_both_journals_across_restart(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "paper-close.aof")
            store = _InMemory(path)
            db = DBManager()
            db._redis = store
            closed = {
                "id": "PAPER-CLOSE-1",
                "mode": "PAPER",
                "status": "CLOSED",
                "ticker": "SBER",
                "side": "BUY",
                "pnl": 12.5,
            }

            await db.persist_paper_closed_trade("PAPER-CLOSE-1", closed)

            trade_key = "piluitus:trade:PAPER-CLOSE-1"
            closed_key = "piluitus:paper:closed_trades"
            history_key = "piluitus:trade_history"
            encoded = json.dumps(closed, ensure_ascii=False, allow_nan=False)
            self.assertEqual(await store.get(trade_key), encoded)
            self.assertEqual(await store.lrange(closed_key, 0, -1), [encoded])
            self.assertEqual(await store.lrange(history_key, 0, -1), [encoded])

            restored = _InMemory(path)
            self.assertEqual(await restored.get(trade_key), encoded)
            self.assertEqual(await restored.lrange(closed_key, 0, -1), [encoded])
            self.assertEqual(await restored.lrange(history_key, 0, -1), [encoded])

    async def test_failed_atomic_paper_close_does_not_publish_partial_state(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            store = _InMemory(str(Path(directory) / "paper-close-failure.aof"))
            db = DBManager()
            db._redis = store
            closed = {
                "id": "PAPER-CLOSE-FAIL",
                "mode": "PAPER",
                "status": "CLOSED",
            }

            with patch.object(store, "_sync_write_aof", side_effect=OSError("disk full")):
                with self.assertRaisesRegex(OSError, "disk full"):
                    await db.persist_paper_closed_trade("PAPER-CLOSE-FAIL", closed)

            self.assertIsNone(await store.get("piluitus:trade:PAPER-CLOSE-FAIL"))
            self.assertEqual(await store.lrange("piluitus:paper:closed_trades", 0, -1), [])
            self.assertEqual(await store.lrange("piluitus:trade_history", 0, -1), [])

    async def test_atomic_paper_close_retry_is_idempotent_across_restart(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "fallback.aof")
            store = _InMemory(path)
            database = DBManager()
            database._redis = store
            trade = {
                "id": "PAPER_CLOSE_RETRY_1",
                "mode": "PAPER",
                "status": "CLOSED",
                "ticker": "SBER",
                "side": "BUY",
                "volume": 5,
                "entry_price": 250.0,
                "exit_price": 251.0,
                "pnl": 5.0,
                "total_commission_rub": 1.0,
            }

            await database.persist_paper_closed_trade(trade["id"], trade)
            await database.persist_paper_closed_trade(trade["id"], dict(trade))
            self.assertEqual(
                await store.lrange("piluitus:paper:closed_trades", 0, -1),
                [json.dumps(trade, ensure_ascii=False, allow_nan=False)],
            )
            self.assertEqual(
                await store.lrange("piluitus:trade_history", 0, -1),
                [json.dumps(trade, ensure_ascii=False, allow_nan=False)],
            )

            restored = _InMemory(path)
            self.assertEqual(
                await restored.lrange("piluitus:paper:closed_trades", 0, -1),
                [json.dumps(trade, ensure_ascii=False, allow_nan=False)],
            )
            self.assertEqual(
                await restored.lrange("piluitus:trade_history", 0, -1),
                [json.dumps(trade, ensure_ascii=False, allow_nan=False)],
            )

    async def test_atomic_paper_close_retry_rejects_conflicting_payload_without_poisoning_aof(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "fallback.aof")
            store = _InMemory(path)
            database = DBManager()
            database._redis = store
            trade = {
                "id": "PAPER_CLOSE_RETRY_2",
                "mode": "PAPER",
                "status": "CLOSED",
                "ticker": "SBER",
                "side": "BUY",
                "volume": 5,
                "entry_price": 250.0,
                "exit_price": 251.0,
                "pnl": 5.0,
            }
            await database.persist_paper_closed_trade(trade["id"], trade)
            with self.assertRaisesRegex(ValueError, "Conflicting PAPER close"):
                await database.persist_paper_closed_trade(
                    trade["id"], {**trade, "pnl": 500.0},
                )

            restored = _InMemory(path)
            persisted = await restored.get(f"piluitus:trade:{trade['id']}")
            self.assertEqual(json.loads(persisted), trade)
            self.assertEqual(len(await restored.lrange("piluitus:paper:closed_trades", 0, -1)), 1)
            self.assertEqual(len(await restored.lrange("piluitus:trade_history", 0, -1)), 1)

    async def test_atomic_paper_close_rejects_mismatched_or_non_closed_identity(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            db = DBManager()
            db._redis = _InMemory(str(Path(directory) / "paper-close-validation.aof"))
            closed = {
                "id": "PAPER-CLOSE-VALID",
                "mode": "PAPER",
                "status": "CLOSED",
            }

            with self.assertRaisesRegex(ValueError, "does not match"):
                await db.persist_paper_closed_trade("PAPER-CLOSE-OTHER", closed)
            with self.assertRaisesRegex(ValueError, "Only PAPER"):
                await db.persist_paper_closed_trade(
                    "PAPER-CLOSE-VALID", {**closed, "mode": "LIVE"},
                )
            with self.assertRaisesRegex(ValueError, "Only CLOSED"):
                await db.persist_paper_closed_trade(
                    "PAPER-CLOSE-VALID", {**closed, "status": "OPEN"},
                )

if __name__ == "__main__":
    unittest.main()
