from __future__ import annotations

import unittest
from unittest.mock import AsyncMock

from config import FINAM_TRADE_LOT_SIZES
from execution_layer import BaseExecutionEngine


class PaperRestartQuarantineTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.engine = object.__new__(BaseExecutionEngine)
        self.engine.paper_mode = True
        self.engine._unreconciled_paper_positions = {}

    async def test_full_journal_read_failure_keeps_entry_lock_and_never_falls_back(self) -> None:
        db = type("DB", (), {})()
        db.get_all_daily_trades = AsyncMock(side_effect=RuntimeError("storage unavailable"))
        db.get_active_positions = AsyncMock(return_value={})

        with self.assertRaises(RuntimeError):
            await self.engine.quarantine_unreconciled_paper_positions(db)

        db.get_active_positions.assert_not_awaited()
        self.assertTrue(self.engine._unreconciled_paper_positions)
        self.assertIn("__PAPER_JOURNAL_UNAVAILABLE__", self.engine._unreconciled_paper_positions)

    async def test_missing_full_journal_api_fails_closed(self) -> None:
        db = type("DB", (), {"get_active_positions": AsyncMock(return_value={})})()

        with self.assertRaises(RuntimeError):
            await self.engine.quarantine_unreconciled_paper_positions(db)

        db.get_active_positions.assert_not_awaited()
        self.assertTrue(self.engine._unreconciled_paper_positions)

    async def test_non_mapping_full_journal_fails_closed(self) -> None:
        db = type("DB", (), {
            "get_all_daily_trades": AsyncMock(return_value=[]),
            "get_active_positions": AsyncMock(return_value={}),
        })()

        with self.assertRaises(RuntimeError):
            await self.engine.quarantine_unreconciled_paper_positions(db)

        db.get_active_positions.assert_not_awaited()
        self.assertTrue(self.engine._unreconciled_paper_positions)

    async def test_failed_quarantine_write_keeps_discovered_position_locked_in_memory(self) -> None:
        db = type("DB", (), {
            "get_all_daily_trades": AsyncMock(return_value={
                "PAPER_OLD": {
                    "status": "OPEN",
                    "mode": "PAPER",
                    "ticker": "SBER",
                    "side": "BUY",
                    "entry_price": 100.0,
                    "stop_loss": 99.0,
                    "take_profit": 102.0,
                }
            }),
            "set_json": AsyncMock(side_effect=RuntimeError("write failed")),
        })()

        with self.assertRaises(RuntimeError):
            await self.engine.quarantine_unreconciled_paper_positions(db)

        self.assertIn("PAPER_OLD", self.engine._unreconciled_paper_positions)
        self.assertEqual(
            self.engine._unreconciled_paper_positions["PAPER_OLD"]["reconciliation_status"],
            "REVIEW_REQUIRED",
        )

    async def test_malformed_trade_record_keeps_entry_gate_locked(self) -> None:
        db = type("DB", (), {
            "get_all_daily_trades": AsyncMock(return_value={"UNKNOWN_ID": ["broken"]}),
        })()

        quarantined = await self.engine.quarantine_unreconciled_paper_positions(db)

        self.assertEqual(quarantined, 0)
        self.assertIn("UNKNOWN_ID", self.engine._unreconciled_paper_positions)
        self.assertEqual(
            self.engine._unreconciled_paper_positions["UNKNOWN_ID"]["reconciliation_status"],
            "JOURNAL_RECORD_INVALID",
        )

    async def test_existing_stale_review_is_preserved_across_restart(self) -> None:
        stale = {
            "status": "STALE_REVIEW",
            "mode": "PAPER",
            "reconciliation_status": "REVIEW_REQUIRED",
            "ticker": "SBER",
            "side": "BUY",
            "entry_price": 100.0,
            "stop_loss": 99.0,
            "take_profit": 102.0,
        }
        db = type("DB", (), {
            "get_all_daily_trades": AsyncMock(return_value={"PAPER_OLD": stale}),
        })()

        quarantined = await self.engine.quarantine_unreconciled_paper_positions(db)

        self.assertEqual(quarantined, 0)
        self.assertEqual(self.engine._unreconciled_paper_positions["PAPER_OLD"], stale)


    async def test_complete_restored_open_position_is_loaded_into_monitor_without_quarantine(self) -> None:
        self.engine.paper_positions = {}
        restored = {
            "id": "PAPER_RESTORED", "mode": "PAPER", "status": "OPEN",
            "restored_after_restart": True, "ticker": "SBER", "side": "BUY",
            "entry_price": 100.0, "initial_stop_loss": 99.0,
            "stop_loss": 100.2, "take_profit": 102.0, "volume": 10,
            "lots": 1, "paper_trailing_armed": True,
            "paper_trailing_high_water_price": 101.0,
        }
        db = type("DB", (), {
            "get_all_daily_trades": AsyncMock(return_value={"PAPER_RESTORED": restored}),
            "set_json": AsyncMock(),
        })()
        previous_lot = FINAM_TRADE_LOT_SIZES.get("SBER")
        FINAM_TRADE_LOT_SIZES["SBER"] = 10
        try:
            quarantined = await self.engine.quarantine_unreconciled_paper_positions(db)
        finally:
            if previous_lot is None:
                FINAM_TRADE_LOT_SIZES.pop("SBER", None)
            else:
                FINAM_TRADE_LOT_SIZES["SBER"] = previous_lot
        self.assertEqual(quarantined, 0)
        self.assertFalse(self.engine._unreconciled_paper_positions)
        self.assertEqual(self.engine.paper_positions["SBER"]["id"], "PAPER_RESTORED")
        self.assertTrue(self.engine.paper_positions["SBER"]["paper_trailing_armed"])
        db.set_json.assert_not_awaited()

    async def test_duplicate_restored_positions_on_same_ticker_fail_closed(self) -> None:
        self.engine.paper_positions = {}
        base = {
            "mode": "PAPER", "status": "OPEN", "restored_after_restart": True,
            "ticker": "SBER", "side": "BUY", "entry_price": 100.0,
            "initial_stop_loss": 99.0, "stop_loss": 99.0,
            "take_profit": 102.0, "volume": 10,
        }
        db = type("DB", (), {
            "get_all_daily_trades": AsyncMock(return_value={
                "PAPER_1": {**base, "id": "PAPER_1"},
                "PAPER_2": {**base, "id": "PAPER_2"},
            }),
            "set_json": AsyncMock(),
        })()
        await self.engine.quarantine_unreconciled_paper_positions(db)
        self.assertFalse(self.engine.paper_positions)
        self.assertIn("PAPER_1", self.engine._unreconciled_paper_positions)
        self.assertIn("PAPER_2", self.engine._unreconciled_paper_positions)
        self.assertEqual(db.set_json.await_count, 2)


    async def test_duplicate_embedded_trade_id_across_tickers_quarantines_all_rows(self) -> None:
        self.engine.paper_positions = {}
        base = {
            "id": "PAPER_SHARED_ID", "mode": "PAPER", "status": "OPEN",
            "restored_after_restart": True, "side": "BUY", "entry_price": 100.0,
            "initial_stop_loss": 99.0, "stop_loss": 99.0,
            "take_profit": 102.0, "volume": 10, "lots": 1,
        }
        db = type("DB", (), {
            "get_all_daily_trades": AsyncMock(return_value={
                "PAPER_KEY_A": {**base, "ticker": "SBER"},
                "PAPER_KEY_B": {**base, "ticker": "GAZP"},
            }),
            "set_json": AsyncMock(),
        })()
        await self.engine.quarantine_unreconciled_paper_positions(db)
        self.assertFalse(self.engine.paper_positions)
        self.assertEqual(
            set(self.engine._unreconciled_paper_positions),
            {"PAPER_KEY_A", "PAPER_KEY_B"},
        )
        for row in self.engine._unreconciled_paper_positions.values():
            self.assertIn(
                "DUPLICATE_PAPER_TRADE_ID",
                row["restart_batch_audit"]["reasons"],
            )
        self.assertEqual(db.set_json.await_count, 2)

    async def test_open_trade_id_reused_by_closed_record_is_not_restored(self) -> None:
        self.engine.paper_positions = {}
        opened = {
            "id": "PAPER_REUSED_ID", "mode": "PAPER", "status": "OPEN",
            "restored_after_restart": True, "ticker": "SBER", "side": "BUY",
            "entry_price": 100.0, "initial_stop_loss": 99.0,
            "stop_loss": 99.0, "take_profit": 102.0, "volume": 10, "lots": 1,
        }
        closed = {
            "id": "PAPER_REUSED_ID", "mode": "PAPER", "status": "CLOSED",
            "ticker": "GAZP", "side": "BUY",
        }
        db = type("DB", (), {
            "get_all_daily_trades": AsyncMock(return_value={
                "PAPER_OPEN_KEY": opened,
                "PAPER_CLOSED_KEY": closed,
            }),
            "set_json": AsyncMock(),
        })()
        await self.engine.quarantine_unreconciled_paper_positions(db)
        self.assertFalse(self.engine.paper_positions)
        self.assertIn("PAPER_OPEN_KEY", self.engine._unreconciled_paper_positions)
        self.assertIn(
            "DUPLICATE_PAPER_TRADE_ID",
            self.engine._unreconciled_paper_positions["PAPER_OPEN_KEY"]["restart_batch_audit"]["reasons"],
        )
        db.set_json.assert_awaited_once()
        self.assertEqual(db.set_json.await_args.args[0], "piluitus:trade:PAPER_OPEN_KEY")
        self.assertNotIn("PAPER_CLOSED_KEY", self.engine._unreconciled_paper_positions)

    async def test_legacy_paper_storage_key_with_live_payload_is_quarantined(self) -> None:
        self.engine.paper_positions = {}
        trade = {
            "id": "PAPER_LIVE_CONFLICT", "mode": "LIVE", "status": "OPEN",
            "restored_after_restart": True, "ticker": "SBER", "side": "BUY",
            "entry_price": 100.0, "initial_stop_loss": 99.0, "stop_loss": 99.0,
            "take_profit": 102.0, "volume": 10, "lots": 1,
        }
        db = type("DB", (), {
            "get_all_daily_trades": AsyncMock(return_value={
                "PAPER_LIVE_CONFLICT": trade,
            }),
            "set_json": AsyncMock(),
        })()
        result = await self.engine.quarantine_unreconciled_paper_positions(db)
        self.assertEqual(result, 1)
        self.assertFalse(self.engine.paper_positions)
        quarantined = self.engine._unreconciled_paper_positions["PAPER_LIVE_CONFLICT"]
        self.assertEqual(quarantined["status"], "STALE_REVIEW")
        self.assertIn(
            "PAPER_KEY_LIVE_MODE_CONFLICT",
            quarantined["restart_identity_audit"]["reasons"],
        )
        db.set_json.assert_awaited_once()

    async def test_missing_embedded_trade_id_is_not_synthesized_from_storage_key(self) -> None:
        self.engine.paper_positions = {}
        restored = {
            "mode": "PAPER", "status": "OPEN", "restored_after_restart": True,
            "ticker": "SBER", "side": "BUY", "entry_price": 100.0,
            "initial_stop_loss": 99.0, "stop_loss": 99.0,
            "take_profit": 102.0, "volume": 10, "lots": 1,
        }
        db = type("DB", (), {
            "get_all_daily_trades": AsyncMock(return_value={"PAPER_KEY_NO_ID": restored}),
            "set_json": AsyncMock(),
        })()
        await self.engine.quarantine_unreconciled_paper_positions(db)
        self.assertFalse(self.engine.paper_positions)
        self.assertIn("PAPER_KEY_NO_ID", self.engine._unreconciled_paper_positions)
        self.assertIn(
            "MISSING_ORDER_ID",
            self.engine._unreconciled_paper_positions["PAPER_KEY_NO_ID"]["journal_position_audit"]["reasons"],
        )

    async def test_trade_id_mismatch_is_quarantined_instead_of_restored(self) -> None:
        self.engine.paper_positions = {}
        restored = {
            "id": "PAPER_DIFFERENT", "mode": "PAPER", "status": "OPEN",
            "restored_after_restart": True, "ticker": "SBER", "side": "BUY",
            "entry_price": 100.0, "initial_stop_loss": 99.0,
            "stop_loss": 99.0, "take_profit": 102.0, "volume": 10, "lots": 1,
        }
        db = type("DB", (), {
            "get_all_daily_trades": AsyncMock(return_value={"PAPER_KEY": restored}),
            "set_json": AsyncMock(),
        })()
        result = await self.engine.quarantine_unreconciled_paper_positions(db)
        self.assertEqual(result, 1)
        self.assertFalse(self.engine.paper_positions)
        self.assertIn("PAPER_KEY", self.engine._unreconciled_paper_positions)
        self.assertIn("JOURNAL_TRADE_ID_MISMATCH", self.engine._unreconciled_paper_positions["PAPER_KEY"]["restart_identity_audit"]["reasons"])

    async def test_string_false_restore_marker_is_not_coerced_to_true(self) -> None:
        self.engine.paper_positions = {}
        trade = {
            "id": "PAPER_MARKER", "mode": "PAPER", "status": "OPEN",
            "restored_after_restart": "false", "ticker": "SBER", "side": "BUY",
            "entry_price": 100.0, "initial_stop_loss": 99.0,
            "stop_loss": 99.0, "take_profit": 102.0, "volume": 10, "lots": 1,
        }
        db = type("DB", (), {
            "get_all_daily_trades": AsyncMock(return_value={"PAPER_MARKER": trade}),
            "set_json": AsyncMock(),
        })()
        result = await self.engine.quarantine_unreconciled_paper_positions(db)
        self.assertEqual(result, 1)
        self.assertFalse(self.engine.paper_positions)
        self.assertIn("RESTART_RESTORE_MARKER_INVALID", self.engine._unreconciled_paper_positions["PAPER_MARKER"]["restart_identity_audit"]["reasons"])

    async def test_numeric_restore_marker_is_not_coerced_to_true(self) -> None:
        self.engine.paper_positions = {}
        trade = {
            "id": "PAPER_MARKER_INT", "mode": "PAPER", "status": "OPEN",
            "restored_after_restart": 1, "ticker": "SBER", "side": "BUY",
            "entry_price": 100.0, "initial_stop_loss": 99.0,
            "stop_loss": 99.0, "take_profit": 102.0, "volume": 10, "lots": 1,
        }
        db = type("DB", (), {
            "get_all_daily_trades": AsyncMock(return_value={"PAPER_MARKER_INT": trade}),
            "set_json": AsyncMock(),
        })()
        result = await self.engine.quarantine_unreconciled_paper_positions(db)
        self.assertEqual(result, 1)
        self.assertFalse(self.engine.paper_positions)
        self.assertIn("PAPER_MARKER_INT", self.engine._unreconciled_paper_positions)

    async def test_invalid_non_paper_restart_marker_does_not_lock_paper(self) -> None:
        self.engine.paper_positions = {}
        live_trade = {
            "id": "LIVE_1", "mode": "LIVE", "status": "CLOSED",
            "restored_after_restart": "not-a-bool",
        }
        db = type("DB", (), {
            "get_all_daily_trades": AsyncMock(return_value={"LIVE_1": live_trade}),
            "set_json": AsyncMock(),
        })()
        result = await self.engine.quarantine_unreconciled_paper_positions(db)
        self.assertEqual(result, 0)
        self.assertFalse(self.engine._unreconciled_paper_positions)
        db.set_json.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
