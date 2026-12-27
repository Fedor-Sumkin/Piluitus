import os
import time
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from risk_manager import RiskManager
from config import Settings


MSK = timezone(timedelta(hours=3))


class FakeRedis:
    def __init__(self):
        self.values = {}

    async def get(self, key):
        return self.values.get(key)

    async def set(self, key, value):
        self.values[key] = value

    async def lrange(self, key, start, end):
        return []


class FakeDB:
    def __init__(self, trades):
        self.redis = FakeRedis()
        self._trades = trades

    async def get_all_daily_trades(self):
        return dict(self._trades)

    async def get_active_positions(self):
        return {}


def closed_loss(order_id, timestamp):
    return {
        "id": order_id,
        "order_id": order_id,
        "status": "CLOSED",
        "mode": "PAPER",
        "ticker": "TEST",
        "side": "BUY",
        "pnl": -1.0,
        "exit_timestamp": timestamp.isoformat(),
    }


class SessionLossStreakTests(unittest.IsolatedAsyncioTestCase):
    def test_paper_three_loss_pause_defaults_to_sixty_seconds(self):
        self.assertEqual(Settings.PAPER_LOSS_STREAK_3_PAUSE_SEC, 60)

    async def test_previous_day_losses_do_not_pause_first_trade_of_new_day(self):
        now = datetime.now(MSK)
        previous_day = now - timedelta(days=1, minutes=10)
        trades = {
            f"OLD_{i}": closed_loss(f"OLD_{i}", previous_day - timedelta(minutes=i))
            for i in range(10)
        }
        trades["TODAY_1"] = closed_loss("TODAY_1", now - timedelta(minutes=2))

        manager = RiskManager(
            initial_deposit=20000.0,
            loss_streak_3_pause_sec=60,
            loss_streak_5_pause_sec=1800,
        )
        db = FakeDB(trades)

        with patch.dict(os.environ, {"PAPER_TRADING": "True"}):
            allowed = await manager.is_trading_allowed(db)

        self.assertTrue(allowed)
        self.assertEqual(manager._loss_streak_count, 1)
        self.assertAlmostEqual(manager.realized_pnl, -11.0, places=2)
        self.assertGreater(manager.current_drawdown_pct, 0.0)

    async def test_force_refresh_bypasses_recent_allowed_cache(self):
        now = datetime.now(MSK)
        trades = {
            f"TODAY_{i}": {
                **closed_loss(f"TODAY_{i}", now - timedelta(minutes=5 - i)),
                "mode": "LIVE",
            }
            for i in range(5)
        }
        manager = RiskManager(initial_deposit=20000.0)
        manager._cached_trading_allowed = True
        manager._last_risk_snapshot_monotonic = time.monotonic()
        manager._blocked_date = now.date()
        db = FakeDB(trades)

        with patch.dict(os.environ, {"PAPER_TRADING": "False"}):
            cached = await manager.is_trading_allowed(db)
            refreshed = await manager.is_trading_allowed(db, force_refresh=True)

        self.assertTrue(cached)
        self.assertFalse(refreshed)
        self.assertTrue(manager.block_trading)

    async def test_five_losses_in_paper_are_logged_but_do_not_hard_stop(self):
        now = datetime.now(MSK)
        trades = {
            f"TODAY_{i}": closed_loss(
                f"TODAY_{i}", now - timedelta(minutes=10 + i)
            )
            for i in range(5)
        }
        manager = RiskManager(
            initial_deposit=20000.0,
            loss_streak_3_pause_sec=60,
            loss_streak_5_pause_sec=1800,
        )
        db = FakeDB(trades)

        with patch.dict(os.environ, {"PAPER_TRADING": "True"}):
            allowed = await manager.is_trading_allowed(db)

        self.assertTrue(allowed)
        self.assertEqual(manager._loss_streak_count, 5)
        self.assertFalse(manager.block_trading)
        self.assertIsNone(manager._blocked_date)


    async def test_five_losses_in_live_still_trigger_hard_stop(self):
        now = datetime.now(MSK)
        trades = {
            f"TODAY_{i}": {
                **closed_loss(f"TODAY_{i}", now - timedelta(minutes=5 - i)),
                "mode": "LIVE",
            }
            for i in range(5)
        }
        manager = RiskManager(initial_deposit=20000.0)
        db = FakeDB(trades)

        with patch.dict(os.environ, {"PAPER_TRADING": "False"}):
            allowed = await manager.is_trading_allowed(db)

        self.assertFalse(allowed)
        self.assertTrue(manager.block_trading)
        self.assertEqual(manager._trading_block_reason, "LOSS_STREAK_HARD_STOP")


    async def test_open_pnl_provider_is_recomputed_when_risk_snapshot_refreshes(self):
        manager = RiskManager(initial_deposit=20000.0)
        live_position_pnl = {"value": -2.75}
        manager.open_pnl_provider = lambda: live_position_pnl["value"]
        db = FakeDB({})

        with patch.dict(os.environ, {"PAPER_TRADING": "True"}):
            await manager.is_trading_allowed(db, force_refresh=True)
            self.assertAlmostEqual(manager.open_pnl, -2.75, places=2)
            self.assertAlmostEqual(manager.total_session_pnl, -2.75, places=2)
            self.assertAlmostEqual(manager.current_equity, 19997.25, places=2)

            # A market mark changes while no new candidate reaches the LLM.
            live_position_pnl["value"] = 1.40
            await manager.is_trading_allowed(db, force_refresh=True)

        self.assertAlmostEqual(manager.open_pnl, 1.40, places=2)
        self.assertAlmostEqual(manager.total_session_pnl, 1.40, places=2)
        self.assertAlmostEqual(manager.current_equity, 20001.40, places=2)


    async def test_normal_paper_mode_keeps_three_loss_cooldown(self):
        now = datetime.now(MSK)
        trades = {
            f"TODAY_{i}": closed_loss(f"TODAY_{i}", now - timedelta(minutes=5 - i))
            for i in range(3)
        }
        manager = RiskManager(
            initial_deposit=20000.0,
            loss_streak_3_pause_sec=600,
            paper_diagnostic_mode=False,
        )
        with patch.dict(os.environ, {"PAPER_TRADING": "True"}):
            allowed = await manager.is_trading_allowed(FakeDB(trades), force_refresh=True)
        self.assertFalse(allowed)
        self.assertEqual(manager._trading_block_reason, "LOSS_STREAK_PAUSE")
        self.assertIsNotNone(manager._loss_streak_pause_until)

    async def test_diagnostic_mode_logs_three_loss_threshold_without_pause(self):
        now = datetime.now(MSK)
        trades = {
            f"TODAY_{i}": closed_loss(f"TODAY_{i}", now - timedelta(minutes=5 - i))
            for i in range(3)
        }
        manager = RiskManager(
            initial_deposit=20000.0,
            loss_streak_3_pause_sec=600,
            paper_diagnostic_mode=True,
        )
        with patch.dict(os.environ, {"PAPER_TRADING": "True"}):
            allowed = await manager.is_trading_allowed(FakeDB(trades), force_refresh=True)
        self.assertTrue(allowed)
        self.assertEqual(manager._loss_streak_count, 3)
        self.assertIsNone(manager._loss_streak_pause_until)
        self.assertFalse(manager.block_trading)

    async def test_diagnostic_mode_logs_daily_loss_limit_without_blocking(self):
        now = datetime.now(MSK)
        trades = {"LOSS": closed_loss("LOSS", now - timedelta(minutes=2))}
        trades["LOSS"]["pnl"] = -400.0
        manager = RiskManager(
            initial_deposit=20000.0,
            daily_loss_limit=0.015,
            paper_diagnostic_mode=True,
        )
        with patch.dict(os.environ, {"PAPER_TRADING": "True"}):
            allowed = await manager.is_trading_allowed(FakeDB(trades), force_refresh=True)
        self.assertTrue(allowed)
        self.assertLess(manager._guardian_daily_pnl_rub, -200.0)
        self.assertFalse(manager.block_trading)
        self.assertIsNone(manager._blocked_date)

    async def test_diagnostic_mode_logs_drawdown_limit_without_blocking(self):
        now = datetime.now(MSK)
        old_loss = closed_loss("OLD_LOSS", now - timedelta(days=1))
        old_loss["pnl"] = -1200.0
        manager = RiskManager(
            initial_deposit=20000.0,
            max_drawdown_pct=0.05,
            paper_diagnostic_mode=True,
        )
        with patch.dict(os.environ, {"PAPER_TRADING": "True"}):
            allowed = await manager.is_trading_allowed(
                FakeDB({"OLD_LOSS": old_loss}), force_refresh=True
            )
        self.assertTrue(allowed)
        self.assertGreaterEqual(manager.current_drawdown_pct, 0.05)
        self.assertFalse(manager.block_trading)

    async def test_diagnostic_mode_fails_closed_if_runtime_is_not_paper(self):
        manager = RiskManager(initial_deposit=20000.0, paper_diagnostic_mode=True)
        with patch.dict(os.environ, {"PAPER_TRADING": "False"}):
            allowed = await manager.is_trading_allowed(FakeDB({}), force_refresh=True)
        self.assertFalse(allowed)
        self.assertTrue(manager.block_trading)
        self.assertEqual(manager._trading_block_reason, "RISK_CHECK_ERROR")


if __name__ == "__main__":
    unittest.main()
