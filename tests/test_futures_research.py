from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone

from futures.research import FuturesResearchShadow, FuturesTradeBarBuilder
from futures.market_structure import MarketStructurePolicy


class FuturesTradeBarBuilderTests(unittest.TestCase):
    def make_event(self, minute: int, second: int, price: float, received: float):
        stamp = datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc) + timedelta(
            minutes=minute, seconds=second
        )
        return {
            "event_type": "INSTRUMENT_TRADE",
            "ticker": "Si-3.27@RTSX",
            "price": str(price),
            "size": "1",
            "side": "BUY",
            "timestamp": stamp.isoformat(),
            "received_monotonic": received,
        }

    def test_builds_only_completed_bars_from_trade_prints(self):
        builder = FuturesTradeBarBuilder(bar_seconds=60, history_bars=20)
        self.assertIsNone(builder.ingest(self.make_event(0, 5, 100, 100.0)))
        self.assertIsNone(builder.ingest(self.make_event(0, 40, 101, 100.5)))
        closed = builder.ingest(self.make_event(1, 2, 102, 101.0))
        self.assertIsNotNone(closed)
        self.assertEqual(closed.open, 100)
        self.assertEqual(closed.high, 101)
        self.assertEqual(closed.low, 100)
        self.assertEqual(closed.close, 101)
        self.assertEqual(closed.volume, 0)
        self.assertTrue(closed.is_closed)
        self.assertEqual(len(builder.closed_bars("Si-3.27@RTSX")), 1)

    def test_missing_minute_resets_contiguous_structure_history(self):
        builder = FuturesTradeBarBuilder(bar_seconds=60, history_bars=20)
        builder.ingest(self.make_event(0, 5, 100, 100.0))
        builder.ingest(self.make_event(0, 40, 100.5, 100.5))
        builder.ingest(self.make_event(1, 5, 101, 101.0))
        builder.ingest(self.make_event(1, 40, 101.5, 101.5))
        builder.ingest(self.make_event(3, 5, 103, 103.0))
        builder.ingest(self.make_event(3, 40, 103.5, 103.5))
        builder.ingest(self.make_event(4, 5, 104, 104.0))
        self.assertEqual(len(builder.closed_bars("Si-3.27@RTSX")), 1)

    def test_underfilled_bar_is_not_emitted(self):
        builder = FuturesTradeBarBuilder(bar_seconds=60, history_bars=20)
        builder.ingest(self.make_event(0, 5, 100, 100.0))
        closed = builder.ingest(self.make_event(1, 5, 101, 101.0))
        self.assertIsNone(closed)
        self.assertEqual(builder.closed_bars("Si-3.27@RTSX"), ())

    def test_out_of_order_exchange_trade_is_rejected(self):
        builder = FuturesTradeBarBuilder(bar_seconds=60, history_bars=20)
        builder.ingest(self.make_event(1, 5, 100, 100.0))
        with self.assertRaises(ValueError):
            builder.ingest(self.make_event(0, 50, 99, 101.0))

    def test_non_increasing_receive_time_is_rejected(self):
        builder = FuturesTradeBarBuilder(bar_seconds=60, history_bars=20)
        builder.ingest(self.make_event(0, 5, 100, 100.0))
        with self.assertRaises(ValueError):
            builder.ingest(self.make_event(0, 10, 101, 100.0))


class FuturesResearchShadowTests(unittest.TestCase):
    def test_combines_finam_data_and_closed_bars_without_execution(self):
        engine = FuturesResearchShadow(
            {
                "Si-3.27@RTSX": {
                    "quantity_unit": "CONTRACTS",
                    "book_lot_size": 1,
                    "trade_size_multiplier": 1,
                    "price_tick": "1",
                }
            },
            min_bars=8,
            structure_policy=MarketStructurePolicy(
                lookback_bars=8, min_bars=8, max_bar_age_sec=120
            ),
        )
        start = datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc)
        received = 100.0
        observation = None
        prices = [100, 102, 101, 104, 103, 105, 104, 107, 106]
        for minute, price in enumerate(prices):
            for second, traded_price in ((5, price), (45, price + 0.5)):
                stamp = (start + timedelta(minutes=minute, seconds=second)).isoformat()
                received += 1
                engine.ingest({
                    "event_type": "ORDER_BOOK",
                    "ticker": "Si-3.27@RTSX",
                    "bid_levels": [[str(traded_price), "20"]],
                    "ask_levels": [[str(traded_price + 1), "5"]],
                    "book_valid": True,
                    "order_book_timestamp": stamp,
                    "received_monotonic": received,
                })
                received += 0.1
                observation = engine.ingest({
                    "event_type": "INSTRUMENT_TRADE",
                    "ticker": "Si-3.27@RTSX",
                    "price": str(traded_price),
                    "size": "1",
                    "side": "BUY",
                    "trade_id": f"{minute}-{second}",
                    "timestamp": stamp,
                    "received_monotonic": received,
                })
        self.assertIsNotNone(observation)
        self.assertEqual(observation.symbol, "SI-3.27@RTSX")
        self.assertGreaterEqual(observation.closed_bar_count, 8)
        self.assertIsNotNone(observation.structure)
        self.assertIsNotNone(observation.order_flow)
        self.assertIn(observation.status, {"OBSERVE", "BLOCKED", "SHADOW_READY"})

        received += 10.0
        stale_stamp = (start + timedelta(minutes=9, seconds=5)).isoformat()
        stale_observation = engine.ingest({
            "event_type": "ORDER_BOOK",
            "ticker": "Si-3.27@RTSX",
            "bid_levels": [["107", "20"]],
            "ask_levels": [["108", "5"]],
            "book_valid": True,
            "order_book_timestamp": stale_stamp,
            "received_monotonic": received,
        })
        self.assertIsNotNone(stale_observation)
        self.assertEqual(stale_observation.status, "BLOCKED")
        self.assertEqual(stale_observation.reason, "STALE_MARKET_STRUCTURE")

    def test_disconnect_reset_discards_book_structure_and_bar_continuity(self):
        symbol = "Si-3.27@RTSX"
        engine = FuturesResearchShadow(
            {
                symbol: {
                    "quantity_unit": "CONTRACTS",
                    "book_lot_size": 1,
                    "trade_size_multiplier": 1,
                    "price_tick": "1",
                }
            },
            min_bars=8,
            structure_policy=MarketStructurePolicy(
                lookback_bars=8, min_bars=8, max_bar_age_sec=120
            ),
        )
        start = datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc)
        received = 500.0
        for minute in range(10):
            for second, price in ((5, 100 + minute), (45, 100 + minute + 0.5)):
                stamp = (start + timedelta(minutes=minute, seconds=second)).isoformat()
                received += 1
                engine.ingest({
                    "event_type": "ORDER_BOOK", "ticker": symbol,
                    "bid_levels": [[str(price), "20"]],
                    "ask_levels": [[str(price + 1), "5"]],
                    "book_valid": True, "order_book_timestamp": stamp,
                    "received_monotonic": received,
                })
                received += 0.1
                engine.ingest({
                    "event_type": "INSTRUMENT_TRADE", "ticker": symbol,
                    "price": str(price), "size": "1", "side": "BUY",
                    "timestamp": stamp, "received_monotonic": received,
                })

        assert engine.latest_book(symbol) is not None
        assert len(engine.bars.closed_bars(symbol)) >= 8
        assert symbol.upper() in engine.diagnostics()["symbols_with_structure"]

        engine.reset_market_state()

        assert engine.latest_book(symbol) is None
        assert engine.bars.closed_bars(symbol) == ()
        assert engine.diagnostics()["symbols_with_structure"] == []

        # The first post-reconnect print starts a new bar; old history is not reused.
        reconnect_stamp = (start + timedelta(minutes=20, seconds=5)).isoformat()
        engine.ingest({
            "event_type": "INSTRUMENT_TRADE", "ticker": symbol,
            "price": "120", "size": "1", "side": "BUY",
            "timestamp": reconnect_stamp, "received_monotonic": received + 1,
        })
        assert engine.bars.closed_bars(symbol) == ()

    def test_book_only_mode_never_marks_a_setup_ready_without_trade_units(self):
        engine = FuturesResearchShadow(
            {
                "Si-3.27@RTSX": {
                    "quantity_unit": "CONTRACTS",
                    "book_lot_size": 1,
                    "price_tick": "1",
                }
            },
            min_bars=8,
            structure_policy=MarketStructurePolicy(
                lookback_bars=8, min_bars=8, max_bar_age_sec=120
            ),
        )
        start = datetime(2026, 12, 7, 10, 0, tzinfo=timezone.utc)
        received = 200.0
        observation = None
        for minute in range(9):
            for second, price in ((5, 100 + minute), (45, 100 + minute + 0.5)):
                stamp = (start + timedelta(minutes=minute, seconds=second)).isoformat()
                received += 1
                engine.ingest({
                    "event_type": "ORDER_BOOK",
                    "ticker": "Si-3.27@RTSX",
                    "bid_levels": [[str(price), "20"]],
                    "ask_levels": [[str(price + 1), "5"]],
                    "book_valid": True,
                    "order_book_timestamp": stamp,
                    "received_monotonic": received,
                })
                received += 0.1
                observation = engine.ingest({
                    "event_type": "INSTRUMENT_TRADE",
                    "ticker": "Si-3.27@RTSX",
                    "price": str(price),
                    "size": "1",
                    "side": "BUY",
                    "timestamp": stamp,
                    "received_monotonic": received,
                })
        self.assertIsNotNone(observation)
        self.assertIsNotNone(observation.order_flow)
        self.assertFalse(observation.order_flow.trade_data_available)
        self.assertNotEqual(observation.status, "SHADOW_READY")

    def test_unconfigured_symbol_is_not_processed(self):
        engine = FuturesResearchShadow({})
        result = engine.ingest({
            "event_type": "INSTRUMENT_TRADE",
            "ticker": "UNKNOWN",
            "price": "100",
            "size": "1",
            "timestamp": "2026-12-07T10:00:00Z",
            "received_monotonic": 1.0,
        })
        self.assertIsNone(result)
        self.assertEqual(engine.diagnostics()["counts"]["unconfigured_symbol"], 1)


if __name__ == "__main__":
    unittest.main()



def test_research_trade_timestamp_rejects_invalid_protobuf_nanos():
    from futures.research import _event_datetime

    for value in (
        {"seconds": 1, "nanos": -1},
        {"seconds": 1, "nanos": 1_000_000_000},
        {"seconds": 1, "nanos": 1.5},
        {"seconds": "nan", "nanos": 0},
        {"nanos": 1},
    ):
        try:
            _event_datetime(value)
        except ValueError:
            pass
        else:
            raise AssertionError(f"invalid protobuf timestamp accepted: {value!r}")


def test_research_trade_timestamp_preserves_valid_protobuf_fraction():
    from futures.research import _event_datetime

    parsed = _event_datetime({"seconds": 1_800_000_000, "nanos": 500_000_000})
    assert parsed == datetime.fromtimestamp(1_800_000_000.5, tz=timezone.utc)
