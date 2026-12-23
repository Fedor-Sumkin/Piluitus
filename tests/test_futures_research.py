from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone

from futures.research import FuturesResearchShadow, FuturesTradeBarBuilder, _event_datetime
from futures.market_structure import MarketStructurePolicy



class FuturesEventTimestampTests(unittest.TestCase):
    def test_rejects_non_finite_and_out_of_range_numeric_timestamps(self):
        for value in (float("nan"), float("inf"), float("-inf"), 1e300, -1e300, "1e999", "-1e999"):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    _event_datetime(value)

    def test_preserves_supported_epoch_and_iso_timestamp_formats(self):
        expected = datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc)
        self.assertEqual(_event_datetime(expected.timestamp()), expected)
        self.assertEqual(_event_datetime(str(expected.timestamp())), expected)
        self.assertEqual(_event_datetime(expected.isoformat()), expected)

    def test_rejects_out_of_range_protobuf_timestamp(self):
        with self.assertRaises(ValueError):
            _event_datetime({"seconds": "1e300", "nanos": 0})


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

    def test_distinct_trades_with_equal_exchange_timestamp_are_aggregated(self):
        builder = FuturesTradeBarBuilder(bar_seconds=60, history_bars=20)
        first = self.make_event(0, 5, 100, 100.0)
        first["trade_id"] = "print-1"
        same_exchange_time = self.make_event(0, 5, 102, 100.1)
        same_exchange_time["trade_id"] = "print-2"
        self.assertIsNone(builder.ingest(first))
        self.assertIsNone(builder.ingest(same_exchange_time))

        closed = builder.ingest(self.make_event(1, 2, 101, 100.2))
        self.assertIsNotNone(closed)
        self.assertEqual((closed.open, closed.high, closed.low, closed.close), (100, 102, 100, 102))

    def test_equal_exchange_timestamp_does_not_bypass_trade_id_deduplication(self):
        builder = FuturesTradeBarBuilder(bar_seconds=60, history_bars=20)
        first = self.make_event(0, 5, 100, 100.0)
        first["trade_id"] = "same-print"
        builder.ingest(first)

        duplicate = self.make_event(0, 5, 999, 100.1)
        duplicate["trade_id"] = "same-print"
        with self.assertRaisesRegex(ValueError, "duplicate trade id"):
            builder.ingest(duplicate)

        next_print = self.make_event(0, 5, 101, 100.2)
        next_print["trade_id"] = "next-print"
        builder.ingest(next_print)
        closed = builder.ingest(self.make_event(1, 2, 102, 100.3))
        self.assertIsNotNone(closed)
        self.assertEqual(closed.high, 101)
        self.assertEqual(closed.close, 101)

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


    def test_duplicate_trade_id_with_later_timestamp_is_rejected_atomically(self):
        builder = FuturesTradeBarBuilder(bar_seconds=60, history_bars=20)
        first = self.make_event(0, 5, 100, 100.0)
        first["trade_id"] = "finam-duplicate"
        builder.ingest(first)

        duplicate = self.make_event(0, 20, 999, 100.5)
        duplicate["trade_id"] = "finam-duplicate"
        with self.assertRaisesRegex(ValueError, "duplicate trade id"):
            builder.ingest(duplicate)

        accepted = self.make_event(0, 40, 101, 101.0)
        accepted["trade_id"] = "finam-next"
        builder.ingest(accepted)
        closed = builder.ingest(self.make_event(1, 2, 102, 102.0))
        self.assertIsNotNone(closed)
        self.assertEqual(closed.high, 101)
        self.assertEqual(closed.close, 101)

    def test_trade_id_deduplication_is_symbol_scoped_bounded_and_resettable(self):
        builder = FuturesTradeBarBuilder(
            bar_seconds=60, history_bars=20, trade_id_history=2
        )
        first = self.make_event(0, 5, 100, 100.0)
        first["trade_id"] = "shared-id"
        builder.ingest(first)

        other_symbol = self.make_event(0, 5, 100, 100.1)
        other_symbol["ticker"] = "RIH7@RTSX"
        other_symbol["trade_id"] = "shared-id"
        builder.ingest(other_symbol)

        next_one = self.make_event(0, 10, 101, 100.2)
        next_one["trade_id"] = "second-id"
        builder.ingest(next_one)
        next_two = self.make_event(0, 15, 102, 100.3)
        next_two["trade_id"] = "third-id"
        builder.ingest(next_two)

        # The bounded window evicts the oldest ID without growing forever.
        evicted = self.make_event(0, 20, 103, 100.4)
        evicted["trade_id"] = "shared-id"
        builder.ingest(evicted)

        builder.reset()
        restarted = self.make_event(0, 5, 100, 200.0)
        restarted["trade_id"] = "shared-id"
        builder.ingest(restarted)
        self.assertEqual(builder.closed_bars("Si-3.27@RTSX"), ())

    def test_reconnect_reset_preserves_bounded_trade_id_deduplication(self):
        builder = FuturesTradeBarBuilder(bar_seconds=60, history_bars=20)
        first = self.make_event(0, 5, 100, 100.0)
        first["trade_id"] = "replayed-by-finam"
        builder.ingest(first)

        builder.reset(preserve_trade_ids=True)
        replay = self.make_event(0, 6, 101, 100.5)
        replay["trade_id"] = "replayed-by-finam"
        with self.assertRaisesRegex(ValueError, "duplicate trade id"):
            builder.ingest(replay)

        # A genuinely new exchange print remains admissible after the reset.
        fresh = self.make_event(0, 7, 102, 100.6)
        fresh["trade_id"] = "new-after-reconnect"
        self.assertIsNone(builder.ingest(fresh))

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
    def test_scenario_structure_age_tracks_the_market_structure_hard_age_limit(self):
        default_engine = FuturesResearchShadow({
            "SIH7@RTSX": {
                "quantity_unit": "CONTRACTS",
                "book_lot_size": 1,
                "trade_size_multiplier": 1,
                "price_tick": "1",
            }
        })
        self.assertEqual(
            default_engine.scenario_policy.max_structure_age_sec,
            default_engine.structure_policy.max_bar_age_sec,
        )
        self.assertEqual(default_engine.scenario_policy.max_structure_age_sec, 120.0)

        explicit_engine = FuturesResearchShadow(
            {
                "SIH7@RTSX": {
                    "quantity_unit": "CONTRACTS",
                    "book_lot_size": 1,
                    "trade_size_multiplier": 1,
                    "price_tick": "1",
                }
            },
            structure_policy=MarketStructurePolicy(
                lookback_bars=8, min_bars=8, max_bar_age_sec=45.0
            ),
        )
        self.assertEqual(explicit_engine.scenario_policy.max_structure_age_sec, 45.0)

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

        received += 130.0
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


def test_research_forward_adapter_preserves_boolean_receive_timestamp_for_rejection():
    from types import SimpleNamespace
    from decimal import Decimal

    engine = FuturesResearchShadow({})
    snapshot = SimpleNamespace(
        valid=True, spread=Decimal("1"), spread_ticks=Decimal("1"),
    )
    outcomes = engine._observe_forward(
        {
            "price": "100",
            "timestamp": "2026-12-15T10:00:00+00:00",
            "received_monotonic": True,
        },
        "RIH7@RTSX",
        None,
        snapshot,
        "INSTRUMENT_TRADE",
    )
    assert outcomes == ()
    diagnostics = engine.diagnostics()
    # The adapter does not treat a normal evaluator rejection as an exception;
    # the evaluator owns validation diagnostics for malformed market events.
    assert diagnostics["counts"].get("forward_observation_rejected", 0) == 0
    assert diagnostics["forward_evaluator"]["counts"]["invalid_market_event"] == 1
    assert diagnostics["forward_evaluator"]["active_samples"] == 0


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



def test_trade_id_history_requires_a_positive_finite_integer():
    for value in (0, -1, 2.5, "2.5", float("nan"), float("inf"), True, "bad"):
        try:
            FuturesTradeBarBuilder(trade_id_history=value)
        except ValueError:
            pass
        else:
            raise AssertionError(f"invalid trade_id_history accepted: {value!r}")

    builder = FuturesTradeBarBuilder(trade_id_history="12")
    assert builder.trade_id_history == 12


def test_research_rejects_malformed_trade_without_marking_it_accepted():
    engine = FuturesResearchShadow({
        "RIH7": {
            "finam_symbol": "RIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "trade_size_multiplier": 1,
            "price_tick": "10",
        }
    })
    event = {
        "event_type": "INSTRUMENT_TRADE",
        "ticker": "RIH7",
        "symbol": "RIH7@RTSX",
        "price": "100",
        "size": "1.5",
        "side": "BUY",
        "timestamp": "2026-12-14T10:00:00+00:00",
        "received_monotonic": 100.0,
    }
    assert engine.ingest(event) is None
    assert engine.last_ingest_accepted is False
    assert engine.bars.closed_bars("RIH7@RTSX") == ()


def test_valid_trade_without_book_is_accepted_for_feed_health():
    engine = FuturesResearchShadow({
        "RIH7": {
            "finam_symbol": "RIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "trade_size_multiplier": 1,
            "price_tick": "10",
        }
    })
    event = {
        "event_type": "INSTRUMENT_TRADE",
        "ticker": "RIH7",
        "symbol": "RIH7@RTSX",
        "price": "100",
        "size": "1",
        "side": "BUY",
        "timestamp": "2026-12-14T10:00:00+00:00",
        "received_monotonic": 100.0,
    }
    assert engine.ingest(event) is None
    assert engine.last_ingest_accepted is True



def test_research_rejects_malformed_optional_trade_fields_before_ohlc_mutation():
    engine = FuturesResearchShadow({
        "RIH7": {
            "finam_symbol": "RIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "trade_size_multiplier": 1,
            "price_tick": "10",
        }
    })
    base = {
        "event_type": "INSTRUMENT_TRADE",
        "ticker": "RIH7",
        "symbol": "RIH7@RTSX",
        "price": "100",
        "size": "1",
        "timestamp": "2026-12-14T10:00:00+00:00",
        "received_monotonic": 100.0,
    }
    for invalid in ({"side": 7}, {"trade_id": 123}):
        assert engine.ingest({**base, **invalid}) is None
        assert engine.last_ingest_accepted is False
        assert engine.bars.closed_bars("RIH7@RTSX") == ()
        assert "RIH7@RTSX" not in engine.bars._active


def test_trade_quantity_fallback_uses_quantity_when_size_is_null():
    engine = FuturesResearchShadow({
        "RIH7": {
            "finam_symbol": "RIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "trade_size_multiplier": 1,
            "price_tick": "10",
        }
    })
    event = {
        "event_type": "INSTRUMENT_TRADE",
        "ticker": "RIH7",
        "symbol": "RIH7@RTSX",
        "price": "100",
        "size": None,
        "quantity": "2",
        "side": "BUY",
        "timestamp": "2026-12-14T10:00:00+00:00",
        "received_monotonic": 100.0,
    }
    assert engine.ingest(event) is None
    assert engine.last_ingest_accepted is True
    assert engine.bars._active["RIH7@RTSX"]["ticks"] == 1



def test_research_clears_acceptance_marker_when_order_flow_ingestion_fails():
    engine = FuturesResearchShadow({
        "RIH7": {
            "finam_symbol": "RIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "trade_size_multiplier": 1,
            "price_tick": "10",
        }
    })
    engine.order_flow.ingest_trade = lambda _event: (_ for _ in ()).throw(
        ValueError("controlled order-flow validation failure")
    )
    event = {
        "event_type": "INSTRUMENT_TRADE",
        "ticker": "RIH7",
        "symbol": "RIH7@RTSX",
        "price": "100",
        "size": "1",
        "side": "BUY",
        "timestamp": "2026-12-15T10:00:00+00:00",
        "received_monotonic": 100.0,
    }
    assert engine.ingest(event) is None
    assert engine.last_ingest_accepted is False

def test_trade_bar_builder_accepts_multiple_prints_from_one_frame():
    builder = FuturesTradeBarBuilder(bar_seconds=60, history_bars=20)
    base = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc)

    def event(seconds, price, sequence):
        return {
            "event_type": "INSTRUMENT_TRADE",
            "symbol": "SIH7@RTSX",
            "price": str(price),
            "size": "1",
            "trade_id": f"same-frame-{sequence}",
            "timestamp": (base + timedelta(seconds=seconds)).isoformat(),
            "received_monotonic": 100.0,
            "receive_sequence": sequence,
        }

    assert builder.ingest(event(5, 100, 1)) is None
    assert builder.ingest(event(5, 102, 2)) is None
    closed = builder.ingest(event(62, 101, 3))
    assert closed is not None
    assert (closed.open, closed.high, closed.low, closed.close) == (100, 102, 100, 102)


def test_trade_bar_builder_rejects_repeated_receive_sequence():
    builder = FuturesTradeBarBuilder(bar_seconds=60, history_bars=20)
    base = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc)
    first = {
        "event_type": "INSTRUMENT_TRADE", "symbol": "SIH7@RTSX",
        "price": "100", "size": "1", "trade_id": "sequence-a",
        "timestamp": base.isoformat(), "received_monotonic": 100.0,
        "receive_sequence": 5,
    }
    builder.ingest(first)
    duplicate_sequence = {
        **first, "price": "101", "trade_id": "sequence-b",
        "timestamp": (base + timedelta(seconds=1)).isoformat(),
        "received_monotonic": 100.1,
    }
    try:
        builder.ingest(duplicate_sequence)
    except ValueError as exc:
        assert "receive sequence must increase" in str(exc)
    else:
        raise AssertionError("repeated receive sequence was accepted")
