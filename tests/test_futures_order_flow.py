from __future__ import annotations

import unittest
from datetime import datetime, timezone
from decimal import Decimal

from futures.order_flow import (
    OrderFlowDataError,
    BookLevel,
    OrderBookState,
    TradePrint,
    build_order_flow_snapshot,
    classify_aggressor,
)


class FuturesOrderFlowTests(unittest.TestCase):
    def setUp(self) -> None:
        self.book = {
            "symbol": "Si-3.27",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "received_monotonic": 100.0,
            "quantity_unit": "CONTRACTS",
            "source": "unit-test",
            "bids": [
                {"price": "92000", "quantity": "10"},
                {"price": "91999", "quantity": "20"},
            ],
            "asks": [
                {"price": "92001", "quantity": "5"},
                {"price": "92002", "quantity": "15"},
            ],
        }

    def test_book_mapping_and_snapshot_flag_are_strict(self) -> None:
        for invalid in ("false", "true", 0, 1, None, [], {}):
            with self.subTest(is_snapshot=invalid):
                with self.assertRaises(OrderFlowDataError):
                    OrderBookState.from_mapping({**self.book, "is_snapshot": invalid})
        with self.assertRaises(OrderFlowDataError):
            OrderBookState.from_mapping(None)  # type: ignore[arg-type]

    def test_book_levels_must_be_mappings(self) -> None:
        for invalid_level in (None, "92000", 1, []):
            with self.subTest(level=invalid_level):
                with self.assertRaises(OrderFlowDataError):
                    OrderBookState.from_mapping({
                        **self.book, "bids": [invalid_level],
                    })

    def test_snapshot_flag_defaults_only_when_absent(self) -> None:
        self.assertTrue(OrderBookState.from_mapping(self.book).is_snapshot)
        self.assertFalse(OrderBookState.from_mapping({
            **self.book, "is_snapshot": False,
        }).is_snapshot)

    def test_trade_mapping_rejects_invalid_container_and_field_types(self) -> None:
        base = {
            "symbol": "Si-3.27", "price": "92000", "size": "1",
            "timestamp": self.book["timestamp"], "received_monotonic": 100.1,
        }
        with self.assertRaises(OrderFlowDataError):
            TradePrint.from_mapping(None)  # type: ignore[arg-type]
        for field, invalid in (
            ("symbol", 123), ("side", 1), ("side", False), ("trade_id", 7),
        ):
            with self.subTest(field=field, value=invalid):
                with self.assertRaises(OrderFlowDataError):
                    TradePrint.from_mapping({**base, field: invalid})

    def test_trade_mapping_rejects_malformed_timestamps_as_domain_errors(self) -> None:
        base = {
            "symbol": "Si-3.27", "price": "92000", "size": "1",
            "received_monotonic": 100.1,
        }
        for timestamp in ("not-a-date", float("inf"), 10**100):
            with self.subTest(timestamp=timestamp):
                with self.assertRaises(OrderFlowDataError):
                    TradePrint.from_mapping({**base, "timestamp": timestamp})

    def test_book_requires_explicit_quantity_unit(self) -> None:
        value = dict(self.book)
        value.pop("quantity_unit")
        with self.assertRaises(OrderFlowDataError):
            OrderBookState.from_mapping(value)

    def test_book_and_trade_mappings_reject_non_finite_or_non_positive_receive_clocks(self) -> None:
        invalid_values = (0.0, float("nan"), float("inf"), float("-inf"))
        for received in invalid_values:
            with self.subTest(received=received):
                with self.assertRaises(OrderFlowDataError):
                    OrderBookState.from_mapping({
                        **self.book, "received_monotonic": received,
                    })
                with self.assertRaises(OrderFlowDataError):
                    TradePrint.from_mapping({
                        "symbol": "Si-3.27", "price": "92000", "size": "1",
                        "timestamp": self.book["timestamp"],
                        "received_monotonic": received,
                    })

    def test_snapshot_fails_closed_for_non_finite_book_clock_and_excludes_invalid_trade(self) -> None:
        invalid_book = OrderBookState(
            symbol="SI-3.27",
            bids=(BookLevel(Decimal("92000"), Decimal("10")),),
            asks=(BookLevel(Decimal("92001"), Decimal("10")),),
            event_time=datetime.now(timezone.utc),
            received_monotonic=float("nan"),
            quantity_unit="CONTRACTS",
        )
        invalid_book_result = build_order_flow_snapshot(
            invalid_book, now_monotonic=100.2,
        )
        self.assertFalse(invalid_book_result.valid)
        self.assertEqual(invalid_book_result.reason, "BOOK_RECEIVE_TIMESTAMP_INVALID")

        invalid_trade = TradePrint(
            symbol="SI-3.27", price=Decimal("92001"), quantity=Decimal("1"),
            event_time=datetime.now(timezone.utc), received_monotonic=float("nan"),
        )
        trade_result = build_order_flow_snapshot(
            self.book, [invalid_trade], now_monotonic=100.2,
        )
        self.assertEqual(trade_result.stale_trade_count, 1)
        self.assertFalse(trade_result.trade_data_available)

    def test_snapshot_uses_normalized_receive_clock_for_direct_trade_objects(self) -> None:
        trade = TradePrint(
            symbol="SI-3.27", price=Decimal("92001"), quantity=Decimal("2"),
            event_time=datetime.now(timezone.utc), received_monotonic="100.1",  # type: ignore[arg-type]
            exchange_side="BUY",
        )
        aligned_book = {**self.book, "timestamp": trade.event_time.isoformat()}
        result = build_order_flow_snapshot(
            aligned_book, [trade], now_monotonic=100.2,
        )
        self.assertTrue(result.trade_data_available)
        self.assertAlmostEqual(result.trade_age_sec, 0.1, places=9)
        self.assertEqual(result.buy_aggressor_quantity, Decimal("2"))

    def test_snapshot_calculates_spread_microprice_and_depth_imbalance(self) -> None:
        result = build_order_flow_snapshot(
            self.book, now_monotonic=100.2, price_tick="1"
        )
        self.assertTrue(result.valid)
        self.assertEqual(result.spread, Decimal("1"))
        self.assertEqual(result.spread_ticks, Decimal("1"))
        self.assertEqual(result.microprice, Decimal("92000.66666666666666666666667"))
        self.assertAlmostEqual(result.queue_imbalance, 0.2)
        self.assertEqual(result.depth_bid, Decimal("30"))
        self.assertEqual(result.depth_ask, Decimal("20"))

    def test_spread_ticks_use_price_band_at_midpoint(self) -> None:
        from futures.contracts import PriceTickBand

        bands = (
            PriceTickBand(None, Decimal("100"), Decimal("1")),
            PriceTickBand(Decimal("100"), None, Decimal("0.5")),
        )
        result = build_order_flow_snapshot(
            {
                **self.book,
                "bids": [{"price": "100", "quantity": "10"}],
                "asks": [{"price": "101", "quantity": "5"}],
            },
            price_tick="1", price_tick_bands=bands, now_monotonic=100.2,
        )
        self.assertEqual(result.spread, Decimal("1"))
        self.assertEqual(result.spread_ticks, Decimal("2"))

    def test_dynamic_tick_bands_do_not_fall_back_to_base_tick(self) -> None:
        from futures.contracts import PriceTickBand

        bands = (PriceTickBand(Decimal("200"), None, Decimal("0.5")),)
        result = build_order_flow_snapshot(
            {
                **self.book,
                "bids": [{"price": "100", "quantity": "10"}],
                "asks": [{"price": "101", "quantity": "5"}],
            },
            price_tick="1", price_tick_bands=bands, now_monotonic=100.2,
        )
        self.assertIsNone(result.spread_ticks)

    def test_event_ofi_uses_best_price_and_queue_changes(self) -> None:
        previous = dict(self.book)
        current = dict(self.book)
        current["received_monotonic"] = 100.2
        current["bids"] = [{"price": "92000", "quantity": "15"}]
        current["asks"] = [{"price": "92001", "quantity": "4"}]
        result = build_order_flow_snapshot(
            current, previous_book=previous, now_monotonic=100.3
        )
        # Bid queue +5 and ask queue depletion contributes +1.
        self.assertEqual(result.order_flow_imbalance, 6.0)

    def test_exchange_aggressor_side_takes_precedence(self) -> None:
        trade = TradePrint.from_mapping({
            "symbol": "Si-3.27", "price": "92000", "size": "3",
            "side": "BUY", "timestamp": datetime.now(timezone.utc).isoformat(),
            "received_monotonic": 100.1,
        })
        result = classify_aggressor(trade, best_bid=Decimal("92000"), best_ask=Decimal("92001"))
        self.assertEqual(result.aggressor, "BUY")
        self.assertEqual(result.classification, "EXCHANGE")
        self.assertEqual(result.confidence, 1.0)

    def test_finam_side_enum_is_classified_as_exchange_aggressor(self) -> None:
        for raw_side, expected in (("SIDE_BUY", "BUY"), ("SIDE_SELL", "SELL")):
            trade = TradePrint.from_mapping({
                "symbol": "Si-3.27",
                "price": "92000.5",
                "size": "2",
                "side": raw_side,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "received_monotonic": 100.1,
            })
            result = classify_aggressor(
                trade, best_bid=Decimal("92000"), best_ask=Decimal("92001")
            )
            self.assertEqual(result.aggressor, expected)
            self.assertEqual(result.classification, "EXCHANGE")
            self.assertEqual(result.confidence, 1.0)

    def test_unspecified_finam_side_is_not_inferred_as_exchange_side(self) -> None:
        trade = TradePrint.from_mapping({
            "symbol": "Si-3.27",
            "price": "92000.5",
            "size": "2",
            "side": "SIDE_UNSPECIFIED",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "received_monotonic": 100.1,
        })
        result = classify_aggressor(
            trade, best_bid=Decimal("92000"), best_ask=Decimal("92001")
        )
        self.assertIsNone(result.aggressor)
        self.assertEqual(result.classification, "UNKNOWN")

    def test_quote_test_and_tick_rule_are_labeled_as_inferred(self) -> None:
        trade = TradePrint.from_mapping({
            "symbol": "Si-3.27", "price": "92001", "size": "2",
            "timestamp": datetime.now(timezone.utc).isoformat(), "received_monotonic": 100.1,
        })
        quote = classify_aggressor(trade, best_bid=Decimal("92000"), best_ask=Decimal("92001"))
        self.assertEqual((quote.aggressor, quote.classification), ("BUY", "QUOTE_TEST"))
        prior = TradePrint.from_mapping({
            "symbol": "Si-3.27", "price": "92000", "size": "1",
            "timestamp": datetime.now(timezone.utc).isoformat(), "received_monotonic": 100.0,
        })
        tick = classify_aggressor(
            TradePrint(trade.symbol, Decimal("92000.5"), Decimal("2"), trade.event_time, 100.1),
            best_bid=None, best_ask=None, previous_trade=prior,
        )
        self.assertEqual((tick.aggressor, tick.classification), ("BUY", "TICK_RULE"))

    def test_ambiguous_trade_is_not_forced_into_buy_or_sell(self) -> None:
        trade = TradePrint.from_mapping({
            "symbol": "Si-3.27", "price": "92000.5", "size": "7",
            "timestamp": datetime.now(timezone.utc).isoformat(), "received_monotonic": 100.1,
        })
        result = classify_aggressor(trade, best_bid=Decimal("92000"), best_ask=Decimal("92001"))
        self.assertIsNone(result.aggressor)
        self.assertEqual(result.classification, "UNKNOWN")

    def test_trade_delta_excludes_unknown_aggressor_volume(self) -> None:
        stamp = datetime.now(timezone.utc).isoformat()
        trades = [
            {"symbol": "Si-3.27", "price": "92001", "size": "4", "side": "BUY", "timestamp": stamp, "received_monotonic": 100.1},
            {"symbol": "Si-3.27", "price": "92000.5", "size": "2", "side": "SELL", "timestamp": stamp, "received_monotonic": 100.2},
            {"symbol": "Si-3.27", "price": "92000.5", "size": "3", "timestamp": stamp, "received_monotonic": 100.3},
        ]
        prior = {
            "symbol": "Si-3.27", "price": "92000.5", "size": "1",
            "timestamp": stamp, "received_monotonic": 100.0,
        }
        aligned_book = {**self.book, "timestamp": stamp}
        result = build_order_flow_snapshot(
            aligned_book, trades, previous_trade=prior, now_monotonic=100.4
        )
        self.assertEqual(result.buy_aggressor_quantity, Decimal("4"))
        self.assertEqual(result.sell_aggressor_quantity, Decimal("2"))
        self.assertEqual(result.unknown_aggressor_quantity, Decimal("3"))
        self.assertEqual(result.trade_delta, Decimal("2"))
        self.assertAlmostEqual(result.classified_trade_ratio, 6 / 9)

    def test_stale_empty_and_crossed_books_fail_closed(self) -> None:
        stale = build_order_flow_snapshot(self.book, now_monotonic=105.0)
        self.assertFalse(stale.valid)
        self.assertEqual(stale.reason, "STALE_BOOK")
        empty = dict(self.book, bids=[], asks=[])
        result = build_order_flow_snapshot(empty, now_monotonic=100.1)
        self.assertFalse(result.valid)
        self.assertEqual(result.reason, "EMPTY_OR_CROSSED_BOOK")
        crossed = dict(self.book, bids=[{"price": "92002", "quantity": "1"}])
        result = build_order_flow_snapshot(crossed, now_monotonic=100.1)
        self.assertFalse(result.valid)

    def test_stale_trade_prints_are_excluded_and_reported(self) -> None:
        stamp = datetime.now(timezone.utc).isoformat()
        trades = [
            {"symbol": "Si-3.27", "price": "92001", "size": "5", "side": "BUY", "timestamp": stamp, "received_monotonic": 90.0},
            {"symbol": "Si-3.27", "price": "92001", "size": "2", "side": "BUY", "timestamp": stamp, "received_monotonic": 99.5},
        ]
        aligned_book = {**self.book, "timestamp": stamp}
        result = build_order_flow_snapshot(
            aligned_book, trades, now_monotonic=100.0, max_trade_age_sec=2.0
        )
        self.assertEqual(result.buy_aggressor_quantity, Decimal("2"))
        self.assertEqual(result.stale_trade_count, 1)
        self.assertTrue(result.trade_data_available)
        self.assertTrue(result.trade_data_fresh)

    def test_trade_newer_than_book_snapshot_is_excluded_until_book_catches_up(self) -> None:
        book_time = datetime(2026, 12, 19, 10, 0, tzinfo=timezone.utc)
        newer_trade_time = book_time.replace(second=1)
        book = {
            **self.book,
            "timestamp": book_time.isoformat(),
            "received_monotonic": 100.0,
        }
        trade = {
            "symbol": "Si-3.27",
            "price": "92001",
            "size": "3",
            "side": "BUY",
            "timestamp": newer_trade_time.isoformat(),
            "received_monotonic": 100.1,
        }

        stale_pair = build_order_flow_snapshot(
            book, [trade], now_monotonic=100.2,
        )
        self.assertEqual(stale_pair.buy_aggressor_quantity, Decimal("0"))
        self.assertEqual(stale_pair.stale_trade_count, 1)
        self.assertFalse(stale_pair.trade_data_available)

        refreshed_book = {
            **book,
            "timestamp": newer_trade_time.isoformat(),
            "received_monotonic": 100.3,
        }
        aligned_pair = build_order_flow_snapshot(
            refreshed_book, [trade], now_monotonic=100.4,
        )
        self.assertEqual(aligned_pair.buy_aggressor_quantity, Decimal("3"))
        self.assertEqual(aligned_pair.stale_trade_count, 0)
        self.assertTrue(aligned_pair.trade_data_available)

    def test_future_previous_trade_does_not_seed_tick_rule(self) -> None:
        book_time = datetime(2026, 12, 19, 10, 0, tzinfo=timezone.utc)
        future_time = book_time.replace(second=1)
        book = {**self.book, "timestamp": book_time.isoformat()}
        previous = {
            "symbol": "Si-3.27", "price": "92000", "size": "1",
            "timestamp": future_time.isoformat(), "received_monotonic": 100.0,
        }
        current = {
            "symbol": "Si-3.27", "price": "92000.5", "size": "1",
            "timestamp": book_time.isoformat(), "received_monotonic": 100.1,
        }
        result = build_order_flow_snapshot(
            book, [current], previous_trade=previous, now_monotonic=100.2,
        )
        self.assertEqual(result.unknown_aggressor_quantity, Decimal("1"))
        self.assertEqual(result.buy_aggressor_quantity, Decimal("0"))
        self.assertEqual(result.sell_aggressor_quantity, Decimal("0"))

    def test_previous_book_units_must_match(self) -> None:
        previous = dict(self.book, quantity_unit="LOTS")
        with self.assertRaises(OrderFlowDataError):
            build_order_flow_snapshot(
                self.book, previous_book=previous, now_monotonic=100.1
            )

    def test_delta_without_reconstructed_snapshot_is_rejected(self) -> None:
        delta = dict(self.book, is_snapshot=False)
        result = build_order_flow_snapshot(delta, now_monotonic=100.1)
        self.assertFalse(result.valid)
        self.assertEqual(result.reason, "DELTA_WITHOUT_RECONSTRUCTED_SNAPSHOT")


if __name__ == "__main__":
    unittest.main()
