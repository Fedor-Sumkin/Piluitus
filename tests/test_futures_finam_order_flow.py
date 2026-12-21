from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone

from futures.finam_order_flow import FinamOrderFlowShadow


class FinamOrderFlowShadowTests(unittest.TestCase):
    def setUp(self) -> None:
        self.shadow = FinamOrderFlowShadow({
            "Si-3.27@RTSX": {
                "quantity_unit": "CONTRACTS",
                "book_lot_size": 10,
                "trade_size_multiplier": 1,
                "price_tick": "1",
            }
        })
        self.stamp = datetime.now(timezone.utc).isoformat()

    def book_event(self, received: float = 100.0) -> dict:
        return {
            "event_type": "ORDER_BOOK",
            "ticker": "SI-3.27",
            "symbol": "SI-3.27@RTSX",
            "bid_levels": [[92000, 2], [91999, 3]],
            "ask_levels": [[92001, 4], [92002, 2]],
            "book_valid": True,
            "order_book_timestamp": self.stamp,
            "received_monotonic": received,
        }

    def test_book_rejects_missing_zero_and_non_finite_receive_clock(self) -> None:
        for received in (None, 0.0, float("nan"), float("inf")):
            shadow = FinamOrderFlowShadow({
                "Si-3.27@RTSX": {
                    "quantity_unit": "CONTRACTS",
                    "book_lot_size": 10,
                    "trade_size_multiplier": 1,
                    "price_tick": "1",
                }
            })
            event = self.book_event()
            if received is None:
                event.pop("received_monotonic")
            else:
                event["received_monotonic"] = received
            self.assertIsNone(shadow.ingest_order_book(event))
            self.assertIsNone(shadow.latest_book("SI-3.27@RTSX"))
            self.assertEqual(
                shadow.diagnostics()["rejected"]["invalid_receive_timestamp"], 1
            )

    def test_trade_rejects_missing_zero_and_non_finite_receive_clock(self) -> None:
        self.shadow.ingest_order_book(self.book_event())
        for received in (None, 0.0, float("nan"), float("inf")):
            event = {
                "event_type": "INSTRUMENT_TRADE",
                "symbol": "SI-3.27@RTSX",
                "ticker": "SI-3.27",
                "price": "92001",
                "size": "2",
                "side": "BUY",
                "timestamp": self.stamp,
            }
            if received is not None:
                event["received_monotonic"] = received
            self.assertIsNone(self.shadow.ingest_trade(event))
        self.assertEqual(
            self.shadow.diagnostics()["rejected"]["invalid_receive_timestamp"], 4
        )

    def test_book_lots_are_converted_only_by_explicit_verified_multiplier(self) -> None:
        snapshot = self.shadow.ingest_order_book(self.book_event())
        self.assertIsNotNone(snapshot)
        self.assertTrue(snapshot.valid)
        self.assertEqual(snapshot.quantity_unit, "CONTRACTS")
        self.assertEqual(snapshot.depth_bid, 50)
        self.assertEqual(snapshot.depth_ask, 60)
        self.assertEqual(snapshot.spread_ticks, 1)

    def test_dynamic_tick_band_is_used_for_spread_ticks(self) -> None:
        shadow = FinamOrderFlowShadow({
            "Si-3.27@RTSX": {
                "quantity_unit": "CONTRACTS",
                "book_lot_size": 10,
                "trade_size_multiplier": 1,
                "price_tick": "1",
                "price_tick_bands": [
                    {"min_price": None, "max_price": "92000", "tick": "1"},
                    {"min_price": "92000", "max_price": None, "tick": "0.5"},
                ],
            }
        })
        result = shadow.ingest_order_book(self.book_event())
        self.assertIsNotNone(result)
        self.assertEqual(result.spread_ticks, 2)

    def test_dynamic_tick_band_without_matching_midpoint_has_no_base_tick_fallback(self) -> None:
        shadow = FinamOrderFlowShadow({
            "Si-3.27@RTSX": {
                "quantity_unit": "CONTRACTS",
                "book_lot_size": 10,
                "price_tick": "1",
                "price_tick_bands": [
                    {"min_price": "93000", "max_price": None, "tick": "0.5"},
                ],
            }
        })
        result = shadow.ingest_order_book(self.book_event())
        self.assertIsNotNone(result)
        self.assertIsNone(result.spread_ticks)

    def test_latest_book_exposes_normalized_contract_depth(self) -> None:
        self.shadow.ingest_order_book(self.book_event())
        book = self.shadow.latest_book("SI-3.27@RTSX")
        self.assertIsNotNone(book)
        self.assertEqual(book.quantity_unit, "CONTRACTS")
        self.assertEqual(book.bids[0].quantity, 20)
        self.assertEqual(book.asks[0].quantity, 40)

    def test_trade_stream_is_added_to_shadow_delta(self) -> None:
        self.shadow.ingest_order_book(self.book_event())
        result = self.shadow.ingest_trade({
            "event_type": "INSTRUMENT_TRADE",
            "ticker": "SI-3.27",
            "symbol": "SI-3.27@RTSX",
            "price": "92001",
            "size": "3",
            "side": "BUY",
            "trade_id": "t-1",
            "timestamp": self.stamp,
            "received_monotonic": 100.2,
        })
        self.assertIsNotNone(result)
        self.assertEqual(result.buy_aggressor_quantity, 3)
        self.assertEqual(result.trade_delta, 3)
        self.assertTrue(result.trade_data_fresh)

    def test_identical_tickers_on_different_mics_keep_separate_books(self) -> None:
        shadow = FinamOrderFlowShadow({
            "SI-3.27@RTSX": {
                "quantity_unit": "CONTRACTS", "book_lot_size": 1, "price_tick": "1",
            },
            "SI-3.27@OTHER": {
                "quantity_unit": "CONTRACTS", "book_lot_size": 1, "price_tick": "1",
            },
        })
        first = self.book_event(100.0)
        first["ticker"] = "SI-3.27@RTSX"
        second = self.book_event(100.2)
        second["ticker"] = "SI-3.27"
        second["symbol"] = "SI-3.27@OTHER"
        second["bid_levels"] = [[93000, 2]]
        second["ask_levels"] = [[93001, 3]]

        self.assertIsNotNone(shadow.ingest_order_book(first))
        self.assertIsNotNone(shadow.ingest_order_book(second))
        self.assertEqual(shadow.latest_book("SI-3.27@RTSX").bids[0].price, 92000)
        self.assertEqual(shadow.latest_book("SI-3.27@OTHER").bids[0].price, 93000)


    def test_book_only_configuration_works_without_assuming_trade_size_units(self) -> None:
        shadow = FinamOrderFlowShadow({
            "Si-3.27@RTSX": {
                "quantity_unit": "CONTRACTS",
                "book_lot_size": 10,
                "price_tick": "1",
            }
        })
        snapshot = shadow.ingest_order_book(self.book_event())
        self.assertIsNotNone(snapshot)
        self.assertTrue(snapshot.valid)
        self.assertFalse(snapshot.trade_data_available)
        trade = shadow.ingest_trade({
            "event_type": "INSTRUMENT_TRADE",
            "ticker": "SI-3.27@RTSX",
            "price": "92001",
            "size": "3",
            "side": "BUY",
            "timestamp": self.stamp,
            "received_monotonic": 100.2,
        })
        self.assertIsNone(trade)
        self.assertEqual(
            shadow.diagnostics()["rejected"]["unconfigured_trade_unit"], 1
        )

    def test_unconfigured_contract_is_not_guessed(self) -> None:
        result = self.shadow.ingest_order_book({
            **self.book_event(),
            "ticker": "UNKNOWN",
            "symbol": "UNKNOWN@RTSX",
        })
        self.assertIsNone(result)
        self.assertEqual(
            self.shadow.diagnostics()["rejected"]["unconfigured_book_unit"], 1
        )

    def test_fractional_exchange_lot_size_is_rejected(self) -> None:
        result = self.shadow.ingest_order_book({
            **self.book_event(),
            "bid_levels": [[92000, "2.5"]],
        })
        self.assertIsNone(result)
        self.assertEqual(
            self.shadow.diagnostics()["rejected"]["malformed_book"], 1
        )

    def test_invalid_book_clears_buffered_trade_context(self) -> None:
        self.assertIsNotNone(self.shadow.ingest_order_book(self.book_event(100.0)))
        trade = {
            "event_type": "INSTRUMENT_TRADE",
            "ticker": "SI-3.27",
            "symbol": "SI-3.27@RTSX",
            "price": "92001",
            "size": "3",
            "side": "BUY",
            "trade_id": "before-invalid-book",
            "timestamp": self.stamp,
            "received_monotonic": 100.2,
        }
        self.assertIsNotNone(self.shadow.ingest_trade(trade))
        self.assertEqual(self.shadow.diagnostics()["buffered_trades"], 1)

        invalid = {**self.book_event(100.3), "book_valid": False}
        self.assertIsNone(self.shadow.ingest_order_book(invalid))
        self.assertEqual(self.shadow.diagnostics()["buffered_trades"], 0)
        self.assertIsNone(self.shadow.latest_book("SI-3.27@RTSX"))

        recovered = self.shadow.ingest_order_book(self.book_event(100.4))
        self.assertIsNotNone(recovered)
        self.assertFalse(recovered.trade_data_available)
        self.assertEqual(recovered.buy_aggressor_quantity, 0)

    def test_invalid_provider_book_is_rejected(self) -> None:
        result = self.shadow.ingest_order_book({
            **self.book_event(),
            "book_valid": False,
        })
        self.assertIsNone(result)
        self.assertEqual(
            self.shadow.diagnostics()["rejected"]["invalid_provider_book"], 1
        )

    def test_previous_book_generates_ofi(self) -> None:
        self.shadow.ingest_order_book(self.book_event(100.0))
        changed = self.book_event(100.2)
        changed["bid_levels"] = [[92000, 3], [91999, 3]]
        changed["ask_levels"] = [[92001, 3], [92002, 2]]
        result = self.shadow.ingest_order_book(changed)
        self.assertIsNotNone(result)
        # Bid depth increased by 10 contracts; ask best queue fell by 10.
        self.assertEqual(result.order_flow_imbalance, 20.0)


    def test_missing_or_malformed_exchange_timestamps_are_rejected(self) -> None:
        for field in ("order_book_timestamp", "bid_timestamp", "ask_timestamp"):
            event = self.book_event()
            event.pop("order_book_timestamp", None)
            event.pop("bid_timestamp", None)
            event.pop("ask_timestamp", None)
            if field != "order_book_timestamp":
                event[field] = None
            self.assertIsNone(self.shadow.ingest_order_book(event))
            self.assertIsNone(self.shadow.latest_book("SI-3.27@RTSX"))

        self.assertEqual(
            self.shadow.diagnostics()["rejected"]["invalid_event_timestamp"], 3
        )

        self.shadow.ingest_order_book(self.book_event())
        for timestamp in (None, {}, {"nanos": 1}, {"seconds": "bad"},
                          {"seconds": 1, "nanos": 1_000_000_000}):
            event = {
                "event_type": "INSTRUMENT_TRADE",
                "symbol": "SI-3.27@RTSX",
                "price": "92001",
                "size": "2",
                "timestamp": timestamp,
                "received_monotonic": 100.2,
            }
            self.assertIsNone(self.shadow.ingest_trade(event))
        self.assertEqual(
            self.shadow.diagnostics()["rejected"]["malformed_trade"], 5
        )

    def test_non_mapping_events_are_rejected_without_exception(self) -> None:
        self.assertIsNone(self.shadow.ingest_order_book(None))
        self.assertIsNone(self.shadow.ingest_trade([]))
        rejected = self.shadow.diagnostics()["rejected"]
        self.assertEqual(rejected["malformed_book"], 1)
        self.assertEqual(rejected["malformed_trade"], 1)

    def test_protobuf_timestamp_is_normalized_without_local_clock_fallback(self) -> None:
        event = self.book_event()
        event["order_book_timestamp"] = {"seconds": 1_800_000_000, "nanos": 500_000_000}
        result = self.shadow.ingest_order_book(event)
        self.assertIsNotNone(result)
        self.assertEqual(
            self.shadow.latest_book("SI-3.27@RTSX").event_time.timestamp(),
            1_800_000_000.5,
        )

    def test_out_of_order_book_invalidates_previous_snapshot(self) -> None:
        self.assertIsNotNone(self.shadow.ingest_order_book(self.book_event(100.0)))
        delayed = self.book_event(100.2)
        delayed["order_book_timestamp"] = "2020-01-01T00:00:00Z"
        self.assertIsNone(self.shadow.ingest_order_book(delayed))
        self.assertIsNone(self.shadow.latest_book("SI-3.27@RTSX"))
        self.assertEqual(
            self.shadow.diagnostics()["rejected"]["out_of_order_book"], 1
        )

    def test_non_increasing_book_receive_clock_is_rejected(self) -> None:
        self.assertIsNotNone(self.shadow.ingest_order_book(self.book_event(100.0)))
        self.assertIsNone(self.shadow.ingest_order_book(self.book_event(100.0)))
        self.assertIsNone(self.shadow.latest_book("SI-3.27@RTSX"))
        self.assertEqual(
            self.shadow.diagnostics()["rejected"]["out_of_order_book"], 1
        )

    def test_out_of_order_and_duplicate_trades_do_not_change_order_flow(self) -> None:
        self.shadow.ingest_order_book(self.book_event(100.0))
        first = {
            "symbol": "SI-3.27@RTSX", "price": "92001", "size": "2",
            "side": "BUY", "trade_id": "trade-1", "timestamp": self.stamp,
            "received_monotonic": 100.1,
        }
        accepted = self.shadow.ingest_trade(first)
        self.assertIsNotNone(accepted)
        duplicate = {**first, "received_monotonic": 100.2}
        self.assertIsNone(self.shadow.ingest_trade(duplicate))
        self.assertEqual(len(self.shadow._trades["SI-3.27@RTSX"]), 1)
        duplicate_snapshot = self.shadow.snapshot(
            "SI-3.27@RTSX", now_monotonic=100.2
        )
        self.assertIsNotNone(duplicate_snapshot)
        self.assertTrue(duplicate_snapshot.trade_data_fresh)
        delayed = {
            **first, "trade_id": "trade-2", "received_monotonic": 100.3,
            "timestamp": "2020-01-01T00:00:00Z",
        }
        self.assertIsNone(self.shadow.ingest_trade(delayed))
        diagnostics = self.shadow.diagnostics()["rejected"]
        self.assertEqual(diagnostics["duplicate_trade_id"], 1)
        self.assertEqual(diagnostics["out_of_order_trade"], 1)
        self.assertEqual(diagnostics["out_of_order_or_duplicate_trade"], 2)
        # Duplicate delivery must not discard the accepted trade context;
        # the subsequent genuinely delayed print still invalidates the tape.
        self.assertEqual(len(self.shadow._trades["SI-3.27@RTSX"]), 0)
        recovered = self.shadow.ingest_trade({
            **first, "trade_id": "trade-3", "received_monotonic": 100.4,
            "timestamp": self.stamp,
        })
        self.assertIsNotNone(recovered)
        self.assertEqual(len(self.shadow._trades["SI-3.27@RTSX"]), 1)

    def test_trade_receive_clock_must_increase(self) -> None:
        self.shadow.ingest_order_book(self.book_event(100.0))
        event = {
            "symbol": "SI-3.27@RTSX", "price": "92001", "size": "2",
            "side": "BUY", "timestamp": self.stamp, "received_monotonic": 100.1,
        }
        self.assertIsNotNone(self.shadow.ingest_trade(event))
        self.assertIsNone(self.shadow.ingest_trade({**event, "received_monotonic": 100.1}))
        self.assertEqual(
            self.shadow.diagnostics()["rejected"]["out_of_order_or_duplicate_trade"], 1
        )
        self.assertEqual(len(self.shadow._trades["SI-3.27@RTSX"]), 0)

    def test_invalid_window_configuration_is_rejected(self) -> None:
        invalid = (
            {"trade_window": 0},
            {"trade_window": 1.5},
            {"trade_window": True},
            {"max_book_age_sec": 0},
            {"max_book_age_sec": float("nan")},
            {"max_trade_age_sec": float("inf")},
            {"max_trade_age_sec": True},
        )
        for options in invalid:
            with self.subTest(options=options):
                with self.assertRaises(ValueError):
                    FinamOrderFlowShadow({
                        "SI-3.27@RTSX": {
                            "quantity_unit": "CONTRACTS",
                            "book_lot_size": 1,
                        }
                    }, **options)

    def test_snapshot_rejects_invalid_monotonic_clock(self) -> None:
        self.assertIsNotNone(self.shadow.ingest_order_book(self.book_event()))
        for clock in (0, -1, float("nan"), float("inf"), "invalid"):
            with self.subTest(clock=clock):
                self.assertIsNone(self.shadow.snapshot(
                    "SI-3.27@RTSX", now_monotonic=clock
                ))
        self.assertEqual(
            self.shadow.diagnostics()["rejected"]["invalid_snapshot_clock"], 5
        )

if __name__ == "__main__":
    unittest.main()



def test_duplicate_trade_id_remains_rejected_after_tape_buffer_reset():
    shadow = FinamOrderFlowShadow({
        "SI-3.27@RTSX": {
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "trade_size_multiplier": 1,
            "price_tick": "1",
        }
    })
    stamp = datetime.now(timezone.utc).isoformat()
    shadow.ingest_order_book({
        "symbol": "SI-3.27@RTSX",
        "bid_levels": [[100, 1]],
        "ask_levels": [[101, 1]],
        "book_valid": True,
        "order_book_timestamp": stamp,
        "received_monotonic": 10.0,
    })
    first = {
        "symbol": "SI-3.27@RTSX", "price": "101", "size": "1",
        "side": "BUY", "trade_id": "stable-id", "timestamp": stamp,
        "received_monotonic": 10.1,
    }
    assert shadow.ingest_trade(first) is not None
    assert shadow.diagnostics()["buffered_trades"] == 1

    # Simulate the rolling tape being reset while its deduplication watermark
    # remains intact; replayed provider prints must not be reintroduced.
    shadow._trades["SI-3.27@RTSX"].clear()
    assert shadow.ingest_trade({**first, "received_monotonic": 10.2}) is None
    assert shadow.diagnostics()["buffered_trades"] == 0
    assert shadow.ingest_trade({**first, "received_monotonic": 10.3}) is None
    assert shadow.diagnostics()["buffered_trades"] == 0
    assert shadow.diagnostics()["rejected"]["duplicate_trade_id"] == 2



def test_trade_size_none_falls_back_to_quantity():
    shadow = FinamOrderFlowShadow({
        "SI-3.27@RTSX": {
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "trade_size_multiplier": 1,
            "price_tick": "1",
        }
    })
    stamp = datetime.now(timezone.utc).isoformat()
    book = {
        "symbol": "SI-3.27@RTSX",
        "bid_levels": [[100, 10]],
        "ask_levels": [[101, 10]],
        "book_valid": True,
        "order_book_timestamp": stamp,
        "received_monotonic": 100.0,
    }
    assert shadow.ingest_order_book(book) is not None
    trade = {
        "symbol": "SI-3.27@RTSX",
        "price": "101",
        "size": None,
        "quantity": "2",
        "side": "BUY",
        "timestamp": stamp,
        "received_monotonic": 100.1,
    }
    result = shadow.ingest_trade(trade)
    assert result is not None
    assert result.buy_aggressor_quantity == 2
    assert shadow.diagnostics()["buffered_trades"] == 1



    def test_small_book_event_timestamp_regression_within_provider_tolerance_is_clamped(self) -> None:
        first = self.book_event(100.0)
        self.assertIsNotNone(self.shadow.ingest_order_book(first))
        previous_time = self.shadow.latest_book("SI-3.27@RTSX").event_time

        slightly_older = self.book_event(100.1)
        slightly_older["order_book_timestamp"] = (
            datetime.fromisoformat(self.stamp) - timedelta(milliseconds=10)
        ).isoformat()
        result = self.shadow.ingest_order_book(slightly_older)

        self.assertIsNotNone(result)
        self.assertEqual(
            self.shadow.latest_book("SI-3.27@RTSX").event_time,
            previous_time,
        )
        self.assertEqual(
            self.shadow.diagnostics()["rejected"]["tolerated_book_timestamp_regression"],
            1,
        )
        self.assertIsNone(self.shadow.last_rejection_reason)

    def test_material_book_event_timestamp_regression_remains_rejected_with_reason(self) -> None:
        first = self.book_event(100.0)
        self.assertIsNotNone(self.shadow.ingest_order_book(first))
        older = self.book_event(100.1)
        older["order_book_timestamp"] = "2020-01-01T00:00:00Z"

        self.assertIsNone(self.shadow.ingest_order_book(older))
        self.assertIsNone(self.shadow.latest_book("SI-3.27@RTSX"))
        self.assertEqual(self.shadow.last_rejection_reason, "OUT_OF_ORDER_EXCHANGE_TIMESTAMP")

def test_order_flow_accepts_same_frame_books_with_increasing_receive_sequence():
    shadow = FinamOrderFlowShadow({
        "SIH7@RTSX": {
            "quantity_unit": "CONTRACTS", "book_lot_size": 1,
            "trade_size_multiplier": 1, "price_tick": "1",
        }
    })
    stamp = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc).isoformat()
    first = {
        "event_type": "ORDER_BOOK", "symbol": "SIH7@RTSX",
        "bid_levels": [[100, 2], [99, 2]], "ask_levels": [[101, 2], [102, 2]],
        "book_valid": True, "order_book_timestamp": stamp,
        "received_monotonic": 100.0, "receive_sequence": 1,
    }
    assert shadow.ingest_order_book(first) is not None
    second = {
        **first, "bid_levels": [[100, 3], [99, 2]],
        "receive_sequence": 2,
    }
    assert shadow.ingest_order_book(second) is not None
    assert shadow.latest_book("SIH7@RTSX").bids[0].quantity == 3
    assert shadow.diagnostics()["rejected"].get("out_of_order_book", 0) == 0


def test_order_flow_accepts_same_frame_trades_with_increasing_receive_sequence():
    shadow = FinamOrderFlowShadow({
        "SIH7@RTSX": {
            "quantity_unit": "CONTRACTS", "book_lot_size": 1,
            "trade_size_multiplier": 1, "price_tick": "1",
        }
    })
    stamp = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc).isoformat()
    book = {
        "event_type": "ORDER_BOOK", "symbol": "SIH7@RTSX",
        "bid_levels": [[100, 2]], "ask_levels": [[101, 2]],
        "book_valid": True, "order_book_timestamp": stamp,
        "received_monotonic": 100.0, "receive_sequence": 1,
    }
    assert shadow.ingest_order_book(book) is not None
    common = {
        "event_type": "INSTRUMENT_TRADE", "symbol": "SIH7@RTSX",
        "price": "101", "size": "1", "side": "BUY",
        "timestamp": stamp, "received_monotonic": 100.1,
    }
    assert shadow.ingest_trade({**common, "trade_id": "frame-a", "receive_sequence": 2}) is not None
    assert shadow.ingest_trade({**common, "trade_id": "frame-b", "receive_sequence": 3}) is not None
    assert shadow.diagnostics()["buffered_trades"] == 2
