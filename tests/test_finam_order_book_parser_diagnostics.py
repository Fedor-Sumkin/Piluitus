from __future__ import annotations

import asyncio
import json
import unittest
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from finam_client import FinamBrokerClient, _should_resync_position_order_book
from exchange.finam_market_stream import (
    _find_order_book_subscription_for_state_key,
    _normalize_position_subscription_symbols,
    _order_book_state_key_for_symbol,
    _position_rest_snapshot_ticker,
)


class FinamOrderBookParserDiagnosticsTests(unittest.TestCase):
    def setUp(self) -> None:
        self.client = FinamBrokerClient(token="test-token")
        self.now = datetime.now(timezone.utc)

    def envelope(self, timestamp: datetime, book: dict, received_monotonic: float | None = None) -> dict:
        envelope = {
            "type": "DATA",
            "subscription_type": "ORDER_BOOK",
            "timestamp": timestamp.isoformat(),
            "payload": {"order_book": [book]},
        }
        if received_monotonic is not None:
            envelope["_received_monotonic"] = received_monotonic
        return envelope

    def test_invalidated_delta_chain_waits_for_a_new_full_snapshot(self) -> None:
        symbol = "RIH7@RTSX"
        snapshot = {
            "symbol": symbol, "is_snapshot": True,
            "bids": [{"price": 100.0, "buySize": 10.0}],
            "asks": [{"price": 101.0, "sellSize": 12.0}],
        }
        first = self.client._extract_order_book_updates(self.envelope(self.now, snapshot))
        self.assertEqual(len(first), 1)
        self.assertTrue(first[0]["book_valid"])

        self.client._crossed_bbo_since[symbol] = time.monotonic()
        self.assertTrue(self.client.invalidate_order_book_stream_state(
            symbol, reason="REJECTED_STALE_EXCHANGE_TIMESTAMP"
        ))
        self.assertNotIn(symbol, self.client._order_book_state)
        self.assertIn(symbol, self.client._order_book_snapshot_required)
        self.assertNotIn(symbol, self.client._crossed_bbo_since)
        self.assertEqual(self.client._order_book_stream_invalidation_count, 1)
        self.assertEqual(
            self.client._order_book_stream_invalidation_last["reason"],
            "REJECTED_STALE_EXCHANGE_TIMESTAMP",
        )

        delta = {"symbol": symbol, "rows": [{"price": 100.0, "buySize": 7.0}]}
        ignored = self.client._extract_order_book_updates(
            self.envelope(self.now + timedelta(seconds=1), delta)
        )
        self.assertEqual(ignored, [])
        self.assertNotIn(symbol, self.client._order_book_state)
        self.assertIn(symbol, self.client._order_book_stream_resync_requested)

        class FakeWebSocket:
            def __init__(self) -> None:
                self.sent = []

            async def send(self, message: str) -> None:
                self.sent.append(json.loads(message))

        websocket = FakeWebSocket()
        subscribed = {symbol}
        subscribed_since = {symbol: 0.0}
        from app.market_data import FuturesMarketDataManager
        self.client.jwt_token = "test-jwt"
        manager = FuturesMarketDataManager(self.client, lambda _event: None)
        manager.symbols = (symbol,)
        resynced = asyncio.run(
            manager._resubscribe_invalidated_order_books(
                websocket, now_monotonic=100.0,
            )
        )
        self.assertEqual(resynced, 1)
        self.assertEqual(
            [item["action"] for item in websocket.sent],
            ["UNSUBSCRIBE", "SUBSCRIBE"],
        )
        self.assertEqual(
            [item["data"]["symbol"] for item in websocket.sent],
            [symbol, symbol],
        )
        self.assertNotIn(symbol, self.client._order_book_stream_resync_requested)
        self.assertIn(symbol, self.client._order_book_snapshot_required)
        self.assertEqual(manager.status()["order_book_resync"]["completed"], 1)
        self.assertEqual(manager.status()["order_book_resync"]["last"]["symbol"], symbol)

        recovered = self.client._extract_order_book_updates(
            self.envelope(self.now + timedelta(seconds=2), snapshot)
        )
        self.assertEqual(len(recovered), 1)
        self.assertTrue(recovered[0]["book_valid"])
        self.assertNotIn(symbol, self.client._order_book_snapshot_required)
        self.assertEqual(self.client._order_book_state[symbol]["bids"][100.0], 10.0)

    def test_trade_parser_preserves_socket_ingress_timestamp(self) -> None:
        received_at = datetime.now(timezone.utc).isoformat()
        envelope = {
            "timestamp": self.now.isoformat(),
            "_received_monotonic": time.monotonic(),
            "_received_at_utc": received_at,
            "payload": {"trades": [{
                "symbol": "RIH7@RTSX", "tradeId": "ingress-1",
                "price": "100", "size": "1", "timestamp": self.now.isoformat(),
            }]},
        }
        trades = self.client._extract_instrument_trades(envelope)
        self.assertEqual(len(trades), 1)
        self.assertEqual(trades[0]["received_at_utc"], received_at)

    def test_order_book_invalidation_rejects_unqualified_symbol(self) -> None:
        self.assertFalse(self.client.invalidate_order_book_stream_state("RIH7"))
        self.assertEqual(self.client._order_book_stream_invalidation_count, 0)

    def test_order_book_size_parser_accepts_integer_decimal_strings_and_rejects_fractional_values(self) -> None:
        parse = self.client._book_size_lots
        self.assertEqual(parse("1100.0"), 1100)
        self.assertEqual(parse({"value": "905.000"}), 905)
        self.assertEqual(parse(0), 0)
        for invalid in ("1100.5", "-1", "NaN", "Infinity", "bad", True, None):
            self.assertIsNone(parse(invalid))

    def test_same_root_on_different_mics_keeps_independent_depth(self) -> None:
        first = {
            "symbol": "RIH7@RTSX", "is_snapshot": True,
            "bids": [{"price": 100.0, "buySize": 10.0}],
            "asks": [{"price": 101.0, "sellSize": 12.0}],
        }
        second = {
            "symbol": "RIH7@OTHER", "is_snapshot": True,
            "bids": [{"price": 200.0, "buySize": 20.0}],
            "asks": [{"price": 201.0, "sellSize": 22.0}],
        }
        updates_a = self.client._extract_order_book_updates(self.envelope(self.now, first))
        updates_b = self.client._extract_order_book_updates(self.envelope(self.now, second))
        self.assertEqual(updates_a[0]["symbol"], "RIH7@RTSX")
        self.assertEqual(updates_b[0]["symbol"], "RIH7@OTHER")
        self.assertEqual(self.client._order_book_state["RIH7@RTSX"]["bids"][100.0], 10.0)
        self.assertEqual(self.client._order_book_state["RIH7@OTHER"]["bids"][200.0], 20.0)


    def test_fractional_book_delta_is_ignored_without_deleting_valid_level(self) -> None:
        snapshot = {
            "symbol": "SBER@MISX",
            "is_snapshot": True,
            "bids": [{"price": 100.0, "buySize": "1100.0"}],
            "asks": [{"price": 101.0, "sellSize": "1200.0"}],
        }
        self.client._extract_order_book_updates(self.envelope(self.now, snapshot))
        delta = {"symbol": "SBER@MISX", "rows": [{"price": 100.0, "buySize": "1100.5"}]}
        update = self.client._extract_order_book_updates(self.envelope(self.now + timedelta(seconds=1), delta))
        self.assertEqual(self.client._order_book_state["SBER"]["bids"][100.0], 1100)
        self.assertEqual(len(update), 1)
        self.assertTrue(update[0]["book_valid"])

    def test_socket_ingress_timestamp_is_preserved_on_book_updates(self) -> None:
        received_at = datetime.now(timezone.utc).isoformat()
        snapshot = {
            "symbol": "RIH7@RTSX", "is_snapshot": True,
            "bids": [{"price": 100.0, "buySize": 10.0}],
            "asks": [{"price": 101.0, "sellSize": 12.0}],
        }
        envelope = self.envelope(self.now, snapshot)
        envelope["_received_at_utc"] = received_at
        updates = self.client._extract_order_book_updates(envelope)
        self.assertEqual(len(updates), 1)
        self.assertEqual(updates[0]["received_at_utc"], received_at)

    def test_missing_event_timestamp_does_not_initialize_or_mutate_book(self) -> None:
        snapshot = {
            "symbol": "SI-3.27@RTSX", "is_snapshot": True,
            "bids": [{"price": 100.0, "buySize": 10.0}],
            "asks": [{"price": 101.0, "sellSize": 12.0}],
        }
        envelope = self.envelope(self.now, snapshot, received_monotonic=100.0)
        envelope.pop("timestamp")
        updates = self.client._extract_order_book_updates(envelope)
        self.assertEqual(updates, [])
        self.assertEqual(self.client._last_order_book_invalid_timestamp_tickers, {"SI-3.27@RTSX"})
        self.assertNotIn("SI-3.27@RTSX", self.client._order_book_state)

    def test_first_event_with_material_future_timestamp_is_rejected(self) -> None:
        snapshot = {
            "symbol": "SI-3.27@RTSX", "is_snapshot": True,
            "bids": [{"price": 100.0, "buySize": 10.0}],
            "asks": [{"price": 101.0, "sellSize": 12.0}],
        }
        updates = self.client._extract_order_book_updates(
            self.envelope(self.now + timedelta(seconds=5), snapshot, received_monotonic=100.0)
        )
        self.assertEqual(updates, [])
        self.assertEqual(self.client._last_order_book_invalid_timestamp_tickers, {"SI-3.27@RTSX"})
        self.assertNotIn("SI-3.27@RTSX", self.client._order_book_state)

    def test_out_of_order_delta_is_classified_by_ticker_and_not_applied(self) -> None:
        snapshot = {
            "symbol": "SBER@MISX",
            "is_snapshot": True,
            "bids": [{"price": 100.0, "buySize": 10.0}],
            "asks": [{"price": 101.0, "sellSize": 12.0}],
        }
        first = self.client._extract_order_book_updates(
            self.envelope(self.now, snapshot)
        )
        self.assertEqual(len(first), 1)
        self.assertTrue(first[0]["book_valid"])

        old_delta = {
            "symbol": "SBER@MISX",
            "rows": [{"price": 100.0, "buySize": 2.0}],
        }
        second = self.client._extract_order_book_updates(
            self.envelope(self.now - timedelta(seconds=3), old_delta)
        )

        self.assertEqual(second, [])
        self.assertEqual(self.client._last_order_book_out_of_order_tickers, {"SBER"})
        self.assertNotIn("SBER", self.client._last_order_book_unrecognized_tickers)
        detail = self.client._last_order_book_out_of_order_details["SBER"]
        self.assertGreater(detail["age_delta_ms"], 0.0)
        self.assertEqual(detail["event_timestamp"], (self.now - timedelta(seconds=3)).isoformat())
        self.assertGreater(detail["prior_monotonic"], detail["event_monotonic"])
        state = self.client._order_book_state["SBER"]
        self.assertEqual(state["bids"][100.0], 10.0)

    def test_out_of_order_futures_deltas_keep_exact_mic_when_roots_match(self) -> None:
        for symbol, bid, ask in (("RIH7@RTSX", 100.0, 101.0), ("RIH7@OTHER", 200.0, 201.0)):
            snapshot = {
                "symbol": symbol,
                "is_snapshot": True,
                "bids": [{"price": bid, "buySize": 10.0}],
                "asks": [{"price": ask, "sellSize": 12.0}],
            }
            accepted = self.client._extract_order_book_updates(
                self.envelope(self.now, snapshot)
            )
            self.assertEqual(len(accepted), 1)

        out_of_order_keys = set()
        for symbol, bid in (("RIH7@RTSX", 100.0), ("RIH7@OTHER", 200.0)):
            stale_delta = {
                "symbol": symbol,
                "rows": [{"price": bid, "buySize": 5.0}],
            }
            rejected = self.client._extract_order_book_updates(
                self.envelope(self.now - timedelta(seconds=3), stale_delta)
            )
            self.assertEqual(rejected, [])
            out_of_order_keys.update(self.client._last_order_book_out_of_order_tickers)

        self.assertEqual(out_of_order_keys, {"RIH7@RTSX", "RIH7@OTHER"})
        self.assertEqual(
            self.client._extract_order_book_symbol_hints({
                "payload": {"order_book": [
                    {"symbol": "RIH7@RTSX"},
                    {"symbol": "RIH7@OTHER"},
                    {"symbol": "SBER@MISX"},
                ]}
            }),
            {"RIH7@RTSX", "RIH7@OTHER", "SBER"},
        )
        self.assertEqual(self.client._order_book_state["RIH7@RTSX"]["bids"][100.0], 10.0)
        self.assertEqual(self.client._order_book_state["RIH7@OTHER"]["bids"][200.0], 10.0)

    def test_small_provider_timestamp_regression_is_tolerated_without_rewinding_watermark(self) -> None:
        snapshot = {
            "symbol": "SBER@MISX",
            "is_snapshot": True,
            "bids": [{"price": 100.0, "buySize": 10.0}],
            "asks": [{"price": 101.0, "sellSize": 12.0}],
        }
        with patch("exchange.finam_order_book._event_timestamp_to_monotonic", return_value=100.0):
            initial = self.client._extract_order_book_updates(
                self.envelope(self.now, snapshot, 100.0)
            )
        self.assertEqual(len(initial), 1)

        small_reversal = {
            "symbol": "SBER@MISX",
            "rows": [{"price": 100.0, "buySize": 7.0}],
        }
        with patch("exchange.finam_order_book._event_timestamp_to_monotonic", return_value=99.990):
            update = self.client._extract_order_book_updates(
                self.envelope(self.now - timedelta(milliseconds=10), small_reversal, 100.02)
            )

        self.assertEqual(len(update), 1)
        self.assertNotIn("SBER", self.client._last_order_book_out_of_order_tickers)
        self.assertEqual(self.client._order_book_state["SBER"]["bids"][100.0], 7.0)
        self.assertEqual(self.client._order_book_state["SBER"]["last_event_monotonic"], 100.0)

    def test_material_provider_timestamp_regression_is_still_rejected(self) -> None:
        snapshot = {
            "symbol": "SBER@MISX",
            "is_snapshot": True,
            "bids": [{"price": 100.0, "buySize": 10.0}],
            "asks": [{"price": 101.0, "sellSize": 12.0}],
        }
        with patch("exchange.finam_order_book._event_timestamp_to_monotonic", return_value=100.0):
            self.client._extract_order_book_updates(
                self.envelope(self.now, snapshot, 100.0)
            )
        delta = {
            "symbol": "SBER@MISX",
            "rows": [{"price": 100.0, "buySize": 7.0}],
        }
        with patch("exchange.finam_order_book._event_timestamp_to_monotonic", return_value=99.970):
            update = self.client._extract_order_book_updates(
                self.envelope(self.now - timedelta(milliseconds=30), delta, 100.03)
            )
        self.assertEqual(update, [])
        self.assertEqual(self.client._last_order_book_out_of_order_tickers, {"SBER"})
        self.assertEqual(self.client._order_book_state["SBER"]["bids"][100.0], 10.0)

    def test_crossed_futures_book_keeps_exact_mic_state_key(self) -> None:
        symbol = "RIH7@RTSX"
        crossed = {
            "symbol": symbol,
            "is_snapshot": True,
            "bids": [{"price": 102.0, "buySize": 10.0}],
            "asks": [{"price": 101.0, "sellSize": 12.0}],
        }
        updates = self.client._extract_order_book_updates(
            self.envelope(self.now, crossed)
        )
        self.assertEqual(len(updates), 1)
        self.assertEqual(updates[0]["ticker"], "RIH7")
        self.assertEqual(updates[0]["symbol"], symbol)
        self.assertFalse(updates[0]["book_valid"])
        self.assertEqual(updates[0]["provider_payload_shape"], "BIDS_ASKS")
        self.assertEqual(
            updates[0]["provider_bids_sample"],
            [{"price": "102.0", "buySize": "10.0"}],
        )
        self.assertEqual(
            updates[0]["provider_asks_sample"],
            [{"price": "101.0", "sellSize": "12.0"}],
        )
        self.assertIn(symbol, self.client._crossed_bbo_since)
        self.assertIn(symbol, self.client._order_book_state)

    def test_crossed_bbo_episode_records_recovery_duration(self) -> None:
        base_mono = time.monotonic()
        snapshot = {
            "symbol": "SBER@MISX",
            "is_snapshot": True,
            "bids": [{"price": 100.0, "buySize": 10.0}],
            "asks": [{"price": 101.0, "sellSize": 12.0}],
        }
        initial = self.client._extract_order_book_updates(
            self.envelope(self.now, snapshot, base_mono)
        )
        self.assertTrue(initial[0]["book_valid"])

        crossed = {
            "symbol": "SBER@MISX",
            "rows": [{"price": 102.0, "buySize": 5.0}],
        }
        crossed_updates = self.client._extract_order_book_updates(
            self.envelope(self.now, crossed, base_mono + 1.0)
        )
        self.assertEqual(len(crossed_updates), 1)
        self.assertFalse(crossed_updates[0]["book_valid"])
        self.assertTrue(crossed_updates[0]["crossed_started"])
        self.assertAlmostEqual(crossed_updates[0]["crossed_duration_sec"], 0.0, places=2)

        # Remove the crossed 102.0 bid level. Adding a higher ask alone
        # cannot recover the book while the old best ask at 101.0 remains
        # crossed by the 102.0 bid.
        recovered = {
            "symbol": "SBER@MISX",
            "rows": [{"price": 102.0, "buySize": 0.0}],
        }
        recovered_updates = self.client._extract_order_book_updates(
            self.envelope(self.now, recovered, base_mono + 2.0)
        )
        self.assertTrue(recovered_updates[0]["book_valid"])
        self.assertTrue(recovered_updates[0]["crossed_recovered"])
        self.assertAlmostEqual(
            recovered_updates[0]["crossed_recovered_after_sec"], 1.0, places=2
        )
        self.assertNotIn("SBER", self.client._crossed_bbo_since)


    def test_reconnect_requires_full_snapshot_before_accepting_futures_deltas(self) -> None:
        symbol = "RIH7@RTSX"
        self.client._order_book_snapshot_required.add(symbol)
        delta = {
            "symbol": symbol,
            "rows": [
                {"price": 100.0, "buySize": 10.0},
                {"price": 101.0, "sellSize": 12.0},
            ],
        }
        rejected = self.client._extract_order_book_updates(self.envelope(self.now, delta))
        self.assertEqual(rejected, [])
        self.assertIn(symbol, self.client._order_book_snapshot_required)
        self.assertNotIn(symbol, self.client._order_book_state)
        self.assertEqual(self.client._last_order_book_snapshot_wait_tickers, {symbol})

        snapshot = {
            "symbol": symbol,
            "is_snapshot": True,
            "bids": [{"price": 100.0, "buySize": 10.0}],
            "asks": [{"price": 101.0, "sellSize": 12.0}],
        }
        accepted = self.client._extract_order_book_updates(
            self.envelope(self.now + timedelta(seconds=1), snapshot)
        )
        self.assertEqual(len(accepted), 1)
        self.assertTrue(accepted[0]["book_valid"])
        self.assertNotIn(symbol, self.client._order_book_snapshot_required)

    def test_deltas_are_ignored_after_resubscribe_until_full_snapshot(self) -> None:
        self.client._order_book_snapshot_required.add("SBER")
        delta = {
            "symbol": "SBER@MISX",
            "rows": [
                {"price": 100.0, "buySize": 10.0},
                {"price": 101.0, "sellSize": 12.0},
            ],
        }
        updates = self.client._extract_order_book_updates(
            self.envelope(self.now, delta)
        )
        self.assertEqual(updates, [])
        self.assertEqual(self.client._last_order_book_snapshot_wait_tickers, {"SBER"})
        self.assertNotIn("SBER", self.client._order_book_state)

        snapshot = {
            "symbol": "SBER@MISX",
            "is_data_snapshot": True,
            "bids": [{"price": 100.0, "buySize": 10.0}],
            "asks": [{"price": 101.0, "sellSize": 12.0}],
        }
        recovered = self.client._extract_order_book_updates(
            self.envelope(self.now + timedelta(seconds=1), snapshot)
        )
        self.assertEqual(len(recovered), 1)
        self.assertTrue(recovered[0]["book_valid"])
        self.assertNotIn("SBER", self.client._order_book_snapshot_required)
        self.assertEqual(self.client._order_book_state["SBER"]["bids"][100.0], 10.0)

    def test_reconnect_snapshot_gate_preserves_exact_non_misx_mic(self) -> None:
        symbol = "RIH7@RTSX"
        state_key = _order_book_state_key_for_symbol(symbol)
        self.assertEqual(state_key, symbol)
        self.client._order_book_snapshot_required.add(state_key)

        delta = {
            "symbol": symbol,
            "rows": [
                {"price": 100.0, "buySize": 10.0},
                {"price": 101.0, "sellSize": 12.0},
            ],
        }
        ignored = self.client._extract_order_book_updates(self.envelope(self.now, delta))
        self.assertEqual(ignored, [])
        self.assertNotIn(symbol, self.client._order_book_state)
        self.assertIn(state_key, self.client._order_book_snapshot_required)

        snapshot = {
            "symbol": symbol, "is_data_snapshot": True,
            "bids": [{"price": 100.0, "buySize": 10.0}],
            "asks": [{"price": 101.0, "sellSize": 12.0}],
        }
        accepted = self.client._extract_order_book_updates(
            self.envelope(self.now + timedelta(seconds=1), snapshot)
        )
        self.assertEqual(len(accepted), 1)
        self.assertTrue(accepted[0]["book_valid"])
        self.assertNotIn(state_key, self.client._order_book_snapshot_required)
        self.assertIn(symbol, self.client._order_book_state)

    def test_out_of_order_resubscribe_resolves_exact_mic_subscription(self) -> None:
        subscriptions = {"RIH7@RTSX", "RIH7@OTHER", "SBER@MISX"}
        self.assertEqual(
            _find_order_book_subscription_for_state_key("RIH7@RTSX", subscriptions),
            "RIH7@RTSX",
        )
        self.assertEqual(
            _find_order_book_subscription_for_state_key("RIH7@OTHER", subscriptions),
            "RIH7@OTHER",
        )
        self.assertEqual(
            _find_order_book_subscription_for_state_key("SBER", subscriptions),
            "SBER@MISX",
        )
        self.assertIsNone(
            _find_order_book_subscription_for_state_key("RIH7", subscriptions)
        )

    def test_open_position_subscriptions_preserve_explicit_mic(self) -> None:
        self.assertEqual(
            _normalize_position_subscription_symbols(
                ["RIH7@RTSX", "RIH7@OTHER", "SBER", "SBER@MISX"]
            ),
            {"RIH7@RTSX", "RIH7@OTHER", "SBER@MISX"},
        )

    def test_position_rest_snapshot_is_limited_to_misx_equities(self) -> None:
        self.assertEqual(_position_rest_snapshot_ticker("SBER@MISX"), "SBER")
        self.assertIsNone(_position_rest_snapshot_ticker("RIH7@RTSX"))
        self.assertIsNone(_position_rest_snapshot_ticker("RIH7@OTHER"))
        self.assertIsNone(_position_rest_snapshot_ticker("RIH7"))

    def test_order_book_state_key_only_collapses_misx_alias(self) -> None:
        self.assertEqual(_order_book_state_key_for_symbol("SBER@MISX"), "SBER")
        self.assertEqual(_order_book_state_key_for_symbol("RIH7@RTSX"), "RIH7@RTSX")
        self.assertEqual(_order_book_state_key_for_symbol("RIH7@OTHER"), "RIH7@OTHER")

    def test_active_order_book_stream_does_not_resubscribe_for_unchanged_best_level(self) -> None:
        self.assertFalse(_should_resync_position_order_book(
            12.0, 11.0, 0.2, stale_after_sec=1.5, stream_idle_sec=3.0
        ))

    def test_idle_order_book_stream_resubscribes_when_bbo_is_stale(self) -> None:
        self.assertTrue(_should_resync_position_order_book(
            12.0, 11.0, 3.1, stale_after_sec=1.5, stream_idle_sec=3.0
        ))

    def test_fresh_bbo_does_not_resubscribe_even_if_stream_is_idle(self) -> None:
        self.assertFalse(_should_resync_position_order_book(
            0.4, 0.6, 10.0, stale_after_sec=1.5, stream_idle_sec=3.0
        ))

    def test_unrecognized_symbol_is_not_misclassified_as_out_of_order(self) -> None:
        malformed = {"symbol": "GAZP@MISX", "message": "unsupported payload"}
        updates = self.client._extract_order_book_updates(
            self.envelope(self.now, malformed)
        )

        self.assertEqual(updates, [])
        self.assertEqual(self.client._last_order_book_unrecognized_tickers, {"GAZP"})
        self.assertEqual(self.client._last_order_book_out_of_order_tickers, set())


if __name__ == "__main__":
    unittest.main()
