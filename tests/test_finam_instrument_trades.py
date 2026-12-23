from __future__ import annotations

import unittest
from finam_client import FinamBrokerClient


class FinamInstrumentTradesTests(unittest.TestCase):
    def test_extracts_public_trade_stream_and_decimal_objects(self):
        envelope = {
            "type": "DATA", "subscription_type": "INSTRUMENT_TRADES",
            "timestamp": "2026-11-10T12:00:00Z",
            "payload": {"symbol": "SBER@MISX", "trades": [{
                "trade_id": "exchange-123", "price": {"value": "100.25"},
                "size": {"value": "17"}, "side": "SIDE_BUY",
                "timestamp": "2026-11-10T12:00:00Z",
            }]},
            "_received_monotonic": 123.0,
        }
        trades = FinamBrokerClient._extract_instrument_trades(envelope)
        self.assertEqual(len(trades), 1)
        self.assertEqual(trades[0]["event_type"], "INSTRUMENT_TRADE")
        self.assertEqual(trades[0]["ticker"], "SBER")
        self.assertEqual(trades[0]["trade_id"], "exchange-123")
        self.assertEqual(trades[0]["price"], 100.25)
        self.assertEqual(trades[0]["size"], 17.0)
        self.assertEqual(trades[0]["side"], "SIDE_BUY")
        self.assertEqual(trades[0]["timestamp_source"], "TRADE_TIMESTAMP")
        self.assertEqual(trades[0]["timestamp"], "2026-11-10T12:00:00Z")
        self.assertEqual(trades[0]["received_monotonic"], 123.0)

    def test_supports_finams_camel_case_trade_payload(self):
        envelope = {
            "type": "DATA", "subscription_type": "INSTRUMENT_TRADES",
            "payload": {"symbol": "SBER@MISX", "instrumentTrades": [{
                "tradeId": "camel-1", "tradePrice": "101.5", "tradeSize": "8",
                "tradeSide": "SIDE_SELL",
            }]},
        }
        trades = FinamBrokerClient._extract_instrument_trades(envelope)
        self.assertEqual(len(trades), 1)
        self.assertEqual(trades[0]["trade_id"], "camel-1")
        self.assertEqual(trades[0]["price"], 101.5)
        self.assertEqual(trades[0]["size"], 8.0)
        self.assertEqual(trades[0]["side"], "SIDE_SELL")

    def test_timestamp_provenance_distinguishes_trade_and_envelope_fallbacks(self):
        trade_timestamp = FinamBrokerClient._extract_instrument_trades({
            "type": "DATA",
            "subscription_type": "INSTRUMENT_TRADES",
            "timestamp": "2026-12-23T08:00:00Z",
            "payload": {"symbol": "SIH7@RTSX", "trades": [{
                "tradeId": "trade-ts", "price": "100", "size": "1",
                "tradeTimestamp": "2026-12-23T07:59:59Z",
            }]},
        })[0]
        self.assertEqual(trade_timestamp["timestamp"], "2026-12-23T07:59:59Z")
        self.assertEqual(trade_timestamp["timestamp_source"], "TRADE_TIMESTAMP_CAMEL")

        envelope_fallback = FinamBrokerClient._extract_instrument_trades({
            "type": "DATA",
            "subscription_type": "INSTRUMENT_TRADES",
            "timestamp": "2026-12-23T08:00:00Z",
            "payload": {"symbol": "SIH7@RTSX", "trades": [{
                "tradeId": "envelope-ts", "price": "100", "size": "1",
            }]},
        })[0]
        self.assertEqual(envelope_fallback["timestamp"], "2026-12-23T08:00:00Z")
        self.assertEqual(envelope_fallback["timestamp_source"], "ENVELOPE_TIMESTAMP")

    def test_does_not_infer_mic_when_trade_symbol_is_unqualified(self):
        envelope = {
            "type": "DATA", "subscription_type": "INSTRUMENT_TRADES",
            "payload": {"symbol": "RIH7", "trades": [{
                "trade_id": "unqualified-1", "price": "100", "size": "2",
            }]},
        }
        trades = FinamBrokerClient._extract_instrument_trades(envelope)
        self.assertEqual(len(trades), 1)
        self.assertEqual(trades[0]["ticker"], "RIH7")
        self.assertEqual(trades[0]["symbol"], "RIH7")


    def test_zero_preferred_size_is_not_masked_by_quantity_or_volume(self):
        for row in (
            {"price": 100, "size": 0, "quantity": 5},
            {"price": 100, "size": "", "quantity": 5},
            {"price": 100, "size": 0, "volume": 5},
        ):
            envelope = {
                "type": "DATA", "subscription_type": "INSTRUMENT_TRADES",
                "payload": {"symbol": "RIH7@RTSX", "trades": [row]},
            }
            with self.subTest(row=row):
                self.assertEqual(
                    FinamBrokerClient._extract_instrument_trades(envelope), []
                )

    def test_quantity_fallback_is_used_only_when_size_is_null_or_absent(self):
        for row in (
            {"price": 100, "quantity": 5},
            {"price": 100, "size": None, "quantity": 5},
        ):
            envelope = {
                "type": "DATA", "subscription_type": "INSTRUMENT_TRADES",
                "payload": {"symbol": "RIH7@RTSX", "trades": [row]},
            }
            with self.subTest(row=row):
                trades = FinamBrokerClient._extract_instrument_trades(envelope)
                self.assertEqual(len(trades), 1)
                self.assertEqual(trades[0]["size"], 5.0)

    def test_rejects_invalid_trade_rows_without_fabricating_values(self):
        envelope = {"type": "DATA", "subscription_type": "INSTRUMENT_TRADES",
            "payload": {"symbol": "SBER@MISX", "trades": [
                {"trade_id": "bad-price", "price": 0, "size": 10},
                {"trade_id": "bad-size", "price": 100, "size": 0},
            ]}}
        self.assertEqual(FinamBrokerClient._extract_instrument_trades(envelope), [])


if __name__ == "__main__":
    unittest.main()

def test_normalizes_numeric_protobuf_side_and_integer_fallback_trade_id():
    envelope = {
        "type": "DATA", "subscription_type": "INSTRUMENT_TRADES",
        "payload": {"symbol": "RIH7@RTSX", "trades": [
            {"id": 12345, "price": "100", "size": "2", "side": 1},
            {"id": 12346, "price": "101", "size": "3", "side": 2},
            {"id": 12347, "price": "102", "size": "4", "side": 0},
        ]},
        "_received_monotonic": 50.0,
    }
    trades = FinamBrokerClient._extract_instrument_trades(envelope)
    assert [row["trade_id"] for row in trades] == ["12345", "12346", "12347"]
    assert [row["side"] for row in trades] == ["SIDE_BUY", "SIDE_SELL", None]
