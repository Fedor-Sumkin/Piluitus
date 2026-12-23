from __future__ import annotations

import unittest
from types import SimpleNamespace

from strategy.market_event_normalizer import normalize_quote_event


class QuoteEventNormalizerTests(unittest.TestCase):
    def test_normalizes_mapping_aliases_presence_and_ticker(self):
        metrics = {"source": "provider"}
        event = {
            "security_code": "sber@moex",
            "price": "250.5",
            "volume": "12",
            "bid": "250.4",
            "ask": "250.6",
            "bidSize": "30",
            "ask_size": "40",
            "day_volume": "1000",
            "metrics": metrics,
            "datetime": "2026-12-23T10:00:00",
            "received_monotonic": 123.5,
        }

        normalized = normalize_quote_event(event)

        self.assertEqual(normalized["ticker"], "SBER")
        self.assertEqual(normalized["price"], 250.5)
        self.assertEqual(normalized["volume"], 12.0)
        self.assertEqual(normalized["bid_size"], 30.0)
        self.assertEqual(normalized["ask_size"], 40.0)
        self.assertTrue(normalized["bid_present"])
        self.assertTrue(normalized["ask_present"])
        self.assertTrue(normalized["bid_size_present"])
        self.assertTrue(normalized["ask_size_present"])
        self.assertIs(normalized["supplied_metrics"], metrics)
        self.assertEqual(normalized["event_timestamp"], event["datetime"])
        self.assertEqual(normalized["received_monotonic"], 123.5)

    def test_explicit_absent_quote_sides_override_positive_values(self):
        normalized = normalize_quote_event({
            "ticker": "GAZP",
            "price": 100,
            "bid": 99,
            "ask": 101,
            "ask_size": 7,
            "bid_present": False,
            "ask_present": True,
            "bid_size": 5,
            "bid_size_present": False,
        })

        self.assertFalse(normalized["bid_present"])
        self.assertTrue(normalized["ask_present"])
        self.assertFalse(normalized["bid_size_present"])
        self.assertTrue(normalized["ask_size_present"])

    def test_normalizes_provider_object_and_timestamp_fallback(self):
        event = SimpleNamespace(
            ticker="lkoh@moex",
            price=7000,
            volume=2,
            bid=6999,
            ask=7001,
            bidSize=4,
            askSize=6,
            time="provider-time",
        )

        normalized = normalize_quote_event(event)

        self.assertEqual(normalized["ticker"], "LKOH")
        self.assertEqual(normalized["bid_size"], 4.0)
        self.assertEqual(normalized["ask_size"], 6.0)
        self.assertEqual(normalized["event_timestamp"], "provider-time")
        self.assertEqual(normalized["supplied_metrics"], {})

    def test_missing_fields_keep_existing_defaults(self):
        normalized = normalize_quote_event({})

        self.assertEqual(normalized["ticker"], "SBER")
        self.assertEqual(normalized["price"], 0.0)
        self.assertEqual(normalized["volume"], 0.0)
        self.assertFalse(normalized["bid_present"])
        self.assertFalse(normalized["ask_present"])
        self.assertIsNone(normalized["event_timestamp"])


if __name__ == "__main__":
    unittest.main()
