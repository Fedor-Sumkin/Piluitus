from __future__ import annotations

import unittest

from futures.volume_diagnostics import FuturesFeedVolumeDiagnostics


class FuturesFeedVolumeDiagnosticsTests(unittest.TestCase):
    def test_records_raw_book_and_trade_sizes_without_assigning_units(self):
        diagnostics = FuturesFeedVolumeDiagnostics(history_limit=2)
        diagnostics.record({
            "event_type": "ORDER_BOOK",
            "ticker": "SiH7@RTSX",
            "bid_levels": [[92000, 2], [91999, 5]],
            "ask_levels": [{"price": 92001, "size": 3}],
        })
        diagnostics.record({
            "event_type": "INSTRUMENT_TRADE",
            "ticker": "SiH7@RTSX",
            "size": "4",
        })
        result = diagnostics.diagnostics()
        book, trade = result["contracts_event_types"]
        self.assertEqual(book["symbol"], "SIH7@RTSX")
        self.assertEqual(book["quantity_count"], 3)
        self.assertEqual(book["min_raw_quantity"], "2")
        self.assertEqual(book["max_raw_quantity"], "5")
        self.assertEqual(book["samples"], ["5", "3"])
        self.assertEqual(book["unit"], "UNVERIFIED_RAW_PROVIDER_UNITS")
        self.assertEqual(trade["samples"], ["4"])
        self.assertFalse(result["feeds_into_research_or_paper"])
        self.assertEqual(
            result["timestamp_semantics"],
            "LOCAL_RECEIVE_TIME_UTC_NOT_EXCHANGE_EVENT_TIME",
        )
        self.assertTrue(book["first_received_at_utc"].endswith("Z"))
        self.assertTrue(book["last_received_at_utc"].endswith("Z"))
        self.assertTrue(trade["last_received_at_utc"].endswith("Z"))

    def test_sample_history_is_bounded_and_invalid_values_are_ignored(self):
        diagnostics = FuturesFeedVolumeDiagnostics(history_limit=2)
        for size in (1, 2, 3, "NaN", -1, None):
            diagnostics.record({
                "event_type": "INSTRUMENT_TRADE",
                "ticker": "RIH7@RTSX",
                "size": size,
            })
        row = diagnostics.diagnostics()["contracts_event_types"][0]
        self.assertEqual(row["event_count"], 6)
        self.assertEqual(row["quantity_count"], 3)
        self.assertEqual(row["samples"], ["2", "3"])
        self.assertEqual(row["events_without_quantity"], 3)

    def test_unknown_event_or_symbol_is_ignored(self):
        diagnostics = FuturesFeedVolumeDiagnostics()
        diagnostics.record({"event_type": "QUOTE", "ticker": "RIH7@RTSX", "size": 2})
        diagnostics.record({"event_type": "INSTRUMENT_TRADE", "size": 2})
        self.assertEqual(diagnostics.diagnostics()["contracts_event_types"], [])


if __name__ == "__main__":
    unittest.main()
