from __future__ import annotations

import unittest
import json
import sqlite3
from datetime import datetime, timedelta
import tempfile
from pathlib import Path

from futures.volume_diagnostics import FuturesFeedVolumeDiagnostics


class FuturesFeedVolumeDiagnosticsTests(unittest.TestCase):
    def test_records_raw_book_and_trade_sizes_without_assigning_units(self):
        diagnostics = FuturesFeedVolumeDiagnostics(history_limit=2)
        diagnostics.record({
            "event_type": "ORDER_BOOK",
            "ticker": "SiH7@RTSX", "received_at_utc": "2026-12-17T10:00:00.000Z",
            "timestamp": "2026-12-17T10:00:00.123Z",
            "sequence": 12345,
            "bid_levels": [[92000, 2], [91999, 5]],
            "ask_levels": [{"price": 92001, "size": 3}],
        })
        diagnostics.record({
            "event_type": "INSTRUMENT_TRADE",
            "ticker": "SiH7@RTSX",
            "received_at_utc": "2026-12-17T10:00:00.001Z",
            "timestamp": "2026-12-17T10:00:00.124Z",
            "sequence_number": 12346,
            "trade_id": "trade-001",
            "size": "4",
        })
        result = diagnostics.diagnostics()
        book, trade = result["contracts_event_types"]
        self.assertEqual(book["symbol"], "SIH7@RTSX")
        self.assertEqual(book["quantity_count"], 3)
        self.assertEqual(book["min_raw_quantity"], "2")
        self.assertEqual(book["max_raw_quantity"], "5")
        self.assertEqual(book["samples"], ["5", "3"])
        self.assertEqual([(x["side"], x["price"], x["level_index"]) for x in book["sample_details"]], [("BID", "91999", 1), ("ASK", "92001", 0)])
        self.assertTrue(all(x["received_at_utc"].endswith("Z") for x in book["sample_details"]))
        self.assertEqual(book["unit"], "UNVERIFIED_RAW_PROVIDER_UNITS")
        self.assertEqual(book["events_with_provider_timestamp"], 1)
        self.assertEqual(book["events_with_provider_sequence"], 1)
        self.assertEqual(book["sample_details"][-1]["provider_timestamp"], "2026-12-17T10:00:00.123Z")
        self.assertEqual(book["sample_details"][-1]["provider_timestamp_field"], "timestamp")
        self.assertEqual(book["sample_details"][-1]["provider_sequence"], "12345")
        self.assertEqual(trade["samples"], ["4"])
        self.assertEqual(trade["events_with_provider_timestamp"], 1)
        self.assertEqual(trade["events_with_provider_sequence"], 1)
        self.assertEqual(trade["events_with_trade_id"], 1)
        self.assertEqual(trade["sample_details"][0]["trade_id"], "trade-001")
        self.assertEqual(trade["sample_details"][0]["provider_sequence_field"], "sequence_number")
        self.assertFalse(result["feeds_into_research_or_paper"])
        self.assertEqual(
            result["timestamp_semantics"],
            "SOCKET_INGRESS_RECEIVE_TIME_UTC_NOT_PROCESSING_TIME_OR_EXCHANGE_EVENT_TIME",
        )
        self.assertTrue(book["first_received_at_utc"].endswith("Z"))
        self.assertTrue(book["last_received_at_utc"].endswith("Z"))
        self.assertTrue(trade["last_received_at_utc"].endswith("Z"))

    def test_sample_history_is_bounded_and_invalid_values_are_ignored(self):
        diagnostics = FuturesFeedVolumeDiagnostics(history_limit=2)
        for size in (1, 2, 3, "NaN", -1, None):
            diagnostics.record({
                "event_type": "INSTRUMENT_TRADE",
                "ticker": "RIH7@RTSX", "received_at_utc": "2026-12-17T10:00:00.000Z",
                "size": size,
            })
        row = diagnostics.diagnostics()["contracts_event_types"][0]
        self.assertEqual(row["event_count"], 6)
        self.assertEqual(row["quantity_count"], 3)
        self.assertEqual(row["samples"], ["2", "3"])
        self.assertEqual(row["events_without_quantity"], 3)

    def test_persists_observations_across_restart_and_bounds_contract_rows(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "nested" / "volume.sqlite3")
            first = FuturesFeedVolumeDiagnostics(storage_path=path, history_limit=2)
            self.addCleanup(first.close)
            first.record({"event_type": "INSTRUMENT_TRADE", "ticker": "RIH7@RTSX", "received_at_utc": "2026-12-17T10:00:00.000Z", "size": "7"})
            first.close()
            second = FuturesFeedVolumeDiagnostics(storage_path=path, history_limit=2)
            self.addCleanup(second.close)
            row = second.diagnostics()["contracts_event_types"][0]
            self.assertEqual(row["symbol"], "RIH7@RTSX")
            self.assertEqual(row["samples"], ["7"])
            self.assertEqual(row["sample_details"][0]["quantity"], "7")
            self.assertEqual(row["event_count"], 1)
            self.assertEqual(second.diagnostics()["storage"]["status"], "OK")
            second.record({"event_type": "INSTRUMENT_TRADE", "ticker": "RIH7@RTSX", "received_at_utc": "2026-12-17T10:00:00.000Z", "size": "8"})
            restored = second.diagnostics()["contracts_event_types"][0]
            self.assertEqual(restored["min_raw_quantity"], "7")
            self.assertEqual(restored["max_raw_quantity"], "8")
            second.record({"event_type": "INSTRUMENT_TRADE", "ticker": "SIH7@RTSX", "size": "2"})
            second.record({"event_type": "ORDER_BOOK", "ticker": "NGH7@RTSX", "bid_levels": [[1, 3]]})
            second.close()
            bounded = FuturesFeedVolumeDiagnostics(storage_path=path, max_contract_event_rows=1)
            self.addCleanup(bounded.close)
            self.assertLessEqual(len(bounded.diagnostics()["contracts_event_types"]), 1)
            bounded.close()
            self.assertEqual(bounded.diagnostics()["storage"]["status"], "CLOSED")

    def test_reconciliation_requires_both_feeds_and_never_assigns_units(self):
        diagnostics = FuturesFeedVolumeDiagnostics(history_limit=10)
        diagnostics.record({
            "event_type": "ORDER_BOOK", "ticker": "RIH7@RTSX", "received_at_utc": "2026-12-17T10:00:00.000Z",
            "bid_levels": [[100, 2]], "ask_levels": [[101, 3]],
        })
        result = diagnostics.diagnostics()
        report = result["reconciliation"][0]
        self.assertEqual(report["status"], "WAITING_FOR_BOTH_FEEDS")
        self.assertEqual(report["missing_feeds"], ["INSTRUMENT_TRADES"])
        self.assertEqual(report["unit_assignment"], "UNVERIFIED")
        self.assertFalse(report["automatic_unit_inference"])

    def test_reconciliation_combines_singular_and_plural_trade_event_aliases(self):
        diagnostics = FuturesFeedVolumeDiagnostics(history_limit=10)
        for size in (1, 2, 3, 4, 5):
            diagnostics.record({
                "event_type": "ORDER_BOOK", "ticker": "RIH7@RTSX", "received_at_utc": "2026-12-17T10:00:00.000Z",
                "bid_levels": [[100, size]],
            })
        for event_type, sizes in (
            ("INSTRUMENT_TRADE", (1, 2)),
            ("INSTRUMENT_TRADES", (3, 4, 5)),
        ):
            for size in sizes:
                diagnostics.record({
                    "event_type": event_type, "ticker": "RIH7@RTSX", "received_at_utc": "2026-12-17T10:00:00.000Z",
                    "size": size,
                })

        result = diagnostics.diagnostics()
        report = result["reconciliation"][0]
        self.assertEqual(report["status"], "MANUAL_REVIEW_AVAILABLE")
        self.assertEqual(report["trade_quantity_count"], 5)
        self.assertEqual(
            [sample["quantity"] for sample in report["trade_samples"]],
            ["1", "2", "3", "4", "5"],
        )
        self.assertEqual(report["unit_assignment"], "UNVERIFIED")
        self.assertFalse(report["automatic_unit_inference"])

    def test_reconciliation_exposes_review_only_after_minimum_samples(self):
        diagnostics = FuturesFeedVolumeDiagnostics(history_limit=10)
        for size in (1, 2, 3, 4, 5):
            diagnostics.record({
                "event_type": "ORDER_BOOK", "ticker": "RIH7@RTSX", "received_at_utc": "2026-12-17T10:00:00.000Z",
                "bid_levels": [[100, size]],
            })
            diagnostics.record({
                "event_type": "INSTRUMENT_TRADE", "ticker": "RIH7@RTSX", "received_at_utc": "2026-12-17T10:00:00.000Z",
                "size": size,
            })
        report = diagnostics.diagnostics()["reconciliation"][0]
        self.assertEqual(report["status"], "MANUAL_REVIEW_AVAILABLE")
        self.assertEqual(report["book_quantity_count"], 5)
        self.assertEqual(report["trade_quantity_count"], 5)
        self.assertEqual(report["unit_assignment"], "UNVERIFIED")
        self.assertEqual(report["blockers"], ["MANUAL_CONTROLLED_RECONCILIATION_REQUIRED"])
        self.assertEqual(report["capture_alignment"]["status"], "ALIGNED")
        self.assertLessEqual(report["capture_alignment"]["nearest_observation_gap_seconds"], 5)

    def test_reconciliation_blocks_non_aligned_feed_observations(self):
        diagnostics = FuturesFeedVolumeDiagnostics(history_limit=10)
        for size in (1, 2, 3, 4, 5):
            diagnostics.record({"event_type": "ORDER_BOOK", "ticker": "RIH7@RTSX", "received_at_utc": "2026-12-17T10:00:00.000Z", "bid_levels": [[100, size]]})
        for size in (1, 2, 3, 4, 5):
            diagnostics.record({"event_type": "INSTRUMENT_TRADE", "ticker": "RIH7@RTSX", "received_at_utc": "2026-12-17T10:00:00.000Z", "size": size})
        with diagnostics._lock:
            row = diagnostics._rows[("RIH7@RTSX", "INSTRUMENT_TRADE")]
            for item in row["sample_details"]:
                item["received_at_utc"] = "2026-12-09T20:00:00.000Z"
        report = diagnostics.diagnostics()["reconciliation"][0]
        self.assertEqual(report["status"], "CAPTURE_WINDOWS_NOT_ALIGNED")
        self.assertEqual(report["capture_alignment"]["status"], "NOT_ALIGNED")
        self.assertEqual(report["blockers"], ["FEED_OBSERVATIONS_MUST_BE_WITHIN_5_SECONDS"])
        self.assertEqual(report["unit_assignment"], "UNVERIFIED")
        self.assertFalse(report["automatic_unit_inference"])

    def test_unknown_event_or_symbol_is_ignored(self):
        diagnostics = FuturesFeedVolumeDiagnostics()
        diagnostics.record({"event_type": "QUOTE", "ticker": "RIH7@RTSX", "received_at_utc": "2026-12-17T10:00:00.000Z", "size": 2})
        diagnostics.record({"event_type": "INSTRUMENT_TRADE", "size": 2})
        self.assertEqual(diagnostics.diagnostics()["contracts_event_types"], [])


    def test_reconciliation_blocks_overly_wide_capture_windows_even_when_samples_overlap(self):
        diagnostics = FuturesFeedVolumeDiagnostics(history_limit=10)
        for size in (1, 2, 3, 4, 5):
            diagnostics.record({"event_type": "ORDER_BOOK", "ticker": "RIH7@RTSX", "received_at_utc": "2026-12-17T10:00:00.000Z", "bid_levels": [[100, size]]})
            diagnostics.record({"event_type": "INSTRUMENT_TRADE", "ticker": "RIH7@RTSX", "received_at_utc": "2026-12-17T10:00:00.000Z", "size": size})
        with diagnostics._lock:
            book = diagnostics._rows[("RIH7@RTSX", "ORDER_BOOK")]
            trade = diagnostics._rows[("RIH7@RTSX", "INSTRUMENT_TRADE")]
            base = datetime.fromisoformat("2026-12-09T20:00:00+00:00")
            for index, item in enumerate(book["sample_details"]):
                item["received_at_utc"] = (base + timedelta(seconds=index * 20)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
            for index, item in enumerate(trade["sample_details"]):
                item["received_at_utc"] = (base + timedelta(seconds=index * 20)).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        report = diagnostics.diagnostics()["reconciliation"][0]
        self.assertEqual(report["status"], "CAPTURE_WINDOW_TOO_WIDE")
        self.assertEqual(report["capture_alignment"]["status"], "WINDOW_TOO_WIDE")
        self.assertEqual(report["capture_alignment"]["capture_window_gap_seconds"], 0.0)
        self.assertEqual(report["capture_alignment"]["combined_capture_window_seconds"], 60.0)
        self.assertEqual(report["capture_alignment"]["candidate_combined_capture_window_seconds"], 80.0)
        self.assertEqual(report["blockers"], ["CAPTURE_WINDOW_MUST_NOT_EXCEED_60_SECONDS"])
        self.assertEqual(report["unit_assignment"], "UNVERIFIED")
        self.assertFalse(report["automatic_unit_inference"])

    def test_reconciliation_blocks_samples_without_socket_ingress_timestamps(self):
        diagnostics = FuturesFeedVolumeDiagnostics(history_limit=10)
        for size in (1, 2, 3, 4, 5):
            diagnostics.record({
                "event_type": "ORDER_BOOK", "ticker": "RIH7@RTSX",
                "bid_levels": [[100, size]], "received_at_utc": "2026-12-17T10:00:00.000Z",
            })
            diagnostics.record({
                "event_type": "INSTRUMENT_TRADE", "ticker": "RIH7@RTSX",
                "size": size,
            })
        report = diagnostics.diagnostics()["reconciliation"][0]
        self.assertEqual(report["status"], "MISSING_SOCKET_INGRESS_TIMESTAMP")
        self.assertEqual(
            report["blockers"],
            ["SOCKET_INGRESS_TIMESTAMP_REQUIRED_FOR_EVERY_QUANTITY_SAMPLE"],
        )
        self.assertIsNone(report["trade_samples"][0]["received_at_utc"])
        self.assertIsNotNone(report["trade_samples"][0]["processing_at_utc"])
        self.assertEqual(report["trade_quantity_count"], 5)
        self.assertEqual(report["book_quantity_samples_with_ingress_timestamp"], 5)
        self.assertEqual(report["book_quantity_samples_without_ingress_timestamp"], 0)
        self.assertEqual(report["trade_quantity_samples_with_ingress_timestamp"], 0)
        self.assertEqual(report["trade_quantity_samples_without_ingress_timestamp"], 5)


    def test_sqlite_write_failures_are_reported_and_recover_after_successful_write(self):
        class FailingConnection:
            def execute(self, *_args, **_kwargs):
                raise sqlite3.OperationalError("disk is full")

            def close(self):
                return None

        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "volume.sqlite3")
            diagnostics = FuturesFeedVolumeDiagnostics(storage_path=path)
            try:
                event = {
                    "event_type": "INSTRUMENT_TRADE",
                    "ticker": "RIH7@RTSX",
                    "received_at_utc": "2026-12-17T10:00:00.000Z",
                    "size": "1",
                }
                diagnostics.record(event)
                database = diagnostics._db
                diagnostics._db = FailingConnection()
                try:
                    diagnostics.record({**event, "size": "2"})
                finally:
                    diagnostics._db = database

                failed_storage = diagnostics.diagnostics()["storage"]
                self.assertEqual(failed_storage["status"], "ERROR")
                self.assertEqual(failed_storage["error"], "OperationalError")

                # A later successful commit clears the transient storage error.
                diagnostics.record({**event, "size": "3"})
                recovered_storage = diagnostics.diagnostics()["storage"]
                self.assertEqual(recovered_storage["status"], "OK")
                self.assertIsNone(recovered_storage["error"])
            finally:
                diagnostics.close()


    def test_legacy_persisted_processing_times_are_not_promoted_to_ingress_times(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = str(Path(tmp) / "legacy.sqlite3")
            legacy_row = {
                "symbol": "RIH7@RTSX",
                "event_type": "INSTRUMENT_TRADE",
                "unit": "UNVERIFIED_RAW_PROVIDER_UNITS",
                "event_count": 1,
                "quantity_count": 1,
                "min_raw_quantity": "2",
                "max_raw_quantity": "2",
                "samples": ["2"],
                "sample_details": [{
                    "quantity": "2",
                    "received_at_utc": "2026-12-17T10:00:00.000Z",
                }],
                "events_without_quantity": 0,
                "events_with_provider_timestamp": 0,
                "events_with_provider_sequence": 0,
                "events_with_trade_id": 0,
                "first_received_at_utc": "2026-12-17T10:00:00.000Z",
                "last_received_at_utc": "2026-12-17T10:00:00.000Z",
            }
            db = sqlite3.connect(path)
            try:
                with db:
                    db.execute(
                        "CREATE TABLE volume_diagnostics (symbol TEXT NOT NULL, event_type TEXT NOT NULL, payload TEXT NOT NULL, updated_at TEXT NOT NULL, PRIMARY KEY(symbol,event_type))"
                    )
                    db.execute(
                        "INSERT INTO volume_diagnostics VALUES(?,?,?,?)",
                        ("RIH7@RTSX", "INSTRUMENT_TRADE", json.dumps(legacy_row), "2026-12-17T10:00:00.000Z"),
                    )
            finally:
                # sqlite3.Connection's context manager commits/rolls back but does
                # not close the handle (which prevents TemporaryDirectory cleanup
                # on Windows).
                db.close()

            diagnostics = FuturesFeedVolumeDiagnostics(storage_path=path)
            try:
                row = diagnostics.diagnostics()["contracts_event_types"][0]
                self.assertIsNone(row["first_received_at_utc"])
                self.assertEqual(row["quantity_samples_without_ingress_timestamp"], 1)
                self.assertIsNone(row["sample_details"][0]["received_at_utc"])
                self.assertEqual(
                    row["sample_details"][0]["processing_at_utc"],
                    "2026-12-17T10:00:00.000Z",
                )
            finally:
                diagnostics.close()

            # Migration must be durable in SQLite, not only in the in-memory API view.
            db = sqlite3.connect(path)
            try:
                payload = db.execute(
                    "SELECT payload FROM volume_diagnostics WHERE symbol=? AND event_type=?",
                    ("RIH7@RTSX", "INSTRUMENT_TRADE"),
                ).fetchone()[0]
            finally:
                db.close()
            migrated_payload = json.loads(payload)
            self.assertIn("quantity_samples_with_ingress_timestamp", migrated_payload)
            self.assertEqual(migrated_payload["quantity_samples_with_ingress_timestamp"], 0)
            self.assertEqual(migrated_payload["events_with_ingress_timestamp"], 0)
            self.assertIsNone(migrated_payload["sample_details"][0]["received_at_utc"])
            self.assertEqual(
                migrated_payload["sample_details"][0]["processing_at_utc"],
                "2026-12-17T10:00:00.000Z",
            )

            reopened = FuturesFeedVolumeDiagnostics(storage_path=path)
            try:
                reopened_row = reopened.diagnostics()["contracts_event_types"][0]
                self.assertIsNone(reopened_row["sample_details"][0]["received_at_utc"])
                self.assertEqual(
                    reopened_row["sample_details"][0]["processing_at_utc"],
                    "2026-12-17T10:00:00.000Z",
                )
                self.assertEqual(reopened.diagnostics()["storage"]["status"], "OK")
            finally:
                reopened.close()



    def test_reconciliation_uses_new_timestamped_samples_after_legacy_missing_ingress(self):
        diagnostics = FuturesFeedVolumeDiagnostics(history_limit=5)
        for size in (1, 2, 3, 4, 5):
            diagnostics.record({
                "event_type": "ORDER_BOOK", "ticker": "RIH7@RTSX",
                "bid_levels": [[100, size]],
            })
            diagnostics.record({
                "event_type": "INSTRUMENT_TRADE", "ticker": "RIH7@RTSX",
                "size": size,
            })
        initial = diagnostics.diagnostics()["reconciliation"][0]
        self.assertEqual(initial["status"], "MISSING_SOCKET_INGRESS_TIMESTAMP")
        self.assertEqual(initial["book_quantity_samples_without_ingress_timestamp"], 5)
        self.assertEqual(initial["trade_quantity_samples_without_ingress_timestamp"], 5)

        for index, size in enumerate((6, 7, 8, 9, 10)):
            received_at = f"2026-12-17T10:00:00.{index:03d}Z"
            diagnostics.record({
                "event_type": "ORDER_BOOK", "ticker": "RIH7@RTSX",
                "received_at_utc": received_at,
                "bid_levels": [[100, size]],
            })
            diagnostics.record({
                "event_type": "INSTRUMENT_TRADE", "ticker": "RIH7@RTSX",
                "received_at_utc": received_at,
                "size": size,
            })

        report = diagnostics.diagnostics()["reconciliation"][0]
        self.assertEqual(report["status"], "MANUAL_REVIEW_AVAILABLE")
        self.assertEqual(report["book_quantity_count"], 5)
        self.assertEqual(report["trade_quantity_count"], 5)
        self.assertEqual(report["book_quantity_count_total"], 10)
        self.assertEqual(report["trade_quantity_count_total"], 10)
        self.assertEqual(report["book_quantity_samples_without_ingress_timestamp"], 0)
        self.assertEqual(report["trade_quantity_samples_without_ingress_timestamp"], 0)
        self.assertEqual(report["book_raw_range"], {"min": "6", "max": "10"})
        self.assertEqual(report["trade_raw_range"], {"min": "6", "max": "10"})
        self.assertEqual(report["unit_assignment"], "UNVERIFIED")
        self.assertFalse(report["automatic_unit_inference"])

    def test_reconciliation_still_rejects_capture_window_over_60_seconds(self):
        diagnostics = FuturesFeedVolumeDiagnostics(history_limit=10)
        timestamps = (
            "2026-12-17T10:00:00.000Z",
            "2026-12-17T10:00:20.000Z",
            "2026-12-17T10:00:40.000Z",
            "2026-12-17T10:01:00.000Z",
            "2026-12-17T10:01:20.000Z",
        )
        for size, received_at in zip((1, 2, 3, 4, 5), timestamps):
            diagnostics.record({
                "event_type": "ORDER_BOOK", "ticker": "RIH7@RTSX",
                "received_at_utc": received_at,
                "bid_levels": [[100, size]],
            })
            diagnostics.record({
                "event_type": "INSTRUMENT_TRADE", "ticker": "RIH7@RTSX",
                "received_at_utc": received_at,
                "size": size,
            })
        report = diagnostics.diagnostics()["reconciliation"][0]
        self.assertEqual(report["status"], "CAPTURE_WINDOW_TOO_WIDE")
        self.assertEqual(report["book_quantity_count"], 4)
        self.assertEqual(report["trade_quantity_count"], 4)
        self.assertEqual(report["book_quantity_candidate_count"], 5)
        self.assertEqual(report["trade_quantity_candidate_count"], 5)
        self.assertEqual(report["capture_alignment"]["combined_capture_window_seconds"], 60.0)
        self.assertEqual(report["capture_alignment"]["candidate_combined_capture_window_seconds"], 80.0)


    def test_reconciliation_selects_newest_common_samples_inside_60_second_window(self):
        diagnostics = FuturesFeedVolumeDiagnostics(history_limit=20)
        start = datetime.fromisoformat("2026-12-17T10:00:00+00:00")
        for index in range(20):
            book_time = start + timedelta(seconds=index * 4.4)
            trade_time = book_time + timedelta(milliseconds=83)
            diagnostics.record({
                "event_type": "ORDER_BOOK", "ticker": "CRH7@RTSX",
                "received_at_utc": book_time.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
                "bid_levels": [[100, index + 1]],
            })
            diagnostics.record({
                "event_type": "INSTRUMENT_TRADE", "ticker": "CRH7@RTSX",
                "received_at_utc": trade_time.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
                "size": index + 1,
            })

        snapshot = diagnostics.diagnostics()
        report = snapshot["reconciliation"][0]
        self.assertEqual(report["status"], "MANUAL_REVIEW_AVAILABLE")
        self.assertEqual(report["book_quantity_candidate_count"], 20)
        self.assertEqual(report["trade_quantity_candidate_count"], 20)
        self.assertGreaterEqual(report["book_quantity_count"], 5)
        self.assertGreaterEqual(report["trade_quantity_count"], 5)
        self.assertEqual(report["book_raw_range"], {"min": "7", "max": "20"})
        self.assertEqual(report["trade_raw_range"], {"min": "7", "max": "20"})
        self.assertGreater(report["capture_alignment"]["candidate_combined_capture_window_seconds"], 60.0)
        self.assertLessEqual(report["capture_alignment"]["combined_capture_window_seconds"], 60.0)
        self.assertEqual(report["unit_assignment"], "UNVERIFIED")
        self.assertFalse(report["automatic_unit_inference"])
        self.assertFalse(snapshot["feeds_into_research_or_paper"])


if __name__ == "__main__":
    unittest.main()
