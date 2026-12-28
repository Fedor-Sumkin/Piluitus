from __future__ import annotations

import asyncio
import unittest
from unittest.mock import AsyncMock

from strategy.shadow_persistence import ShadowOutcomeArchive
from strategy.shadow_outcomes import ShadowForwardTracker


def label(candidate_id: str, horizon: int = 60) -> dict:
    return {
        "candidate_id": candidate_id,
        "ticker": "SBER",
        "side": "BUY",
        "horizon_sec": horizon,
        "shadow_eligible": True,
        "result": "OK",
    }


class FakeTracker:
    def __init__(self) -> None:
        self.pending = 3
        self.validated: list[dict] | None = None
        self.restored: list[dict] | None = None
        self.newest_first: bool | None = None

    def clear(self) -> int:
        discarded = self.pending
        self.pending = 0
        return discarded

    @staticmethod
    def validated_completed_labels(rows):
        # Keep the fake aligned with the production tracker's canonical
        # persisted-label contract instead of implementing a weaker test-only
        # approximation.
        return ShadowForwardTracker.validated_completed_labels(rows)

    def restore_completed_labels(self, rows, *, newest_first=False):
        self.restored = list(rows)
        self.newest_first = newest_first
        return len(rows)


class ShadowOutcomeArchiveTests(unittest.IsolatedAsyncioTestCase):
    def make_archive(self, storage=None, tracker=None, capacity=3):
        storage = storage or type("Storage", (), {})()
        storage.push_many_to_list = AsyncMock()
        storage.get_list = AsyncMock(return_value=[])
        storage.set_json = AsyncMock()
        storage.get_json = AsyncMock(return_value={})
        tracker = tracker or FakeTracker()
        return ShadowOutcomeArchive(
            storage, tracker, storage_key="shadow:outcomes",
            capacity=capacity,
        ), storage, tracker

    async def test_persist_commits_before_bounded_mirror_update(self):
        archive, storage, _ = self.make_archive(capacity=2)
        rows = [label("a"), label("b"), label("c")]
        saved = await archive.persist(rows, session_id="paper-7", source="tick")
        self.assertEqual(saved, 3)
        storage.push_many_to_list.assert_awaited_once_with(
            "shadow:outcomes",
            [{**row, "paper_session_id": "paper-7"} for row in rows],
            max_len=2,
        )
        self.assertEqual([row["candidate_id"] for row in archive.labels], ["b", "c"])
        self.assertEqual(rows[0].get("paper_session_id"), None)

    async def test_failed_execution_metadata_prune_keeps_durable_mirror_for_retry(self):
        archive, storage, _ = self.make_archive(capacity=1)
        archive.labels[:] = [label("old")]
        archive.execution_updates = {
            "old": {"verdict_id": "verdict-old", "execution_status": "OPENED"},
        }
        storage.set_json.side_effect = OSError("metadata store unavailable")

        saved = await archive.persist(
            [label("new")], session_id="paper-12", source="tick",
        )

        self.assertEqual(saved, 1)
        self.assertEqual([row["candidate_id"] for row in archive.labels], ["new"])
        self.assertEqual(
            archive.execution_updates,
            {"old": {"verdict_id": "verdict-old", "execution_status": "OPENED"}},
        )
        storage.set_json.assert_awaited_once_with(
            "shadow:outcomes:execution_updates", {},
        )

    async def test_failed_persist_does_not_publish_uncommitted_labels(self):
        archive, storage, _ = self.make_archive()
        storage.push_many_to_list.side_effect = OSError("disk unavailable")
        saved = await archive.persist([label("a")], session_id="paper-1", source="tick")
        self.assertEqual(saved, 0)
        self.assertEqual(archive.labels, [])

    async def test_restore_uses_canonical_validation_and_newest_first_tracker_order(self):
        archive, storage, tracker = self.make_archive(capacity=4)
        storage.get_list.return_value = [
            label("new"), label("old"), label("new"), label("bad", 0), None,
        ]
        result = await archive.restore(mode="PAPER", active_session="paper-2")
        self.assertEqual(result, {"loaded": 5, "restored": 2, "pending_discarded": 3})
        self.assertEqual([row["candidate_id"] for row in archive.labels], ["old", "new"])
        self.assertEqual([row["candidate_id"] for row in tracker.restored], ["new", "old"])
        self.assertTrue(tracker.newest_first)
        storage.get_list.assert_awaited_once_with(
            "shadow:outcomes", start=0, stop=3,
        )

    async def test_restore_prunes_orphaned_execution_metadata_from_durable_storage(self):
        archive, storage, _ = self.make_archive()
        storage.get_list.return_value = [
            {**label("retained"), "signal_verdict_id": "verdict-1", "signal_execution_status": "NOT_REQUESTED"},
        ]
        storage.get_json.return_value = {
            "retained": {"verdict_id": "verdict-1", "execution_status": "OPENED"},
            "orphan": {"verdict_id": "verdict-orphan", "execution_status": "FAILED"},
            "malformed": {"verdict_id": "verdict-bad", "execution_status": "UNKNOWN"},
        }

        result = await archive.restore(mode="PAPER", active_session="paper-13")

        self.assertEqual(result["restored"], 1)
        self.assertEqual(
            archive.execution_updates,
            {"retained": {"verdict_id": "verdict-1", "execution_status": "OPENED"}},
        )
        storage.set_json.assert_awaited_once_with(
            "shadow:outcomes:execution_updates",
            {"retained": {"verdict_id": "verdict-1", "execution_status": "OPENED"}},
        )

    async def test_restore_prune_write_failure_keeps_validated_snapshot(self):
        archive, storage, _ = self.make_archive()
        storage.get_list.return_value = [label("retained")]
        storage.get_json.return_value = {
            "orphan": {"verdict_id": "verdict-orphan", "execution_status": "FAILED"},
        }
        storage.set_json.side_effect = OSError("metadata store unavailable")

        result = await archive.restore(mode="PAPER", active_session="paper-14")

        self.assertEqual(result["restored"], 1)
        self.assertEqual(archive.execution_updates, {})
        storage.set_json.assert_awaited_once_with(
            "shadow:outcomes:execution_updates", {},
        )

    async def test_restore_storage_failure_preserves_live_state(self):
        archive, storage, tracker = self.make_archive()
        archive.labels.append(label("stale"))
        tracker.restored = [label("previous")]
        storage.get_list.side_effect = OSError("journal unavailable")
        result = await archive.restore(mode="PAPER", active_session="paper-3")
        self.assertEqual(result, {"loaded": 0, "restored": 0, "pending_discarded": 0})
        self.assertEqual([row["candidate_id"] for row in archive.labels], ["stale"])
        self.assertEqual(tracker.pending, 3)
        self.assertEqual(tracker.restored, [label("previous")])


    async def test_strict_restore_propagates_storage_failure(self):
        archive, storage, tracker = self.make_archive()
        archive.labels.append(label("stale"))
        storage.get_list.side_effect = OSError("journal unavailable")

        with self.assertRaisesRegex(RuntimeError, "Shadow archive restore failed"):
            await archive.restore(
                mode="PAPER", active_session="paper-strict", strict=True,
            )

        self.assertEqual([row["candidate_id"] for row in archive.labels], ["stale"])
        self.assertEqual(tracker.pending, 3)

    async def test_restore_replay_failure_does_not_publish_staged_state(self):
        class FailingTracker(FakeTracker):
            def restore_completed_labels(self, rows, *, newest_first=False):
                super().restore_completed_labels(rows, newest_first=newest_first)
                raise RuntimeError("replay failed")

        archive, storage, tracker = self.make_archive(tracker=FailingTracker())
        archive.labels.append(label("existing"))
        storage.get_list.return_value = [label("incoming")]
        result = await archive.restore(mode="PAPER", active_session="paper-4")
        self.assertEqual(result, {"loaded": 0, "restored": 0, "pending_discarded": 0})
        self.assertEqual([row["candidate_id"] for row in archive.labels], ["existing"])
        self.assertEqual(tracker.pending, 3)
        self.assertIsNone(tracker.restored)



    async def test_persist_canonically_validates_and_deduplicates_before_storage(self):
        archive, storage, _ = self.make_archive(capacity=3)
        valid = label("valid")
        invalid_result = {**label("bad-result"), "result": "UNKNOWN"}
        invalid_horizon = label("bad-horizon", 0)
        duplicate = {**valid, "pnl_pct": 999}
        saved = await archive.persist(
            [valid, invalid_result, invalid_horizon, duplicate],
            session_id="paper-9",
            source="tick",
        )
        self.assertEqual(saved, 1)
        storage.push_many_to_list.assert_awaited_once_with(
            "shadow:outcomes",
            [{**valid, "paper_session_id": "paper-9"}],
            max_len=3,
        )
        self.assertEqual(len(archive.labels), 1)
        self.assertEqual(archive.labels[0]["candidate_id"], "valid")
        self.assertNotIn("pnl_pct", archive.labels[0])

    async def test_persist_all_invalid_batch_does_not_touch_storage_or_mirror(self):
        archive, storage, _ = self.make_archive()
        saved = await archive.persist(
            [{**label("bad"), "shadow_eligible": "yes"}],
            session_id="paper-10",
            source="tick",
        )
        self.assertEqual(saved, 0)
        storage.push_many_to_list.assert_not_awaited()
        self.assertEqual(archive.labels, [])

    async def test_persist_replaces_non_finite_nested_values_with_null(self):
        archive, storage, _ = self.make_archive()
        row = label("non-finite")
        row["net_executable_return_pct"] = float("nan")
        row["nested"] = {"positive_infinity": float("inf"), "values": [1.0, float("-inf")]}
        saved = await archive.persist([row], session_id="paper-nan", source="tick")
        self.assertEqual(saved, 1)
        persisted = storage.push_many_to_list.await_args.args[1][0]
        self.assertIsNone(persisted["net_executable_return_pct"])
        self.assertIsNone(persisted["nested"]["positive_infinity"])
        self.assertEqual(persisted["nested"]["values"], [1.0, None])
        self.assertIsNone(archive.labels[0]["net_executable_return_pct"])

    async def test_late_execution_update_persists_and_updates_all_completed_horizons(self):
        archive, storage, _ = self.make_archive()
        first = {**label("candidate-1", 60), "signal_verdict_id": "verdict-1", "signal_execution_status": "NOT_REQUESTED"}
        second = {**label("candidate-1", 180), "signal_verdict_id": "verdict-1", "signal_execution_status": "NOT_REQUESTED"}
        archive.labels[:] = [first, second]
        updated = await archive.update_execution_result("candidate-1", expected_verdict_id="verdict-1", execution_status="OPENED")
        self.assertTrue(updated)
        self.assertEqual(first["signal_execution_status"], "OPENED")
        self.assertEqual(second["signal_execution_status"], "OPENED")
        storage.set_json.assert_awaited_once_with("shadow:outcomes:execution_updates", {"candidate-1": {"verdict_id": "verdict-1", "execution_status": "OPENED"}})

    async def test_late_execution_update_rejects_identity_conflict_and_stale_transition(self):
        archive, storage, _ = self.make_archive()
        row = {**label("candidate-1"), "signal_verdict_id": "verdict-1", "signal_execution_status": "OPENED"}
        archive.labels.append(row)
        self.assertFalse(await archive.update_execution_result("candidate-1", expected_verdict_id="other-verdict", execution_status="FAILED"))
        self.assertFalse(await archive.update_execution_result("candidate-1", expected_verdict_id="verdict-1", execution_status="PENDING"))
        storage.set_json.assert_not_awaited()
        self.assertEqual(row["signal_execution_status"], "OPENED")

    async def test_restore_reapplies_late_execution_metadata_by_candidate_and_verdict_identity(self):
        archive, storage, tracker = self.make_archive()
        stored = {**label("candidate-1"), "signal_verdict_id": "verdict-1", "signal_execution_status": "NOT_REQUESTED"}
        storage.get_list.return_value = [stored]
        storage.get_json.return_value = {"candidate-1": {"verdict_id": "verdict-1", "execution_status": "OPENED"}, "candidate-2": {"verdict_id": "wrong", "execution_status": "FAILED"}}
        result = await archive.restore(mode="PAPER", active_session="paper-11")
        self.assertEqual(result["restored"], 1)
        self.assertEqual(archive.labels[0]["signal_execution_status"], "OPENED")
        self.assertEqual(tracker.restored[0]["signal_execution_status"], "OPENED")
        self.assertEqual(set(archive.execution_updates), {"candidate-1"})



    async def test_restore_rebuilds_signal_attribution_quality_from_durable_labels(self):
        tracker = ShadowForwardTracker(horizons_seconds=(60,))
        archive, storage, _ = self.make_archive(tracker=tracker, capacity=4)
        linked = {
            **label("linked"),
            "signal_linked": True,
            "signal_attribution_state": "LINKED",
            "signal_verdict_id": "verdict-linked",
            "signal_candidate_decision": "BUY",
            "signal_decision": "BUY",
            "signal_status": "APPROVED",
            "signal_execution_status": "OPENED",
        }
        pending = {
            **label("pending"),
            "signal_linked": False,
            "signal_attribution_state": "PENDING",
            "signal_verdict_id": None,
        }
        legacy = label("legacy")
        storage.get_list.return_value = [linked, pending, legacy]

        restored = await archive.restore(
            mode="PAPER", active_session="paper-attribution",
        )

        self.assertEqual(restored["restored"], 3)
        attribution = tracker.statistics_snapshot()["signal_attribution"]
        self.assertEqual(attribution["states"]["LINKED"], 1)
        self.assertEqual(attribution["states"]["PENDING"], 1)
        self.assertEqual(attribution["states"]["LEGACY"], 1)
        self.assertEqual(attribution["linked_execution_statuses"]["OPENED"], 1)
        self.assertEqual(
            [row["candidate_id"] for row in archive.labels],
            ["legacy", "pending", "linked"],
        )

    def test_capacity_must_be_a_positive_exact_integer(self):
        storage = object()
        tracker = FakeTracker()
        for capacity in (True, 0, -1, 1.5, "3"):
            with self.subTest(capacity=capacity):
                with self.assertRaises(ValueError):
                    ShadowOutcomeArchive(
                        storage, tracker, storage_key="shadow:outcomes",
                        capacity=capacity,
                    )


    async def test_restore_keeps_oldest_first_mirror_and_next_persist_evicts_oldest(self):
        archive, storage, _ = self.make_archive(capacity=3)
        storage.get_list.return_value = [label("newest"), label("middle"), label("oldest")]

        restored = await archive.restore(mode="PAPER", active_session="paper-15")
        self.assertEqual(restored["restored"], 3)
        self.assertEqual(
            [row["candidate_id"] for row in archive.labels],
            ["oldest", "middle", "newest"],
        )

        await archive.persist(
            [label("next")], session_id="paper-15", source="tick",
        )
        self.assertEqual(
            [row["candidate_id"] for row in archive.labels],
            ["middle", "newest", "next"],
        )

    async def test_persist_deduplicates_against_restored_archive_identity(self):
        archive, storage, _ = self.make_archive(capacity=2)
        archive.labels[:] = [label("existing")]
        duplicate = {**label("existing"), "net_executable_return_pct": 999.0}

        saved = await archive.persist(
            [duplicate], session_id="paper-16", source="retry",
        )

        self.assertEqual(saved, 0)
        storage.push_many_to_list.assert_not_awaited()
        self.assertEqual(
            [row["candidate_id"] for row in archive.labels],
            ["existing"],
        )


    async def test_concurrent_duplicate_persist_is_serialized_before_durable_append(self):
        archive, storage, _ = self.make_archive(capacity=3)
        row = label("same-candidate")
        results = await asyncio.gather(
            archive.persist([row], session_id="paper-17", source="callback-a"),
            archive.persist([row], session_id="paper-17", source="callback-b"),
        )
        self.assertEqual(sorted(results), [0, 1])
        storage.push_many_to_list.assert_awaited_once()
        self.assertEqual(
            [item["candidate_id"] for item in archive.labels],
            ["same-candidate"],
        )


    async def test_completed_execution_update_rejects_mismatched_ticker(self):
        archive, storage, _ = self.make_archive()
        completed = {
            **label("candidate-1"),
            "signal_linked": True,
            "signal_verdict_id": "verdict-1",
            "signal_execution_status": "PENDING",
        }
        archive.labels[:] = [completed]

        updated = await archive.update_execution_result(
            "candidate-1", expected_verdict_id="verdict-1",
            execution_status="OPENED", expected_ticker="GAZP",
        )

        self.assertFalse(updated)
        self.assertEqual(completed["signal_execution_status"], "PENDING")
        storage.set_json.assert_not_awaited()

        updated = await archive.update_execution_result(
            "candidate-1", expected_verdict_id="verdict-1",
            execution_status="OPENED", expected_ticker="SBER",
        )
        self.assertTrue(updated)
        self.assertEqual(completed["signal_execution_status"], "OPENED")


if __name__ == "__main__":
    unittest.main()
