"""Bounded persistence boundary for completed research-only Shadow outcomes.

The archive owns the durable journal interaction and its in-memory analytics
mirror. It never authorizes or changes trading execution.
"""
from __future__ import annotations

import asyncio
import copy
import logging
import math
from collections.abc import Mapping
from typing import Any

from strategy.execution_status import is_execution_status_transition_allowed, normalize_execution_status


def _json_safe(value: Any) -> Any:
    """Replace non-finite floats recursively before strict JSON persistence."""
    if isinstance(value, Mapping):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(item) for item in value]
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return value


class ShadowOutcomeArchive:
    """Persist and restore one bounded, validated Shadow outcome archive."""

    def __init__(
        self,
        storage: Any,
        tracker: Any,
        *,
        storage_key: str,
        capacity: int,
        logger: logging.Logger | None = None,
    ) -> None:
        if not isinstance(storage_key, str) or not storage_key:
            raise ValueError("storage_key must be a non-empty string")
        if isinstance(capacity, bool) or not isinstance(capacity, int) or capacity < 1:
            raise ValueError("capacity must be a positive integer")
        self.storage = storage
        self.tracker = tracker
        self.storage_key = storage_key
        self.capacity = capacity
        self.logger = logger or logging.getLogger(__name__)
        self.labels: list[dict[str, Any]] = []
        self.execution_updates_key = f"{storage_key}:execution_updates"
        self.execution_updates: dict[str, dict[str, str]] = {}
        self._lock = asyncio.Lock()

    async def persist(
        self,
        labels: list[dict[str, Any]],
        *,
        session_id: str,
        source: str,
    ) -> int:
        """Durably append a batch before publishing it to the analytics mirror."""
        if not labels:
            return 0
        # Apply the same canonical schema and identity deduplication used on
        # restore before touching the bounded durable journal. Invalid rows must
        # never consume capacity and evict valid historical outcomes.
        accepted = self.tracker.validated_completed_labels(labels)
        async with self._lock:
            # The in-memory mirror is maintained oldest-to-newest. Perform
            # identity filtering under the same lock as the durable append so
            # concurrent retries cannot both pass a stale dedupe snapshot.
            retained_identities = {
                (str(row.get("candidate_id") or "").strip(), int(row.get("horizon_sec") or 0))
                for row in self.labels
            }
            session_labels = []
            for label in accepted:
                identity = (
                    str(label.get("candidate_id") or "").strip(),
                    int(label.get("horizon_sec") or 0),
                )
                if identity in retained_identities:
                    continue
                retained_identities.add(identity)
                session_labels.append(_json_safe({**label, "paper_session_id": str(session_id)}))
            if not session_labels:
                return 0
            try:
                await self.storage.push_many_to_list(
                    self.storage_key, session_labels, max_len=self.capacity,
                )
            except Exception as exc:
                self.logger.error(
                    "[STRATEGY SHADOW PERSIST ERROR] source=%s batch_size=%d error=%s",
                    source, len(session_labels), exc, exc_info=True,
                )
                return 0
            self.labels.extend(session_labels)
            if len(self.labels) > self.capacity:
                del self.labels[:-self.capacity]
            retained_candidates = {str(row.get("candidate_id") or "") for row in self.labels}
            pruned_updates = {key: value for key, value in self.execution_updates.items() if key in retained_candidates}
            if pruned_updates != self.execution_updates:
                try:
                    # Keep the in-memory metadata mirror aligned with durable
                    # storage. If pruning fails, retain the previous map and
                    # retry on a later persist instead of publishing a state
                    # that was never committed.
                    await self.storage.set_json(self.execution_updates_key, pruned_updates)
                except Exception as exc:
                    self.logger.warning("[STRATEGY SHADOW EXECUTION PRUNE ERROR] error=%s", exc, exc_info=True)
                else:
                    self.execution_updates = pruned_updates
            self.logger.info(
                "[STRATEGY SHADOW PERSIST] source=%s saved=%d retained_limit=%d session_id=%s",
                source, len(session_labels), self.capacity, session_id,
            )
            return len(session_labels)

    async def update_execution_result(
        self, candidate_id: str, *, expected_verdict_id: str,
        execution_status: str, expected_ticker: str | None = None,
    ) -> bool:
        """Persist a late execution status for completed labels with exact identity checks."""
        candidate = str(candidate_id or "").strip()
        verdict = str(expected_verdict_id or "").strip()
        proposed = normalize_execution_status(execution_status)
        if not candidate or not verdict or proposed is None:
            return False
        async with self._lock:
            matching = [row for row in self.labels if row.get("candidate_id") == candidate and row.get("signal_verdict_id") == verdict]
            if not matching:
                return False
            if expected_ticker is not None and (
                not isinstance(expected_ticker, str) or not expected_ticker.strip()
                or any(
                    str(row.get("ticker") or "").strip().upper() != expected_ticker.strip().upper()
                    for row in matching
                )
            ):
                return False
            current_statuses = [normalize_execution_status(row.get("signal_execution_status", "NOT_REQUESTED")) for row in matching]
            if any(current is None or not is_execution_status_transition_allowed(current, proposed) for current in current_statuses):
                return False
            existing = self.execution_updates.get(candidate)
            if existing is not None and existing.get("verdict_id") != verdict:
                return False
            current = normalize_execution_status(existing.get("execution_status")) if isinstance(existing, Mapping) else current_statuses[0]
            if current is None or not is_execution_status_transition_allowed(current, proposed):
                return False
            updates = dict(self.execution_updates)
            updates[candidate] = {"verdict_id": verdict, "execution_status": proposed}
            retained = {str(row.get("candidate_id") or "") for row in self.labels}
            updates = {key: value for key, value in updates.items() if key in retained}
            try:
                await self.storage.set_json(self.execution_updates_key, updates)
            except Exception as exc:
                self.logger.error("[STRATEGY SHADOW EXECUTION UPDATE ERROR] candidate_id=%s verdict_id=%s error=%s", candidate, verdict, exc, exc_info=True)
                return False
            self.execution_updates = updates
            for row in matching:
                row["signal_execution_status"] = proposed
            self.logger.info("[STRATEGY SHADOW EXECUTION UPDATE] candidate_id=%s verdict_id=%s status=%s labels=%d", candidate, verdict, proposed, len(matching))
            return True

    async def restore(
        self,
        *,
        mode: str,
        active_session: str,
        strict: bool = False,
    ) -> dict[str, int]:
        """Restore only canonical completed labels; in-flight labels are discarded."""
        async with self._lock:
            try:
                # Read and validate into an isolated tracker copy. A storage or
                # replay failure must not clear the live mirror, pending queue,
                # dedupe identities, or accumulated analytics.
                stored = await self.storage.get_list(
                    self.storage_key, start=0, stop=self.capacity - 1,
                )
                accepted = self.tracker.validated_completed_labels(stored)
                raw_updates = await self.storage.get_json(self.execution_updates_key)
                recovered_updates: dict[str, dict[str, str]] = {}
                if isinstance(raw_updates, Mapping):
                    for candidate_id, update in raw_updates.items():
                        if (isinstance(candidate_id, str) and candidate_id.strip()
                            and isinstance(update, Mapping)
                            and isinstance(update.get("verdict_id"), str) and update.get("verdict_id")
                            and normalize_execution_status(update.get("execution_status")) is not None):
                            recovered_updates[candidate_id] = {"verdict_id": update["verdict_id"], "execution_status": normalize_execution_status(update["execution_status"])}
                for row in accepted:
                    update = recovered_updates.get(str(row.get("candidate_id") or ""))
                    if update is not None and update["verdict_id"] == row.get("signal_verdict_id"):
                        current = normalize_execution_status(row.get("signal_execution_status", "NOT_REQUESTED"))
                        proposed = update["execution_status"]
                        if current is not None and is_execution_status_transition_allowed(current, proposed):
                            row["signal_execution_status"] = proposed
                retained = {str(row.get("candidate_id") or "") for row in accepted}
                recovered_updates = {key: value for key, value in recovered_updates.items() if key in retained}
                # Remove orphaned, malformed, and identity-unmatched metadata
                # from durable storage as well as the recovered mirror. If the
                # cleanup write fails, keep the validated snapshot and retry
                # cleanup on the next restore; orphan entries are never applied.
                durable_updates = dict(raw_updates) if isinstance(raw_updates, Mapping) else {}
                if durable_updates != recovered_updates:
                    try:
                        await self.storage.set_json(self.execution_updates_key, recovered_updates)
                    except Exception as exc:
                        self.logger.warning(
                            "[STRATEGY SHADOW EXECUTION RESTORE PRUNE ERROR] error=%s",
                            exc, exc_info=True,
                        )
                staged_tracker = copy.deepcopy(self.tracker)
                discarded_pending = staged_tracker.clear()
                restored = staged_tracker.restore_completed_labels(
                    accepted, newest_first=True,
                )

                # Publish both in-memory surfaces only after the staged restore
                # completed successfully.
                live_state = self.tracker.__dict__
                live_state.clear()
                live_state.update(staged_tracker.__dict__)
                # The durable list is newest-first; keep the in-memory
                # append mirror oldest-first so subsequent persist() calls
                # preserve the same ordering and evict the oldest rows.
                self.labels[:] = list(reversed(accepted[:self.capacity]))
                self.execution_updates = recovered_updates
                self.logger.info(
                    "[STRATEGY SHADOW RESTORE] mode=%s active_session=%s loaded=%d restored=%d "
                    "pending_discarded=%d storage_limit=%d",
                    mode, active_session, len(stored), restored,
                    discarded_pending, self.capacity,
                )
                return {
                    "loaded": len(stored),
                    "restored": restored,
                    "pending_discarded": discarded_pending,
                }
            except Exception as exc:
                self.logger.error(
                    "[STRATEGY SHADOW RESTORE ERROR] mode=%s error=%s",
                    mode, exc, exc_info=True,
                )
                if strict:
                    raise RuntimeError("Shadow archive restore failed") from exc
                return {
                    "loaded": 0,
                    "restored": 0,
                    "pending_discarded": 0,
                }
