"""Bounded persistence boundary for completed research-only Shadow outcomes.

The archive owns the durable journal interaction and its in-memory analytics
mirror. It never authorizes or changes trading execution.
"""
from __future__ import annotations

import asyncio
import copy
import logging
from collections.abc import Mapping
from typing import Any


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
        session_labels = [
            {**label, "paper_session_id": str(session_id)}
            for label in accepted
        ]
        if not session_labels:
            return 0
        async with self._lock:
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
            self.logger.info(
                "[STRATEGY SHADOW PERSIST] source=%s saved=%d retained_limit=%d session_id=%s",
                source, len(session_labels), self.capacity, session_id,
            )
            return len(session_labels)

    async def restore(
        self,
        *,
        mode: str,
        active_session: str,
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
                self.labels[:] = accepted[-self.capacity:]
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
                return {
                    "loaded": 0,
                    "restored": 0,
                    "pending_discarded": 0,
                }
