"""Unified persistence boundary for deterministic Signal Verdict history and execution updates."""
from __future__ import annotations

import asyncio
import logging
from collections.abc import Mapping
from typing import Any

from strategy.execution_status import (
    is_execution_status_transition_allowed,
    normalize_execution_status,
)
from strategy.signal_verdict_history import (
    restore_signal_verdict_execution_updates,
    restore_signal_verdict_history,
)


class SignalVerdictArchive:
    """Own bounded verdict history and separately keyed execution metadata."""

    def __init__(
        self,
        storage: Any,
        *,
        storage_key: str,
        max_size: int,
        execution_key_prefix: str,
        execution_ttl: int,
        logger: logging.Logger | None = None,
    ) -> None:
        if not isinstance(storage_key, str) or not storage_key.strip():
            raise ValueError("storage_key must be a non-empty string")
        if isinstance(max_size, bool) or not isinstance(max_size, int) or max_size < 1:
            raise ValueError("max_size must be a positive integer")
        if not isinstance(execution_key_prefix, str) or not execution_key_prefix.strip():
            raise ValueError("execution_key_prefix must be a non-empty string")
        if isinstance(execution_ttl, bool) or not isinstance(execution_ttl, int) or execution_ttl < 1:
            raise ValueError("execution_ttl must be a positive integer")
        self.storage = storage
        self.storage_key = storage_key
        self.max_size = max_size
        self.execution_key_prefix = execution_key_prefix
        self.execution_ttl = execution_ttl
        self.logger = logger or logging.getLogger(__name__)
        self._execution_lock = asyncio.Lock()
        self._history_lock = asyncio.Lock()

    async def persist_verdict(self, verdict: Mapping[str, Any]) -> bool:
        """Append one verdict once; reject reuse of an ID for another identity."""
        if (
            not isinstance(verdict, Mapping)
            or not isinstance(verdict.get("verdict_id"), str)
            or not verdict["verdict_id"].strip()
        ):
            self.logger.error("[SIGNAL VERDICT PERSIST REJECTED] missing verdict identity")
            return False
        writer = getattr(self.storage, "push_many_to_list", None)
        reader = getattr(self.storage, "get_list", None)
        if not callable(writer) or not callable(reader):
            self.logger.error("[SIGNAL VERDICT PERSIST ERROR] bounded-list reader/writer unavailable")
            return False

        verdict_id = verdict["verdict_id"].strip()
        async with self._history_lock:
            try:
                retained = await reader(
                    self.storage_key, start=0, stop=self.max_size - 1,
                )
                for existing in retained:
                    if not isinstance(existing, Mapping) or existing.get("verdict_id") != verdict_id:
                        continue
                    # Verdict identity is immutable. A retry is idempotent only
                    # when all shared identity-bearing fields still agree.
                    for field in (
                        "ticker", "shadow_candidate_id", "decision",
                        "candidate_decision", "signal_decision",
                    ):
                        old_value = existing.get(field)
                        new_value = verdict.get(field)
                        if old_value is None and new_value is None:
                            continue
                        if field in {"ticker", "decision", "candidate_decision", "signal_decision"}:
                            old_identity = str(old_value or "").strip().upper()
                            new_identity = str(new_value or "").strip().upper()
                        else:
                            # Candidate IDs are opaque, case-sensitive identities.
                            old_identity = str(old_value or "").strip()
                            new_identity = str(new_value or "").strip()
                        if old_identity != new_identity:
                            self.logger.error(
                                "[SIGNAL VERDICT PERSIST REJECTED] identity collision verdict_id=%s field=%s",
                                verdict_id, field,
                            )
                            return False
                    return True
                await writer(self.storage_key, [dict(verdict)], max_len=self.max_size)
            except Exception as exc:
                self.logger.error(
                    "[SIGNAL VERDICT PERSIST ERROR] verdict_id=%s error=%s",
                    verdict_id, exc, exc_info=True,
                )
                return False
        return True

    async def persist_execution_update(
        self, verdict_id: str, update: Mapping[str, Any]
    ) -> bool:
        """Persist only monotonic execution transitions for an immutable verdict identity."""
        if (
            not isinstance(verdict_id, str)
            or not verdict_id.strip()
            or not isinstance(update, Mapping)
            or update.get("verdict_id") != verdict_id
        ):
            self.logger.error("[SIGNAL VERDICT EXECUTION PERSIST REJECTED] invalid identity")
            return False
        proposed_status = normalize_execution_status(update.get("execution_status"))
        if proposed_status is None:
            self.logger.error(
                "[SIGNAL VERDICT EXECUTION PERSIST REJECTED] invalid status verdict_id=%s",
                verdict_id,
            )
            return False
        writer = getattr(self.storage, "set_json", None)
        reader = getattr(self.storage, "get_json", None)
        if not callable(writer) or not callable(reader):
            self.logger.error(
                "[SIGNAL VERDICT EXECUTION PERSIST ERROR] JSON reader/writer unavailable"
            )
            return False
        async with self._execution_lock:
            try:
                key = f"{self.execution_key_prefix}{verdict_id}"
                existing = await reader(key)
                if existing is not None:
                    if (
                        not isinstance(existing, Mapping)
                        or existing.get("verdict_id") != verdict_id
                    ):
                        self.logger.error(
                            "[SIGNAL VERDICT EXECUTION PERSIST REJECTED] stored identity conflict verdict_id=%s",
                            verdict_id,
                        )
                        return False
                    existing_ticker = existing.get("ticker")
                    update_ticker = update.get("ticker")
                    if (
                        isinstance(existing_ticker, str)
                        and isinstance(update_ticker, str)
                        and existing_ticker.strip().upper() != update_ticker.strip().upper()
                    ):
                        self.logger.error(
                            "[SIGNAL VERDICT EXECUTION PERSIST REJECTED] ticker conflict verdict_id=%s",
                            verdict_id,
                        )
                        return False
                    current_status = normalize_execution_status(
                        existing.get("execution_status", "NOT_REQUESTED")
                    )
                    if current_status is None or not is_execution_status_transition_allowed(
                        current_status, proposed_status,
                    ):
                        self.logger.warning(
                            "[SIGNAL VERDICT EXECUTION STALE] verdict_id=%s current=%s proposed=%s",
                            verdict_id, existing.get("execution_status"), proposed_status,
                        )
                        return False
                    merged = dict(existing)
                else:
                    merged = {"verdict_id": verdict_id}

                # Execution updates are partial snapshots. Preserve metadata
                # already observed (e.g. order_id on ACCEPTED) when a later
                # status update omits it, and allow same-status enrichment.
                allowed_fields = {
                    "ticker",
                    "execution_status",
                    "execution_message",
                    "order_id",
                    "executed_lots",
                    "executed_shares",
                    "actual_notional_rub",
                    "execution_timestamp",
                }
                for field in allowed_fields:
                    if field in update:
                        merged[field] = update[field]
                merged["execution_status"] = proposed_status
                if merged == (dict(existing) if isinstance(existing, Mapping) else {"verdict_id": verdict_id}):
                    return True
                await writer(key, merged, ttl=self.execution_ttl)
            except Exception as exc:
                self.logger.error(
                    "[SIGNAL VERDICT EXECUTION PERSIST ERROR] verdict_id=%s error=%s",
                    verdict_id, exc, exc_info=True,
                )
                return False
        return True

    async def restore(self, target_history: list[dict[str, Any]]) -> dict[str, int]:
        """Restore newest-first bounded history and reattach matching execution updates."""
        reader = getattr(self.storage, "get_list", None)
        json_reader = getattr(self.storage, "get_json", None)
        if not callable(reader) or not callable(json_reader):
            raise RuntimeError("Signal Verdict archive readers are unavailable")
        # Build the complete recovery snapshot off to the side. A failed
        # journal read must never erase the currently published in-memory
        # history; execution metadata is attached before the single publish.
        stored = await reader(self.storage_key, start=0, stop=self.max_size - 1)
        valid_rows = [
            row for row in stored
            if isinstance(row, Mapping)
            and isinstance(row.get("verdict_id"), str)
            and bool(row["verdict_id"].strip())
        ]
        malformed = len(stored) - len(valid_rows)
        restored = restore_signal_verdict_history(valid_rows, max_size=self.max_size)
        staged_history = restored[::-1]

        updates: dict[str, Mapping[str, Any]] = {}
        for verdict in staged_history:
            verdict_id = verdict["verdict_id"]
            try:
                update = await json_reader(f"{self.execution_key_prefix}{verdict_id}")
            except Exception as exc:
                self.logger.error(
                    "[SIGNAL VERDICT RESTORE ABORTED] execution update read failed verdict_id=%s error=%s",
                    verdict_id, exc, exc_info=True,
                )
                # Do not publish a history snapshot with an unknown execution
                # state. The caller retains the previously published history.
                raise RuntimeError(
                    f"failed to restore execution update for verdict_id={verdict_id}"
                ) from exc
            if (
                isinstance(update, Mapping)
                and update.get("verdict_id") == verdict_id
                and normalize_execution_status(update.get("execution_status")) is not None
            ):
                updates[verdict_id] = update
            elif update is not None:
                # A matching identity is not sufficient: persisted execution
                # snapshots must carry a recognized state before they can be
                # considered part of the recovered history.
                malformed += 1
        execution_restored = restore_signal_verdict_execution_updates(staged_history, updates)
        target_history[:] = staged_history
        self.logger.info(
            "[SIGNAL VERDICT RESTORE] verdicts=%d execution_updates=%d malformed=%d",
            len(staged_history), execution_restored, malformed,
        )
        return {
            "verdicts": len(staged_history),
            "execution_updates": execution_restored,
            "malformed": malformed,
        }
