"""Unified persistence boundary for deterministic Signal Verdict history and execution updates."""
from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any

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

    async def persist_verdict(self, verdict: Mapping[str, Any]) -> bool:
        """Atomically append one identified verdict to the bounded history."""
        if (
            not isinstance(verdict, Mapping)
            or not isinstance(verdict.get("verdict_id"), str)
            or not verdict["verdict_id"].strip()
        ):
            self.logger.error("[SIGNAL VERDICT PERSIST REJECTED] missing verdict identity")
            return False
        writer = getattr(self.storage, "push_many_to_list", None)
        if not callable(writer):
            self.logger.error("[SIGNAL VERDICT PERSIST ERROR] atomic bounded-list writer unavailable")
            return False
        try:
            await writer(self.storage_key, [dict(verdict)], max_len=self.max_size)
        except Exception as exc:
            self.logger.error(
                "[SIGNAL VERDICT PERSIST ERROR] verdict_id=%s error=%s",
                verdict["verdict_id"], exc, exc_info=True,
            )
            return False
        return True

    async def persist_execution_update(
        self, verdict_id: str, update: Mapping[str, Any]
    ) -> bool:
        """Persist execution metadata under the immutable verdict identity."""
        if (
            not isinstance(verdict_id, str)
            or not verdict_id.strip()
            or not isinstance(update, Mapping)
            or update.get("verdict_id") != verdict_id
        ):
            self.logger.error("[SIGNAL VERDICT EXECUTION PERSIST REJECTED] invalid identity")
            return False
        writer = getattr(self.storage, "set_json", None)
        if not callable(writer):
            self.logger.error("[SIGNAL VERDICT EXECUTION PERSIST ERROR] JSON writer unavailable")
            return False
        try:
            await writer(
                f"{self.execution_key_prefix}{verdict_id}",
                dict(update),
                ttl=self.execution_ttl,
            )
        except Exception as exc:
            self.logger.error(
                "[SIGNAL VERDICT EXECUTION PERSIST ERROR] verdict_id=%s error=%s",
                verdict_id, exc, exc_info=True,
            )
            return False
        return True

    async def restore(self, target_history: list[dict[str, Any]]) -> dict[str, int]:
        """Restore newest-first bounded history and reattach matching execution updates."""
        target_history.clear()
        reader = getattr(self.storage, "get_list", None)
        json_reader = getattr(self.storage, "get_json", None)
        if not callable(reader) or not callable(json_reader):
            raise RuntimeError("Signal Verdict archive readers are unavailable")
        stored = await reader(self.storage_key, start=0, stop=self.max_size - 1)
        valid_rows = [
            row for row in stored
            if isinstance(row, Mapping)
            and isinstance(row.get("verdict_id"), str)
            and bool(row["verdict_id"].strip())
        ]
        malformed = len(stored) - len(valid_rows)
        restored = restore_signal_verdict_history(valid_rows, max_size=self.max_size)
        target_history.extend(restored[::-1])

        updates: dict[str, Mapping[str, Any]] = {}
        for verdict in target_history:
            verdict_id = verdict["verdict_id"]
            try:
                update = await json_reader(f"{self.execution_key_prefix}{verdict_id}")
            except Exception as exc:
                self.logger.warning(
                    "[SIGNAL VERDICT RESTORE] execution update read failed verdict_id=%s error=%s",
                    verdict_id, exc,
                )
                continue
            if isinstance(update, Mapping) and update.get("verdict_id") == verdict_id:
                updates[verdict_id] = update
            elif update is not None:
                malformed += 1
        execution_restored = restore_signal_verdict_execution_updates(target_history, updates)
        self.logger.info(
            "[SIGNAL VERDICT RESTORE] verdicts=%d execution_updates=%d malformed=%d",
            len(target_history), execution_restored, malformed,
        )
        return {
            "verdicts": len(target_history),
            "execution_updates": execution_restored,
            "malformed": malformed,
        }
