"""Durable persistence helpers for deterministic signal verdict history."""
from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any


async def persist_signal_verdict(
    storage: Any,
    verdict: Mapping[str, Any],
    *,
    storage_key: str,
    max_size: int,
    logger: logging.Logger | None = None,
) -> bool:
    """Persist one verdict through the storage layer's atomic bounded-list API."""
    log = logger or logging.getLogger(__name__)
    if (
        not isinstance(verdict, Mapping)
        or not isinstance(verdict.get("verdict_id"), str)
        or not verdict["verdict_id"].strip()
        or not isinstance(storage_key, str)
        or not storage_key.strip()
        or isinstance(max_size, bool)
        or not isinstance(max_size, int)
        or max_size < 1
    ):
        log.error("[SIGNAL VERDICT PERSIST REJECTED] invalid verdict identity or archive configuration")
        return False

    writer = getattr(storage, "push_many_to_list", None)
    if not callable(writer):
        log.error("[SIGNAL VERDICT PERSIST ERROR] atomic bounded-list writer is unavailable")
        return False
    try:
        await writer(storage_key, [dict(verdict)], max_len=max_size)
    except Exception as exc:
        log.error(
            "[SIGNAL VERDICT PERSIST ERROR] verdict_id=%s error=%s",
            verdict["verdict_id"], exc, exc_info=True,
        )
        return False
    return True
