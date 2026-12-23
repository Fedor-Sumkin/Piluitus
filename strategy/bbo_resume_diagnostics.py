"""Stable diagnostic taxonomy for pending BBO candidate recovery."""
from __future__ import annotations

from typing import Any


def classify_bbo_resume_reason(reason: Any) -> str:
    """Map a human-readable BBO recovery failure to a stable counter bucket."""
    lowered = str(reason or "").strip().lower()
    if "состояние котировок" in lowered or "состояния стакана" in lowered:
        return "quote_missing"
    if "не подтверждён" in lowered or "не подтвержден" in lowered or "целостный" in lowered:
        return "book_unconfirmed"
    if "непротиворечив" in lowered or "двухсторон" in lowered:
        return "invalid_bbo"
    if "order_book устарело" in lowered:
        return "book_stale"
    if "свежего подтверждения" in lowered:
        return "confirmation_stale"
    return "other_book_failure"
