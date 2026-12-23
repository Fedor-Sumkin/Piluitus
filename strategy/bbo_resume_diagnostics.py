"""Stable diagnostic taxonomy for pending BBO candidate recovery."""
from __future__ import annotations

from typing import Any


def classify_bbo_resume_reason(reason: Any) -> str:
    """Map a human-readable BBO recovery failure to a stable counter bucket."""
    lowered = str(reason or "").strip().lower()
    if any(phrase in lowered for phrase in ("состояние котировок", "состояния котировок", "состояния стакана")):
        return "quote_missing"
    if any(phrase in lowered for phrase in ("не подтверждён", "не подтвержден", "целостный", "целостного")):
        return "book_unconfirmed"
    if "непротиворечив" in lowered or "двухсторон" in lowered:
        return "invalid_bbo"
    if "order_book устарело" in lowered:
        return "book_stale"
    if "свежего подтверждения" in lowered:
        return "confirmation_stale"
    return "other_book_failure"
