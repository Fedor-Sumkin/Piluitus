"""Bounded-detail, cumulative-summary ledger for PAPER partial exits."""
from __future__ import annotations

import math
from collections.abc import Mapping, Sequence
from typing import Any


_FIELDS = (
    "quantity_shares",
    "gross_pnl_rub",
    "allocated_entry_commission_rub",
    "exit_commission_rub",
    "net_pnl_rub",
)


def _finite(value: object) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return result if math.isfinite(result) else None


def extend_partial_fill_summary(
    trade: Mapping[str, Any],
    new_fill: Mapping[str, Any],
    *,
    previous_fills: Sequence[object],
) -> dict[str, Any]:
    """Extend exact cumulative totals while retaining only a bounded detail window.

    A legacy record can be upgraded only when its prior count matches the
    complete detail list. If the old list was already truncated, completeness
    remains false and restart reconciliation continues to require review.
    """
    raw = trade.get("exit_partial_fill_summary")
    prior_count = int(_finite(trade.get("exit_partial_fill_count", 0)) or 0)
    if isinstance(raw, Mapping) and raw.get("version") == 1:
        summary = dict(raw)
    else:
        summary = {
            "version": 1,
            "complete": prior_count == len(previous_fills),
            "fill_count": prior_count,
            "quantity_shares": 0,
            "gross_pnl_rub": 0.0,
            "allocated_entry_commission_rub": 0.0,
            "exit_commission_rub": 0.0,
            "net_pnl_rub": 0.0,
        }
        if summary["complete"]:
            for row in previous_fills:
                if not isinstance(row, Mapping):
                    summary["complete"] = False
                    break
                values = {field: _finite(row.get(field)) for field in _FIELDS}
                if any(value is None for value in values.values()):
                    summary["complete"] = False
                    break
                for field, value in values.items():
                    summary[field] += value
    summary["fill_count"] = prior_count + 1
    if summary.get("complete") is True:
        values = {field: _finite(new_fill.get(field)) for field in _FIELDS}
        if any(value is None for value in values.values()):
            summary["complete"] = False
        else:
            for field, value in values.items():
                summary[field] = (
                    int(summary.get(field, 0)) + int(value)
                    if field == "quantity_shares"
                    else round(float(summary.get(field, 0.0)) + value, 6)
                )
    return summary
