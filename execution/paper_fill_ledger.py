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


def _valid_fill_values(fill: Mapping[str, Any]) -> dict[str, float] | None:
    values = {field: _finite(fill.get(field)) for field in _FIELDS}
    if any(value is None for value in values.values()):
        return None
    quantity = values["quantity_shares"]
    if quantity <= 0.0 or int(quantity) != quantity:
        return None
    if values["allocated_entry_commission_rub"] < 0.0 or values["exit_commission_rub"] < 0.0:
        return None
    return {field: float(value) for field, value in values.items()}


def _valid_summary(summary: Mapping[str, Any], prior_count: int) -> bool:
    if summary.get("version") != 1 or summary.get("complete") is not True:
        return False
    count = _finite(summary.get("fill_count"))
    quantity = _finite(summary.get("quantity_shares"))
    if count is None or count != prior_count or count < 0.0 or int(count) != count:
        return False
    if quantity is None or quantity < 0.0 or int(quantity) != quantity:
        return False
    for field in _FIELDS[1:]:
        value = _finite(summary.get(field))
        if value is None:
            return False
        if field in {"allocated_entry_commission_rub", "exit_commission_rub"} and value < 0.0:
            return False
    return True


def extend_partial_fill_summary(
    trade: Mapping[str, Any],
    new_fill: Mapping[str, Any],
    *,
    previous_fills: Sequence[object],
) -> dict[str, Any]:
    """Extend exact cumulative totals while retaining only a bounded detail window.

    A legacy record can be upgraded only when its prior count matches the
    complete detail list. Corrupt or previously truncated summaries stay
    incomplete; new fills cannot silently restore lost auditability.
    """
    raw_count = _finite(trade.get("exit_partial_fill_count", 0))
    count_valid = (
        raw_count is not None and raw_count >= 0.0 and int(raw_count) == raw_count
    )
    prior_count = int(raw_count) if count_valid else 0
    raw = trade.get("exit_partial_fill_summary")
    if isinstance(raw, Mapping) and raw.get("version") == 1:
        summary = dict(raw)
        if not count_valid or not _valid_summary(summary, prior_count):
            summary["complete"] = False
    else:
        summary = {
            "version": 1,
            "complete": count_valid and prior_count == len(previous_fills),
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
                values = _valid_fill_values(row)
                if values is None:
                    summary["complete"] = False
                    break
                for field, value in values.items():
                    summary[field] = (
                        int(summary.get(field, 0)) + int(value)
                        if field == "quantity_shares"
                        else round(float(summary.get(field, 0.0)) + value, 6)
                    )
    summary["fill_count"] = prior_count + 1 if count_valid else prior_count
    values = _valid_fill_values(new_fill) if isinstance(new_fill, Mapping) else None
    if summary.get("complete") is True and values is not None:
        for field, value in values.items():
            summary[field] = (
                int(summary.get(field, 0)) + int(value)
                if field == "quantity_shares"
                else round(float(summary.get(field, 0.0)) + value, 6)
            )
    else:
        summary["complete"] = False
    return summary
