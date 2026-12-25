"""Deterministic reconciliation of realized PAPER execution economics."""
from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any


def _finite(value: object) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def audit_closed_trade_economics(
    trade: Mapping[str, Any], *, tolerance_rub: float = 0.03
) -> dict[str, Any]:
    """Check that a closed trade's gross PnL, fees and net PnL reconcile."""
    if str(trade.get("status") or "").strip().upper() != "CLOSED":
        return {"status": "NOT_APPLICABLE", "valid": True, "reasons": []}

    gross = _finite(trade.get("gross_pnl"))
    net = _finite(trade.get("pnl"))
    total_fee = _finite(trade.get("total_commission_rub"))
    entry_fee = _finite(trade.get("entry_commission_rub"))
    exit_fee = _finite(trade.get("exit_commission_rub"))
    reasons: list[str] = []
    if any(value is None for value in (gross, net, total_fee, entry_fee, exit_fee)):
        reasons.append("CLOSED_TRADE_ECONOMICS_FIELDS_MISSING_OR_INVALID")
    else:
        if abs((gross - total_fee) - net) > tolerance_rub:
            reasons.append("CLOSED_TRADE_GROSS_FEES_NET_MISMATCH")
        if abs((entry_fee + exit_fee) - total_fee) > tolerance_rub:
            reasons.append("CLOSED_TRADE_COMMISSION_COMPONENTS_MISMATCH")
        if min(entry_fee, exit_fee, total_fee) < -tolerance_rub:
            reasons.append("CLOSED_TRADE_NEGATIVE_COMMISSION")
    return {
        "status": "VERIFIED" if not reasons else "REVIEW_REQUIRED",
        "valid": not reasons,
        "tolerance_rub": tolerance_rub,
        "gross_pnl_rub": gross,
        "entry_commission_rub": entry_fee,
        "exit_commission_rub": exit_fee,
        "total_commission_rub": total_fee,
        "net_pnl_rub": net,
        "reasons": reasons,
    }


def audit_partial_fill_economics(
    trade: Mapping[str, Any], *, tolerance_rub: float = 0.02
) -> dict[str, Any]:
    """Reconcile complete partial-fill summaries against fees and realized PnL."""
    summary = trade.get("exit_partial_fill_summary")
    if not isinstance(summary, Mapping) or summary.get("complete") is not True:
        return {"status": "NOT_VERIFIABLE", "valid": False, "reasons": []}

    fields = {
        "gross_pnl_rub": "realized_gross_pnl_rub",
        "allocated_entry_commission_rub": "realized_entry_commission_rub",
        "exit_commission_rub": "realized_exit_commission_rub",
        "net_pnl_rub": "realized_net_pnl_rub",
    }
    values = {name: _finite(summary.get(name)) for name in fields}
    reasons: list[str] = []
    if any(value is None for value in values.values()):
        reasons.append("PARTIAL_FILL_SUMMARY_ECONOMICS_INVALID")
    else:
        expected_net = (
            values["gross_pnl_rub"]
            - values["allocated_entry_commission_rub"]
            - values["exit_commission_rub"]
        )
        if abs(expected_net - values["net_pnl_rub"]) > tolerance_rub:
            reasons.append("PARTIAL_FILL_SUMMARY_GROSS_FEES_NET_MISMATCH")
        for summary_field, trade_field in fields.items():
            recorded = _finite(trade.get(trade_field))
            expected = values[summary_field]
            if recorded is not None and abs(recorded - expected) > tolerance_rub:
                reasons.append(f"PARTIAL_FILL_SUMMARY_{summary_field.upper()}_MISMATCH")
    return {
        "status": "VERIFIED" if not reasons else "REVIEW_REQUIRED",
        "valid": not reasons,
        "tolerance_rub": tolerance_rub,
        **values,
        "reasons": reasons,
    }
