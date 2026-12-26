"""Strict consistency checks for restored PAPER position journal rows."""
from __future__ import annotations

import math
from collections.abc import Mapping

from execution.economics_audit import audit_partial_fill_economics
from typing import Any


def _number(value: object) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return result if math.isfinite(result) else None


def audit_open_paper_position(
    trade: Mapping[str, Any],
    *,
    expected_order_id: str | None = None,
    fallback_lot_size: object = 1,
) -> dict[str, Any]:
    """Validate identifiers, volume/lot arithmetic and partial-fill accounting.

    Legacy rows without partial-fill fields remain readable. Once a partial-fill
    ledger is present, its quantities must reconcile exactly with the residual
    OPEN position. Truncated ledgers are reported as unverifiable, not silently
    treated as complete.
    """
    reasons: list[str] = []
    order_id = str(trade.get("id") or "").strip()
    ticker = str(trade.get("ticker") or "").strip().upper().split("@")[0]
    side = str(trade.get("side") or "").strip().upper()
    if not order_id:
        reasons.append("MISSING_ORDER_ID")
    if expected_order_id and order_id and order_id != str(expected_order_id):
        reasons.append("ORDER_ID_KEY_MISMATCH")
    if not ticker:
        reasons.append("MISSING_TICKER")
    if side not in {"BUY", "SELL"}:
        reasons.append("INVALID_SIDE")
    if str(trade.get("status") or "").upper() != "OPEN":
        reasons.append("NOT_OPEN")

    remaining = _number(trade.get("volume", trade.get("original_volume")))
    original = _number(trade.get("original_volume", trade.get("volume")))
    raw_lot_size = trade.get("lot_size")
    if raw_lot_size in (None, "", 0):
        raw_lot_size = fallback_lot_size
    lot_size = _number(raw_lot_size)
    lots = _number(trade.get("lots"))
    if remaining is None or original is None or remaining <= 0.0 or original < remaining:
        reasons.append("INVALID_REMAINING_OR_ORIGINAL_VOLUME")
    if lot_size is None or lot_size <= 0.0 or int(lot_size) != lot_size:
        reasons.append("INVALID_LOT_SIZE")
        lot_size = None
    if remaining is not None and lot_size and int(remaining) % int(lot_size):
        reasons.append("REMAINING_VOLUME_NOT_LOT_ALIGNED")
    if remaining is not None and int(remaining) != remaining:
        reasons.append("REMAINING_VOLUME_NOT_WHOLE_SHARES")
    if original is not None and int(original) != original:
        reasons.append("ORIGINAL_VOLUME_NOT_WHOLE_SHARES")
    if lots is not None and (lots <= 0.0 or int(lots) != lots):
        reasons.append("INVALID_LOTS")
    if lots is not None and remaining is not None and lot_size and int(lots) * int(lot_size) != int(remaining):
        reasons.append("LOTS_SHARES_MISMATCH")

    fills_raw = trade.get("exit_partial_fills")
    fill_count = _number(trade.get("exit_partial_fill_count", 0))
    summary_raw = trade.get("exit_partial_fill_summary")
    summary = summary_raw if isinstance(summary_raw, Mapping) else None
    ledger_truncated = bool(
        fill_count is not None and fill_count > 100.0
        and isinstance(fills_raw, list) and len(fills_raw) >= 100
    )
    if fills_raw is not None and not isinstance(fills_raw, list):
        reasons.append("PARTIAL_FILL_LEDGER_INVALID")
    elif isinstance(fills_raw, list):
        # Validate every retained detail row. For long-running positions the
        # summary is the complete cumulative ledger; the detail list is a
        # bounded recent-history window and must not be summed twice.
        for index, row in enumerate(fills_raw):
            if not isinstance(row, Mapping):
                reasons.append(f"PARTIAL_FILL_{index}_INVALID")
                continue
            qty = _number(row.get("quantity_shares"))
            price = _number(row.get("fill_price_after_slippage", row.get("raw_average_price")))
            net = _number(row.get("net_pnl_rub"))
            if qty is None or qty <= 0.0 or int(qty) != qty:
                reasons.append(f"PARTIAL_FILL_{index}_INVALID_QUANTITY")
                continue
            if price is None or price <= 0.0 or net is None:
                reasons.append(f"PARTIAL_FILL_{index}_INVALID_EXECUTION")
                continue
            if lot_size and int(qty) % int(lot_size):
                reasons.append(f"PARTIAL_FILL_{index}_NOT_LOT_ALIGNED")

    if summary is not None:
        summary_count = _number(summary.get("fill_count"))
        summary_qty = _number(summary.get("quantity_shares"))
        summary_net = _number(summary.get("net_pnl_rub"))
        if summary.get("version") != 1 or summary.get("complete") is not True:
            reasons.append("PARTIAL_FILL_SUMMARY_INCOMPLETE_OR_UNSUPPORTED")
        if (
            summary_count is None or fill_count is None
            or int(summary_count) != int(fill_count)
        ):
            reasons.append("PARTIAL_FILL_SUMMARY_COUNT_MISMATCH")
        if (
            summary_qty is None or original is None or remaining is None
            or int(summary_qty) != int(original - remaining)
        ):
            reasons.append("PARTIAL_FILL_SUMMARY_QUANTITY_DOES_NOT_RECONCILE")
        recorded_realized = _number(trade.get("realized_net_pnl_rub"))
        if (
            summary_net is None or recorded_realized is None
            or abs(summary_net - recorded_realized) > 0.02
        ):
            reasons.append("PARTIAL_FILL_SUMMARY_NET_PNL_DOES_NOT_RECONCILE")
        if ledger_truncated and summary.get("complete") is not True:
            reasons.append("PARTIAL_FILL_LEDGER_TRUNCATED_REQUIRES_REVIEW")
    elif ledger_truncated:
        reasons.append("PARTIAL_FILL_LEDGER_TRUNCATED_REQUIRES_REVIEW")
    elif isinstance(fills_raw, list):
        filled = sum(
            int(_number(row.get("quantity_shares")) or 0)
            for row in fills_raw if isinstance(row, Mapping)
        )
        partial_net = sum(
            float(_number(row.get("net_pnl_rub")) or 0.0)
            for row in fills_raw if isinstance(row, Mapping)
        )
        if original is not None and remaining is not None and filled != int(original - remaining):
            reasons.append("PARTIAL_FILL_QUANTITY_DOES_NOT_RECONCILE")
        recorded_realized = _number(trade.get("realized_net_pnl_rub"))
        if recorded_realized is not None and fills_raw and abs(recorded_realized - partial_net) > 0.02:
            reasons.append("PARTIAL_FILL_NET_PNL_DOES_NOT_RECONCILE")
        if fill_count is not None and int(fill_count) != len(fills_raw):
            reasons.append("PARTIAL_FILL_COUNT_MISMATCH")
    elif fills_raw is None:
        if fill_count is not None and fill_count > 0.0:
            reasons.append("PARTIAL_FILL_LEDGER_MISSING")
        if (
            original is not None and remaining is not None
            and int(original) != int(remaining)
        ):
            reasons.append("PARTIAL_FILL_LEDGER_MISSING_FOR_REDUCED_POSITION")

    partial_economics = audit_partial_fill_economics(trade)
    if partial_economics["status"] == "REVIEW_REQUIRED":
        reasons.extend(partial_economics["reasons"])

    entry = _number(trade.get("entry_price"))
    stop = _number(trade.get("stop_loss"))
    initial_stop = _number(trade.get("initial_stop_loss", trade.get("stop_loss")))
    target = _number(trade.get("take_profit"))
    geometry_valid = bool(
        entry is not None and stop is not None and initial_stop is not None and target is not None
        and entry > 0.0 and stop > 0.0 and initial_stop > 0.0 and target > 0.0
        and (
            (side == "BUY" and initial_stop < entry < target and initial_stop <= stop < target)
            or (side == "SELL" and target < entry < initial_stop and target < stop <= initial_stop)
        )
    )
    if not geometry_valid:
        reasons.append("INVALID_SL_TP_GEOMETRY")

    # Trailing-stop state is part of the persisted protective state. A corrupt
    # high-water mark can move the next calculated stop, so never restore it
    # as active unless its direction agrees with the position.
    trailing_armed_raw = trade.get("paper_trailing_armed", False)
    if not isinstance(trailing_armed_raw, bool):
        reasons.append("TRAILING_ARMED_FLAG_INVALID")
        trailing_armed = False
    else:
        trailing_armed = trailing_armed_raw

    high_water_raw = trade.get("paper_trailing_high_water_price")
    high_water = _number(high_water_raw) if high_water_raw is not None else None
    if trailing_armed and high_water_raw is None:
        reasons.append("TRAILING_HIGH_WATER_MISSING")
    elif high_water_raw is not None:
        if high_water is None or high_water <= 0.0:
            reasons.append("TRAILING_HIGH_WATER_INVALID")
        elif entry is not None and entry > 0.0:
            if side == "BUY" and high_water < entry:
                reasons.append("TRAILING_HIGH_WATER_DIRECTION_MISMATCH")
            elif side == "SELL" and high_water > entry:
                reasons.append("TRAILING_HIGH_WATER_DIRECTION_MISMATCH")

    return {
        "valid": not reasons,
        "status": "VERIFIED" if not reasons else "REVIEW_REQUIRED",
        "order_id": order_id or None,
        "ticker": ticker or None,
        "remaining_shares": int(remaining) if remaining is not None and remaining > 0 else None,
        "original_shares": int(original) if original is not None and original > 0 else None,
        "partial_fills_verified": isinstance(fills_raw, list) and (
            (summary is not None and summary.get("complete") is True)
            or (summary is None and not ledger_truncated)
        ),
        "partial_ledger_truncated": ledger_truncated,
        "partial_fill_economics": partial_economics,
        "reasons": reasons,
    }


def audit_paper_restart_identity(
    journal_key: object, trade: Mapping[str, Any]
) -> dict[str, Any]:
    """Validate persisted identity and the restart-restore marker without coercion."""
    key = str(journal_key or "").strip()
    reasons: list[str] = []
    if not key:
        reasons.append("JOURNAL_KEY_MISSING")
    raw_id = trade.get("id")
    trade_id = str(raw_id or "").strip()
    if trade_id and key and trade_id != key:
        reasons.append("JOURNAL_TRADE_ID_MISMATCH")
    marker = trade.get("restored_after_restart")
    if marker is not None and not isinstance(marker, bool):
        reasons.append("RESTART_RESTORE_MARKER_INVALID")
    return {
        "valid": not reasons,
        "restored_after_restart": marker is True,
        "journal_key": key or None,
        "trade_id": trade_id or None,
        "reasons": reasons,
    }

