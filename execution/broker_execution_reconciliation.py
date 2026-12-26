"""Read-only reconciliation of imported broker execution reports with trade journals.
The adapter accepts normalized rows from an explicitly supplied report. It never
calls undocumented broker endpoints or infers identity from ticker/time.
"""
from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Iterable, Mapping
from typing import Any


def _text(row: Mapping[str, Any], *keys: str) -> str:
    for key in keys:
        value = row.get(key)
        if value is not None and str(value).strip():
            return str(value).strip()
    return ""


def _number(row: Mapping[str, Any], *keys: str) -> float | None:
    for key in keys:
        if key not in row:
            continue
        value = row.get(key)
        if isinstance(value, bool):
            return None
        try:
            number = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        return number if math.isfinite(number) else None
    return None


def normalize_broker_execution_report(rows: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """Normalize report rows, reject malformed/conflicting IDs and deduplicate repeats."""
    if rows is None or isinstance(rows, (str, bytes, Mapping)):
        return {
            "status": "REVIEW_REQUIRED", "executions": [], "accepted_count": 0,
            "duplicate_count": 0, "rejected_count": 1,
            "rejected": [{"row": None, "reason": "REPORT_ROWS_NOT_ITERABLE"}],
        }
    try:
        iterator = iter(rows)
    except TypeError:
        return {
            "status": "REVIEW_REQUIRED", "executions": [], "accepted_count": 0,
            "duplicate_count": 0, "rejected_count": 1,
            "rejected": [{"row": None, "reason": "REPORT_ROWS_NOT_ITERABLE"}],
        }
    executions: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []
    duplicates = 0
    by_execution_id: dict[str, dict[str, Any]] = {}
    conflicts: set[str] = set()
    for index, raw in enumerate(iterator):
        if not isinstance(raw, Mapping):
            rejected.append({"row": index, "reason": "ROW_NOT_AN_OBJECT"})
            continue
        execution_id = _text(raw, "execution_id", "exec_id", "trade_id", "fill_id")
        order_id = _text(raw, "order_id", "broker_order_id", "orderId")
        ticker = _text(raw, "ticker", "symbol", "security")
        side = _text(raw, "side", "operation").upper()
        leg = _text(raw, "leg", "order_leg").upper()
        quantity = _number(raw, "quantity_shares", "filled_quantity", "quantity", "qty")
        price = _number(raw, "price", "fill_price", "execution_price")
        commission = _number(raw, "commission_rub", "commission", "fee")
        reason = None
        if not execution_id or not order_id or not ticker:
            reason = "EXECUTION_OR_ORDER_IDENTITY_MISSING"
        elif side not in {"BUY", "SELL"}:
            reason = "EXECUTION_SIDE_INVALID"
        elif leg not in {"ENTRY", "EXIT"}:
            reason = "EXECUTION_LEG_INVALID"
        elif quantity is None or quantity <= 0.0:
            reason = "EXECUTION_QUANTITY_INVALID"
        elif price is None or price <= 0.0:
            reason = "EXECUTION_PRICE_INVALID"
        elif commission is None or commission < 0.0:
            reason = "EXECUTION_COMMISSION_INVALID"
        if reason:
            rejected.append({"row": index, "execution_id": execution_id or None, "reason": reason})
            continue
        normalized = {
            "execution_id": execution_id, "order_id": order_id, "ticker": ticker.upper(),
            "side": side, "leg": leg, "quantity_shares": quantity, "price": price,
            "commission_rub": commission,
            "timestamp": _text(raw, "timestamp", "executed_at") or None,
        }
        previous = by_execution_id.get(execution_id)
        if previous is not None:
            if previous == normalized:
                duplicates += 1
            else:
                conflicts.add(execution_id)
            continue
        by_execution_id[execution_id] = normalized
    for execution_id, row in by_execution_id.items():
        if execution_id not in conflicts:
            executions.append(row)
    for execution_id in sorted(conflicts):
        rejected.append({"execution_id": execution_id, "reason": "EXECUTION_ID_CONFLICT"})
    executions.sort(key=lambda item: (item["order_id"], item["execution_id"]))
    return {
        "status": "REVIEW_REQUIRED" if rejected else "NORMALIZED",
        "executions": executions, "accepted_count": len(executions),
        "duplicate_count": duplicates, "rejected_count": len(rejected), "rejected": rejected,
    }


def _order_ids(trade: Mapping[str, Any], leg: str) -> set[str]:
    plural = trade.get(f"{leg.lower()}_broker_order_ids")
    values = plural if isinstance(plural, (list, tuple, set)) else []
    singular = trade.get(f"{leg.lower()}_broker_order_id")
    return {
        str(value).strip() for value in [*values, singular]
        if value is not None and str(value).strip()
    }


def _trade_quantities(trade: Mapping[str, Any]) -> tuple[float | None, float | None, str]:
    """Return original entry shares, realized exit shares and normalized journal state."""
    state = _text(trade, "status").upper()
    remaining = _number(trade, "volume", "quantity_shares")
    realized = _number(trade, "realized_exit_quantity_shares")
    # OPEN.volume is the remaining position, not the original entry size.
    # Never silently reinterpret it as original_volume: doing so can make a
    # legacy partially-exited position look like a zero-exit position.
    original = _number(trade, "original_volume", "quantity_shares")
    if state == "CLOSED" and original is None:
        original = _number(trade, "volume", "quantity_shares")
    if state == "OPEN":
        if realized is None and original is not None and remaining is not None:
            realized = max(0.0, original - remaining)
        if original is None and realized is not None and remaining is not None:
            original = remaining + realized
    elif state == "CLOSED" and realized is None:
        realized = original
    return original, realized, state


def reconcile_broker_executions(
    trades: Iterable[Mapping[str, Any]],
    report: Mapping[str, Any],
    *,
    quantity_tolerance_shares: float = 0.0,
    price_tolerance_rub: float = 0.01,
    commission_tolerance_rub: float = 0.03,
) -> dict[str, Any]:
    """Reconcile open, partially exited and closed trades by exact broker order IDs.

    OPEN trades expect entry executions for original_volume and exit executions
    only for realized_exit_quantity_shares. CLOSED trades expect both legs to
    cover the original position. Fee checks include commissions allocated to
    prior partial exits as well as remaining/final fee fields.
    """
    tolerances = (
        quantity_tolerance_shares, price_tolerance_rub, commission_tolerance_rub
    )
    if any(
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(float(value))
        or float(value) < 0.0
        for value in tolerances
    ):
        return {
            "status": "REVIEW_REQUIRED", "matched_trades": 0, "unmatched_trades": 0,
            "unmatched_report_orders": 0, "trades": [],
            "reasons": ["RECONCILIATION_TOLERANCE_INVALID"],
        }

    executions = report.get("executions")
    if not isinstance(executions, list):
        return {
            "status": "REVIEW_REQUIRED", "matched_trades": 0, "unmatched_trades": 0,
            "unmatched_report_orders": 0, "trades": [], "reasons": ["BROKER_REPORT_NOT_NORMALIZED"],
        }
    report_errors: list[str] = []
    report_status = _text(report, "status").upper()
    if report_status and report_status not in {"NORMALIZED", "REVIEW_REQUIRED"}:
        report_errors.append("BROKER_REPORT_STATUS_INVALID")
    rejected_count = report.get("rejected_count", 0)
    if isinstance(rejected_count, bool) or not isinstance(rejected_count, int) or rejected_count < 0:
        report_errors.append("BROKER_REPORT_REJECTION_COUNT_INVALID")
        rejected_count = 0
    accepted_count = report.get("accepted_count")
    if accepted_count is not None and (
        isinstance(accepted_count, bool) or not isinstance(accepted_count, int)
        or accepted_count != len(executions)
    ):
        report_errors.append("BROKER_REPORT_ACCEPTED_COUNT_MISMATCH")

    by_order: dict[str, list[Mapping[str, Any]]] = defaultdict(list)
    seen_execution_ids: set[str] = set()
    for row in executions:
        if not isinstance(row, Mapping):
            report_errors.append("BROKER_EXECUTION_ROW_INVALID")
            continue
        execution_id = _text(row, "execution_id")
        order_id = _text(row, "order_id")
        ticker = _text(row, "ticker")
        side = _text(row, "side").upper()
        leg = _text(row, "leg").upper()
        quantity = _number(row, "quantity_shares")
        price = _number(row, "price")
        commission = _number(row, "commission_rub")
        if (
            not execution_id or not order_id or not ticker
            or side not in {"BUY", "SELL"} or leg not in {"ENTRY", "EXIT"}
            or quantity is None or quantity <= 0.0
            or price is None or price <= 0.0
            or commission is None or commission < 0.0
        ):
            report_errors.append("BROKER_EXECUTION_ROW_INVALID")
            continue
        if execution_id in seen_execution_ids:
            report_errors.append("BROKER_EXECUTION_ID_DUPLICATED")
            continue
        seen_execution_ids.add(execution_id)
        by_order[order_id].append(row)

    if report_status == "REVIEW_REQUIRED" and rejected_count == 0:
        report_errors.append("BROKER_REPORT_STATUS_INCONSISTENT")
    if report_errors:
        return {
            "status": "REVIEW_REQUIRED", "matched_trades": 0, "unmatched_trades": 0,
            "unmatched_report_orders": 0, "trades": [], "reasons": sorted(set(report_errors)),
        }

    try:
        trade_rows = list(trades)
    except TypeError:
        return {
            "status": "REVIEW_REQUIRED", "matched_trades": 0, "unmatched_trades": 0,
            "unmatched_report_orders": 0, "trades": [], "reasons": ["TRADE_JOURNAL_NOT_ITERABLE"],
        }
    if any(not isinstance(trade, Mapping) for trade in trade_rows):
        return {
            "status": "REVIEW_REQUIRED", "matched_trades": 0, "unmatched_trades": 0,
            "unmatched_report_orders": 0, "trades": [], "reasons": ["TRADE_JOURNAL_ROW_INVALID"],
        }
    order_owners: dict[str, set[tuple[int, str]]] = defaultdict(set)
    for trade_index, trade in enumerate(trade_rows):
        if isinstance(trade, Mapping):
            for leg in ("entry", "exit"):
                for broker_order_id in _order_ids(trade, leg):
                    order_owners[broker_order_id].add((trade_index, leg))
    reused_order_ids = {order_id for order_id, owners in order_owners.items() if len(owners) > 1}

    output: list[dict[str, Any]] = []
    used_orders: set[str] = set()
    for trade in trade_rows:
        if not isinstance(trade, Mapping):
            continue
        entry_ids = _order_ids(trade, "entry")
        exit_ids = _order_ids(trade, "exit")
        reasons: list[str] = []
        if (entry_ids | exit_ids) & reused_order_ids:
            reasons.append("BROKER_ORDER_ID_REUSED")

        expected_entry_qty, expected_exit_qty, state = _trade_quantities(trade)
        if state not in {"OPEN", "CLOSED"}:
            reasons.append("TRADE_STATUS_UNSUPPORTED")
        if expected_entry_qty is None or expected_entry_qty <= 0.0:
            reasons.append("TRADE_ENTRY_QUANTITY_MISSING")
        if expected_exit_qty is None:
            reasons.append("TRADE_EXIT_QUANTITY_MISSING")
        elif expected_exit_qty < 0.0:
            reasons.append("TRADE_EXIT_QUANTITY_INVALID")
        if state == "OPEN":
            remaining_qty = _number(trade, "volume", "quantity_shares")
            if expected_entry_qty is not None and remaining_qty is not None:
                if remaining_qty < 0.0 or remaining_qty > expected_entry_qty + quantity_tolerance_shares:
                    reasons.append("OPEN_TRADE_REMAINING_QUANTITY_INVALID")
                elif expected_exit_qty is not None and abs(
                    (expected_entry_qty - remaining_qty) - expected_exit_qty
                ) > quantity_tolerance_shares:
                    reasons.append("OPEN_TRADE_EXIT_QUANTITY_GEOMETRY_MISMATCH")
        if not entry_ids:
            reasons.append("ENTRY_BROKER_ORDER_ID_MISSING")
        if expected_exit_qty is not None and expected_exit_qty > 0.0 and not exit_ids:
            reasons.append("EXIT_BROKER_ORDER_ID_MISSING")
        if expected_exit_qty == 0.0 and exit_ids:
            reasons.append("UNFILLED_OR_PENDING_EXIT_ORDER_REQUIRES_REVIEW")

        entry_rows = [row for order_id in entry_ids for row in by_order.get(order_id, [])]
        exit_rows = [row for order_id in exit_ids for row in by_order.get(order_id, [])]
        used_orders.update(entry_ids | exit_ids)

        ticker = _text(trade, "ticker").upper()
        trade_side = _text(trade, "side").upper()
        expected_sides = (
            {"ENTRY": trade_side, "EXIT": "SELL" if trade_side == "BUY" else "BUY"}
            if trade_side in {"BUY", "SELL"} else {}
        )
        for leg, rows in (("ENTRY", entry_rows), ("EXIT", exit_rows)):
            if rows and any(
                _text(row, "ticker").upper() != ticker
                or _text(row, "leg").upper() != leg
                or _text(row, "side").upper() != expected_sides.get(leg)
                for row in rows
            ):
                reasons.append(f"{leg}_BROKER_REPORT_IDENTITY_MISMATCH")

        def totals(rows: list[Mapping[str, Any]]) -> tuple[float, float | None, float]:
            quantity = sum(float(row["quantity_shares"]) for row in rows)
            notional = sum(float(row["quantity_shares"]) * float(row["price"]) for row in rows)
            fee = sum(float(row["commission_rub"]) for row in rows)
            return quantity, (notional / quantity if quantity > 0 else None), fee

        entry_qty, entry_avg, entry_fee = totals(entry_rows)
        exit_qty, exit_avg, exit_fee = totals(exit_rows)
        expected_entry_price = _number(trade, "entry_price")
        expected_exit_price = _number(trade, "exit_price")
        if expected_exit_price is None:
            realized_notional = _number(trade, "realized_exit_notional_rub")
            if realized_notional is not None and expected_exit_qty and expected_exit_qty > 0.0:
                expected_exit_price = realized_notional / expected_exit_qty

        def fee_detail(*keys: str) -> tuple[bool, float | None, bool]:
            present = [key for key in keys if key in trade]
            if not present:
                return False, None, True
            values = [_number(trade, key) for key in present]
            if any(value is None or value < 0.0 for value in values):
                return True, None, False
            return True, sum(value for value in values if value is not None), True

        has_entry_fee_detail, expected_entry_fee, entry_fee_reference_valid = fee_detail(
            "realized_entry_commission_rub", "entry_commission_rub"
        )
        has_exit_fee_detail, expected_exit_fee, exit_fee_reference_valid = fee_detail(
            "realized_exit_commission_rub", "exit_commission_rub"
        )
        if not entry_fee_reference_valid:
            reasons.append("ENTRY_COMMISSION_REFERENCE_INVALID")
        if not exit_fee_reference_valid:
            reasons.append("EXIT_COMMISSION_REFERENCE_INVALID")

        total_fee_present = "total_commission_rub" in trade
        expected_total_fee = _number(trade, "total_commission_rub")
        if total_fee_present and (
            expected_total_fee is None or expected_total_fee < 0.0
        ):
            reasons.append("TOTAL_COMMISSION_REFERENCE_INVALID")
            expected_total_fee = None
        elif not total_fee_present:
            # An open position with no realized exits has incurred entry fees
            # only. Once any quantity has exited, both fee legs are required
            # before the journal total can serve as a complete reference.
            if expected_exit_qty == 0.0 and has_entry_fee_detail:
                if expected_entry_fee is not None:
                    expected_total_fee = expected_entry_fee
            elif (
                expected_exit_qty is not None and expected_exit_qty > 0.0
                and has_entry_fee_detail and has_exit_fee_detail
            ):
                if expected_entry_fee is not None and expected_exit_fee is not None:
                    expected_total_fee = expected_entry_fee + expected_exit_fee

        # A broker report cannot be VERIFIED against journal fields that are
        # absent. Quantity-only agreement is not a complete execution audit.
        if expected_entry_price is None:
            reasons.append("ENTRY_PRICE_REFERENCE_MISSING")
        if expected_exit_qty is not None and expected_exit_qty > 0.0 and expected_exit_price is None:
            reasons.append("EXIT_PRICE_REFERENCE_MISSING")
        if expected_total_fee is None:
            reasons.append("COMMISSION_REFERENCE_MISSING")

        broker_realized_gross_pnl = None
        expected_realized_gross_pnl = None
        if (
            expected_exit_qty is not None and expected_exit_qty > 0.0
            and entry_avg is not None and exit_avg is not None
        ):
            direction = 1.0 if trade_side == "BUY" else -1.0
            if trade_side in {"BUY", "SELL"}:
                broker_realized_gross_pnl = (
                    exit_avg - entry_avg
                ) * exit_qty * direction
        gross_reference_keys = (
            ("realized_gross_pnl_rub", "gross_pnl")
            if state == "CLOSED"
            else ("realized_gross_pnl_rub",)
        )
        expected_realized_gross_pnl = _number(trade, *gross_reference_keys)
        if (
            broker_realized_gross_pnl is not None
            and expected_realized_gross_pnl is not None
        ):
            realized_gross_delta = broker_realized_gross_pnl - expected_realized_gross_pnl
        else:
            realized_gross_delta = None

        comparisons: dict[str, Any] = {
            "entry_quantity_delta_shares": entry_qty - expected_entry_qty if expected_entry_qty is not None else None,
            "exit_quantity_delta_shares": exit_qty - expected_exit_qty if expected_exit_qty is not None else None,
            "entry_average_price_delta_rub": entry_avg - expected_entry_price if entry_avg is not None and expected_entry_price is not None else None,
            "exit_average_price_delta_rub": exit_avg - expected_exit_price if exit_avg is not None and expected_exit_price is not None else None,
            "entry_commission_delta_rub": entry_fee - expected_entry_fee if expected_entry_fee is not None else None,
            "exit_commission_delta_rub": exit_fee - expected_exit_fee if expected_exit_fee is not None else None,
            "commission_delta_rub": entry_fee + exit_fee - expected_total_fee if expected_total_fee is not None else None,
            "realized_gross_pnl_delta_rub": realized_gross_delta,
        }
        if not entry_rows:
            reasons.append("ENTRY_BROKER_EXECUTIONS_MISSING")
        if expected_exit_qty is not None and expected_exit_qty > 0.0 and not exit_rows:
            reasons.append("EXIT_BROKER_EXECUTIONS_MISSING")
        if expected_exit_qty == 0.0 and exit_rows:
            reasons.append("UNEXPECTED_EXIT_EXECUTIONS")
        for key in ("entry_quantity_delta_shares", "exit_quantity_delta_shares"):
            delta = comparisons[key]
            if delta is not None and abs(delta) > quantity_tolerance_shares:
                reasons.append(key.upper() + "_MISMATCH")
        for key in ("entry_average_price_delta_rub", "exit_average_price_delta_rub"):
            delta = comparisons[key]
            if delta is not None and abs(delta) > price_tolerance_rub:
                reasons.append(key.upper() + "_MISMATCH")
        entry_fee_delta = comparisons["entry_commission_delta_rub"]
        if entry_rows and entry_fee_delta is not None and abs(entry_fee_delta) > commission_tolerance_rub:
            reasons.append("ENTRY_BROKER_COMMISSION_MISMATCH")
        exit_fee_delta = comparisons["exit_commission_delta_rub"]
        if exit_rows and exit_fee_delta is not None and abs(exit_fee_delta) > commission_tolerance_rub:
            reasons.append("EXIT_BROKER_COMMISSION_MISMATCH")
        total_fee_delta = comparisons["commission_delta_rub"]
        if total_fee_delta is not None and (entry_rows or exit_rows) and abs(total_fee_delta) > commission_tolerance_rub:
            reasons.append("BROKER_COMMISSION_MISMATCH")
        if (
            realized_gross_delta is not None
            and abs(realized_gross_delta) > price_tolerance_rub * max(1.0, exit_qty)
        ):
            reasons.append("BROKER_REALIZED_GROSS_PNL_MISMATCH")

        # Net PnL is checked only when the journal explicitly records the
        # entry-fee portion allocated to the realized exits. For OPEN trades,
        # entry_commission_rub can include fees belonging to the still-open
        # quantity, so using it here would overstate realized costs.
        if state == "OPEN":
            allocated_entry_fee = _number(trade, "realized_entry_commission_rub")
            journal_realized_net = _number(trade, "realized_net_pnl_rub")
        else:
            allocated_entry_fee = _number(
                trade, "realized_entry_commission_rub", "entry_commission_rub"
            )
            journal_realized_net = _number(
                trade, "realized_net_pnl_rub", "pnl"
            )
        broker_realized_net_pnl = None
        realized_net_delta = None
        if (
            broker_realized_gross_pnl is not None
            and allocated_entry_fee is not None and allocated_entry_fee >= 0.0
            and journal_realized_net is not None
            and expected_exit_qty is not None and expected_exit_qty > 0.0
        ):
            broker_realized_net_pnl = (
                broker_realized_gross_pnl - allocated_entry_fee - exit_fee
            )
            realized_net_delta = broker_realized_net_pnl - journal_realized_net
            net_tolerance = (
                price_tolerance_rub * max(1.0, exit_qty)
                + commission_tolerance_rub
            )
            if abs(realized_net_delta) > net_tolerance:
                reasons.append("BROKER_REALIZED_NET_PNL_MISMATCH")

        comparisons["realized_net_pnl_delta_rub"] = realized_net_delta

        output.append({
            "trade_id": _text(trade, "id"), "ticker": ticker, "journal_state": state,
            "status": "VERIFIED" if not reasons else "REVIEW_REQUIRED",
            "entry_execution_count": len(entry_rows), "exit_execution_count": len(exit_rows),
            "broker_entry_quantity_shares": entry_qty, "broker_exit_quantity_shares": exit_qty,
            "expected_entry_quantity_shares": expected_entry_qty,
            "expected_realized_exit_quantity_shares": expected_exit_qty,
            "broker_entry_average_price": entry_avg, "broker_exit_average_price": exit_avg,
            "broker_entry_commission_rub": round(entry_fee, 6),
            "broker_exit_commission_rub": round(exit_fee, 6),
            "broker_commission_rub": round(entry_fee + exit_fee, 6),
            "broker_realized_gross_pnl_rub": (
                round(broker_realized_gross_pnl, 6)
                if broker_realized_gross_pnl is not None else None
            ),
            "journal_realized_gross_pnl_rub": expected_realized_gross_pnl,
            "broker_realized_net_pnl_rub": (
                round(broker_realized_net_pnl, 6)
                if broker_realized_net_pnl is not None else None
            ),
            "journal_realized_net_pnl_rub": journal_realized_net,
            "comparisons": comparisons, "reasons": reasons,
        })

    report_orders = set(by_order)
    unmatched_orders = sorted(report_orders - used_orders)
    matched = sum(row["status"] == "VERIFIED" for row in output)
    report_has_rejections = bool(rejected_count)
    return {
        "status": (
            "VERIFIED"
            if output and matched == len(output) and not unmatched_orders and not report_has_rejections
            else "REVIEW_REQUIRED"
        ),
        "matched_trades": matched,
        "unmatched_trades": sum(row["status"] != "VERIFIED" for row in output),
        "unmatched_report_orders": len(unmatched_orders),
        "unmatched_order_ids": unmatched_orders,
        "reused_broker_order_ids": sorted(reused_order_ids),
        "trades": output,
        "reasons": (
            (["UNMATCHED_BROKER_REPORT_ORDERS"] if unmatched_orders else [])
            + (["BROKER_REPORT_CONTAINS_REJECTED_ROWS"] if report_has_rejections else [])
        ),
        "note": "Exact broker order IDs only; ticker/time proximity is never used to infer a match.",
    }
