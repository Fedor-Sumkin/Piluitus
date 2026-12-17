"""Read-only reconciliation of durable futures PAPER state against an external account snapshot.

No broker client is imported here. A provider adapter must supply a complete,
timestamped snapshot in normalized contract units before this comparison runs.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from math import isfinite
from typing import Mapping

from futures.portfolio_state import FuturesPaperStateStore


@dataclass(frozen=True, slots=True)
class ExternalPosition:
    symbol: str
    side: str
    quantity: int


@dataclass(frozen=True, slots=True)
class ExternalOrder:
    order_id: str
    symbol: str
    side: str
    quantity: int
    filled_quantity: int
    status: str


@dataclass(frozen=True, slots=True)
class FuturesAccountSnapshot:
    source: str
    observed_at: datetime
    complete: bool
    positions: tuple[ExternalPosition, ...]
    orders: tuple[ExternalOrder, ...]
    reasons: tuple[str, ...] = ()
    # Set only by a provider adapter that queried both resources under one account-scoped ID.
    account_id: str | None = None
    excluded_position_count: int = 0
    excluded_order_count: int = 0
    excluded_mics: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class FuturesAccountReconciliation:
    consistent: bool
    trusted: bool
    reasons: tuple[str, ...]
    observed_at: datetime | None


def _full_contract_symbol(value: object) -> str:
    """Require an explicit ticker@MIC identity; never infer an exchange."""
    symbol = str(value or "").strip().upper()
    if (
        not symbol
        or symbol.count("@") != 1
        or any(character.isspace() for character in symbol)
    ):
        raise ValueError("contract symbol must include an explicit MIC")
    ticker, mic = symbol.split("@", 1)
    if not ticker or not mic:
        raise ValueError("contract symbol must include an explicit MIC")
    return symbol


def _position_map(items: tuple[ExternalPosition, ...]) -> dict[str, tuple[str, int]]:
    result: dict[str, tuple[str, int]] = {}
    for item in items:
        if not isinstance(item, ExternalPosition):
            raise ValueError("invalid external position record")
        symbol = _full_contract_symbol(item.symbol)
        if item.side not in {"BUY", "SELL"}:
            raise ValueError("invalid external position identity or side")
        if isinstance(item.quantity, bool) or not isinstance(item.quantity, int) or item.quantity <= 0:
            raise ValueError("external position quantity must be a positive integer")
        if symbol in result:
            raise ValueError(f"duplicate external position: {symbol}")
        result[symbol] = (item.side, item.quantity)
    return result


def _order_map(items: tuple[ExternalOrder, ...]) -> dict[str, tuple[str, str, int, int, str]]:
    result: dict[str, tuple[str, str, int, int, str]] = {}
    for item in items:
        if not isinstance(item, ExternalOrder):
            raise ValueError("invalid external order record")
        order_id = str(item.order_id or "").strip()
        symbol = _full_contract_symbol(item.symbol)
        if not order_id or item.side not in {"BUY", "SELL"}:
            raise ValueError("invalid external order identity or side")
        if (isinstance(item.quantity, bool) or not isinstance(item.quantity, int)
                or item.quantity <= 0 or isinstance(item.filled_quantity, bool)
                or not isinstance(item.filled_quantity, int)
                or not 0 <= item.filled_quantity <= item.quantity):
            raise ValueError("invalid external order quantities")
        if order_id in result:
            raise ValueError(f"duplicate external order: {order_id}")
        status = str(item.status or "").strip().upper()
        if status not in FuturesPaperStateStore.ORDER_STATUSES:
            raise ValueError(f"unsupported external order status: {status or 'MISSING'}")
        result[order_id] = (
            symbol, item.side, item.quantity, item.filled_quantity, status
        )
    return result


def reconcile_futures_account(
    *,
    store: FuturesPaperStateStore,
    snapshot: FuturesAccountSnapshot,
    now: datetime,
    max_snapshot_age_seconds: float = 10.0,
    expected_account_id: str | None = None,
) -> FuturesAccountReconciliation:
    """Compare local positions and all known orders; incomplete/stale snapshots fail closed."""
    if not isinstance(snapshot, FuturesAccountSnapshot):
        return FuturesAccountReconciliation(
            consistent=False,
            trusted=False,
            reasons=("SNAPSHOT_INVALID:SNAPSHOT_TYPE",),
            observed_at=None,
        )

    # Preserve adapter-level diagnostics: an incomplete provider response must
    # remain explainable all the way to the UI and durable audit history.
    reasons: list[str] = []
    raw_reasons = snapshot.reasons
    if isinstance(raw_reasons, (tuple, list)):
        for reason in raw_reasons:
            if isinstance(reason, str) and reason.strip():
                if reason.strip() not in reasons:
                    reasons.append(reason.strip())
            else:
                reasons.append("SNAPSHOT_INVALID:REASON_ENTRY")
    else:
        reasons.append("SNAPSHOT_INVALID:REASONS_COLLECTION")

    source = snapshot.source if isinstance(snapshot.source, str) else ""
    if not source.strip():
        reasons.append("SNAPSHOT_SOURCE_MISSING")
    if expected_account_id is not None:
        expected_id = str(expected_account_id or "").strip()
        observed_id = str(snapshot.account_id or "").strip()
        if not expected_id:
            reasons.append("ACCOUNT_ID_EXPECTED_MISSING")
        elif not observed_id:
            reasons.append("SNAPSHOT_ACCOUNT_ID_MISSING")
        elif observed_id != expected_id:
            reasons.append("SNAPSHOT_ACCOUNT_ID_MISMATCH")
    if (not isinstance(max_snapshot_age_seconds, (int, float))
            or isinstance(max_snapshot_age_seconds, bool)
            or not isfinite(max_snapshot_age_seconds)
            or max_snapshot_age_seconds < 0):
        reasons.append("SNAPSHOT_INVALID:MAX_AGE_LIMIT")
        max_age_valid = False
    else:
        max_age_valid = True
    if (not isinstance(snapshot.observed_at, datetime)
            or not isinstance(now, datetime)
            or snapshot.observed_at.tzinfo is None or now.tzinfo is None):
        reasons.append("SNAPSHOT_TIMEZONE_MISSING")
        observed = None
    else:
        observed = snapshot.observed_at.astimezone(timezone.utc)
        age = (now.astimezone(timezone.utc) - observed).total_seconds()
        if age < -1.0:
            reasons.append("SNAPSHOT_FROM_FUTURE")
        elif max_age_valid and age > max_snapshot_age_seconds:
            reasons.append("SNAPSHOT_STALE")
    if not isinstance(snapshot.complete, bool):
        reasons.append("SNAPSHOT_INVALID:COMPLETE_FLAG")
    elif not snapshot.complete:
        reasons.append("SNAPSHOT_INCOMPLETE")

    positions_shape_valid = isinstance(snapshot.positions, tuple)
    orders_shape_valid = isinstance(snapshot.orders, tuple)
    if not positions_shape_valid:
        reasons.append("SNAPSHOT_INVALID:POSITIONS_COLLECTION")
    if not orders_shape_valid:
        reasons.append("SNAPSHOT_INVALID:ORDERS_COLLECTION")

    snapshot_records_valid = (
        positions_shape_valid and orders_shape_valid and snapshot.complete is True
    )
    external_positions: dict[str, tuple[str, int]] = {}
    external_orders: dict[str, tuple[str, str, int, int, str]] = {}
    if positions_shape_valid:
        try:
            external_positions = _position_map(snapshot.positions)
        except ValueError as exc:
            snapshot_records_valid = False
            reasons.append(f"SNAPSHOT_INVALID:{exc}")
    if orders_shape_valid:
        try:
            external_orders = _order_map(snapshot.orders)
        except ValueError as exc:
            snapshot_records_valid = False
            reasons.append(f"SNAPSHOT_INVALID:{exc}")

    # An incomplete or malformed broker response is not a usable comparison
    # baseline. Do not turn unavailable entries into fake "missing at broker"
    # differences against otherwise valid local PAPER state.
    if snapshot_records_valid:
        local_positions = {
            position.symbol: (position.side, position.quantity)
            for position in store.list_positions()
        }
        for symbol in sorted(set(local_positions) | set(external_positions)):
            if local_positions.get(symbol) != external_positions.get(symbol):
                reasons.append(
                    f"POSITION_MISMATCH:{symbol}:local={local_positions.get(symbol)}:"
                    f"external={external_positions.get(symbol)}"
                )

        local_orders = {order.order_id: order for order in store.list_orders()}
        for order_id in sorted(set(local_orders) | set(external_orders)):
            local = local_orders.get(order_id)
            external = external_orders.get(order_id)
            if local is None:
                reasons.append(f"EXTERNAL_ORPHAN_ORDER:{order_id}")
                continue
            if external is None:
                if local.status not in store.TERMINAL_ORDER_STATUSES:
                    reasons.append(f"LOCAL_ORDER_MISSING_EXTERNALLY:{order_id}")
                continue
            local_tuple = (
                local.symbol, local.side, local.quantity, local.filled_quantity, local.status
            )
            if local_tuple != external:
                reasons.append(
                    f"ORDER_MISMATCH:{order_id}:local={local_tuple}:external={external}"
                )

    trusted = not raw_reasons and not any(
        reason in {
            "SNAPSHOT_SOURCE_MISSING", "SNAPSHOT_TIMEZONE_MISSING",
            "SNAPSHOT_FROM_FUTURE", "SNAPSHOT_STALE", "SNAPSHOT_INCOMPLETE",
            "ACCOUNT_ID_EXPECTED_MISSING", "SNAPSHOT_ACCOUNT_ID_MISSING",
            "SNAPSHOT_ACCOUNT_ID_MISMATCH",
        }
        or reason.startswith("SNAPSHOT_INVALID:")
        for reason in reasons
    )
    return FuturesAccountReconciliation(
        consistent=not reasons,
        trusted=trusted,
        reasons=tuple(reasons),
        observed_at=observed,
    )
