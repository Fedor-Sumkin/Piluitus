"""Read-only Finam account snapshot adapter for futures reconciliation.

Only GET endpoints are used. Account positions include theoretical exposure from
active unfilled orders, so active remaining quantities are removed before the
snapshot is compared with the durable position ledger.
"""
from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from collections.abc import Iterable
from typing import Any

from futures.reconciliation import (
    ExternalOrder,
    ExternalPosition,
    FuturesAccountSnapshot,
)


_ORDER_STATUS_MAP = {
    "ORDER_STATUS_NEW": ("NEW", True),
    "ORDER_STATUS_PENDING_NEW": ("NEW", True),
    "ORDER_STATUS_PARTIALLY_FILLED": ("PARTIAL", True),
    "ORDER_STATUS_PENDING_CANCEL": ("CANCEL_PENDING", True),
    "ORDER_STATUS_SUSPENDED": ("WORKING", True),
    "ORDER_STATUS_FORWARDING": ("WORKING", True),
    "ORDER_STATUS_WAIT": ("WORKING", True),
    "ORDER_STATUS_WATCHING": ("WORKING", True),
    "ORDER_STATUS_DONE_FOR_DAY": ("WORKING", True),
    "ORDER_STATUS_LINK_WAIT": ("WORKING", True),
    "ORDER_STATUS_SL_GUARD_TIME": ("WORKING", True),
    "ORDER_STATUS_SL_FORWARDING": ("WORKING", True),
    "ORDER_STATUS_TP_GUARD_TIME": ("WORKING", True),
    "ORDER_STATUS_TP_FORWARDING": ("WORKING", True),
    "ORDER_STATUS_TP_CORRECTION": ("WORKING", True),
    "ORDER_STATUS_TP_CORR_GUARD_TIME": ("WORKING", True),
    "ORDER_STATUS_FILLED": ("FILLED", False),
    "ORDER_STATUS_EXECUTED": ("FILLED", False),
    "ORDER_STATUS_SL_EXECUTED": ("FILLED", False),
    "ORDER_STATUS_TP_EXECUTED": ("FILLED", False),
    "ORDER_STATUS_CANCELED": ("CANCELLED", False),
    "ORDER_STATUS_REPLACED": ("CANCELLED", False),
    "ORDER_STATUS_REJECTED": ("REJECTED", False),
    "ORDER_STATUS_DENIED_BY_BROKER": ("REJECTED", False),
    "ORDER_STATUS_REJECTED_BY_EXCHANGE": ("REJECTED", False),
    "ORDER_STATUS_FAILED": ("REJECTED", False),
    "ORDER_STATUS_EXPIRED": ("EXPIRED", False),
    "ORDER_STATUS_DISABLED": ("CANCELLED", False),
}
_SIDE_MAP = {"SIDE_BUY": "BUY", "SIDE_SELL": "SELL"}


class FinamSnapshotError(ValueError):
    """Raised when a Finam response cannot be normalized without guessing."""


class FinamSessionChangedError(FinamSnapshotError):
    """Raised when the authenticated session rotates during a multi-request snapshot."""


def _decimal_field(value: Any, field: str) -> Decimal:
    if isinstance(value, dict):
        value = value.get("value")
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise FinamSnapshotError(f"{field}_INVALID") from None
    if not result.is_finite():
        raise FinamSnapshotError(f"{field}_NON_FINITE")
    return result


def _integer_quantity(value: Any, field: str, *, allow_zero: bool = True) -> int:
    amount = _decimal_field(value, field)
    if amount != amount.to_integral_value() or amount < 0 or (not allow_zero and amount == 0):
        raise FinamSnapshotError(f"{field}_NOT_INTEGER_CONTRACTS")
    return int(amount)


def _exact_finam_symbol(value: Any, field: str) -> tuple[str, str]:
    """Require the full Finam ticker@MIC identity for account positions/orders."""
    symbol = str(value or "").strip().upper()
    if symbol.count("@") != 1 or any(character.isspace() for character in symbol):
        raise FinamSnapshotError(f"{field}_MIC_REQUIRED")
    ticker, mic = symbol.split("@", 1)
    if not ticker or not mic:
        raise FinamSnapshotError(f"{field}_MIC_REQUIRED")
    return symbol, mic


def _allowed_mic_set(values: Iterable[str]) -> frozenset[str]:
    if isinstance(values, str):
        raw_values = (values,)
    else:
        try:
            raw_values = tuple(values)
        except TypeError:
            raise FinamSnapshotError("ALLOWED_MICS_INVALID") from None
    normalized = set()
    for raw in raw_values:
        if not isinstance(raw, str):
            raise FinamSnapshotError("ALLOWED_MICS_INVALID")
        value = raw.strip().upper()
        if not value or any(character.isspace() for character in value):
            raise FinamSnapshotError("ALLOWED_MICS_INVALID")
        normalized.add(value)
    if not normalized:
        raise FinamSnapshotError("ALLOWED_MICS_REQUIRED")
    return frozenset(normalized)


def _unwrap(payload: dict[str, Any]) -> dict[str, Any]:
    nested = payload.get("account")
    return nested if isinstance(nested, dict) else payload


def _declared_ids(
    payload: dict[str, Any],
    *,
    include_generic_id: bool,
    inspect_positions: bool = False,
    inspect_orders: bool = False,
) -> tuple[list[str], list[str]]:
    values: list[str] = []
    issues: list[str] = []

    def collect(record: Any, *, allow_id: bool, label: str) -> None:
        if not isinstance(record, dict):
            return
        keys = ("account_id", "id") if allow_id else ("account_id",)
        for key in keys:
            if key not in record or record[key] is None:
                continue
            raw = record[key]
            if isinstance(raw, bool) or not isinstance(raw, (str, int)):
                issues.append(f"ACCOUNT_ID_INVALID:{label}")
                continue
            normalized = str(raw).strip()
            if not normalized:
                issues.append(f"ACCOUNT_ID_EMPTY:{label}")
                continue
            values.append(normalized)

    collect(payload, allow_id=include_generic_id, label="RESPONSE")
    nested = payload.get("account")
    if isinstance(nested, dict):
        collect(nested, allow_id=True, label="NESTED_ACCOUNT")

    if inspect_positions:
        raw_positions = _unwrap(payload).get("positions")
        if isinstance(raw_positions, list):
            for index, raw_position in enumerate(raw_positions):
                if not isinstance(raw_position, dict):
                    continue
                collect(raw_position, allow_id=False, label=f"POSITION_{index}")
                nested_account = raw_position.get("account")
                if isinstance(nested_account, dict):
                    collect(nested_account, allow_id=True, label=f"POSITION_{index}_ACCOUNT")

    if inspect_orders:
        raw_orders = payload.get("orders")
        if isinstance(raw_orders, list):
            for index, raw_order in enumerate(raw_orders):
                if not isinstance(raw_order, dict):
                    continue
                collect(raw_order, allow_id=False, label=f"ORDER_{index}")
                nested_order = raw_order.get("order")
                if isinstance(nested_order, dict):
                    collect(nested_order, allow_id=False, label=f"ORDER_{index}_BODY")
                nested_sltp_order = raw_order.get("sltp_order")
                if isinstance(nested_sltp_order, dict):
                    collect(
                        nested_sltp_order,
                        allow_id=False,
                        label=f"ORDER_{index}_SLTP",
                    )
                nested_account = raw_order.get("account")
                if isinstance(nested_account, dict):
                    collect(nested_account, allow_id=True, label=f"ORDER_{index}_ACCOUNT")

    return values, issues


def _account_scope_reasons(
    *,
    account_payload: dict[str, Any],
    orders_payload: dict[str, Any],
    expected_account_id: str,
) -> tuple[str, ...]:
    reasons: list[str] = []
    checks = (
        (
            "ACCOUNT_RESPONSE",
            *_declared_ids(account_payload, include_generic_id=True, inspect_positions=True),
        ),
        (
            "ORDERS_RESPONSE",
            *_declared_ids(orders_payload, include_generic_id=False, inspect_orders=True),
        ),
    )
    for source, declared_ids, issues in checks:
        reasons.extend(issues)
        if any(value != expected_account_id for value in declared_ids):
            reasons.append(f"ACCOUNT_ID_MISMATCH:{source}")
    return tuple(dict.fromkeys(reasons))


def build_finam_account_snapshot(
    *,
    account_payload: dict[str, Any],
    orders_payload: dict[str, Any],
    observed_at: datetime | None = None,
    account_id: str | None = None,
    allowed_mics: Iterable[str] = ("RTSX",),
) -> FuturesAccountSnapshot:
    """Normalize documented Finam GetAccount/GetOrders responses.

    Unknown active-order statuses or malformed quantities mark the snapshot
    incomplete. They are never silently ignored.
    """
    observed = observed_at or datetime.now(timezone.utc)
    if observed.tzinfo is None:
        raise FinamSnapshotError("OBSERVED_AT_TIMEZONE_REQUIRED")
    scoped_account_id = str(account_id or "").strip() or None
    if account_id is not None and scoped_account_id is None:
        raise FinamSnapshotError("ACCOUNT_ID_REQUIRED")
    allowed = _allowed_mic_set(allowed_mics)

    if scoped_account_id is not None:
        scope_reasons = _account_scope_reasons(
            account_payload=account_payload,
            orders_payload=orders_payload,
            expected_account_id=scoped_account_id,
        )
        if scope_reasons:
            return FuturesAccountSnapshot(
                source="FINAM_READ_ONLY",
                observed_at=observed.astimezone(timezone.utc),
                complete=False,
                positions=(),
                orders=(),
                reasons=scope_reasons,
                account_id=scoped_account_id,
            )

    account = _unwrap(account_payload)
    raw_positions = account.get("positions")
    raw_orders = orders_payload.get("orders")
    missing = []
    if not isinstance(raw_positions, list):
        missing.append("ACCOUNT_POSITIONS_MISSING")
    if not isinstance(raw_orders, list):
        missing.append("ACCOUNT_ORDERS_MISSING")
    if missing:
        return FuturesAccountSnapshot(
            source="FINAM_READ_ONLY",
            observed_at=observed,
            complete=False,
            positions=(),
            orders=(),
            reasons=tuple(missing),
            account_id=scoped_account_id,
        )

    signed_positions: dict[str, Decimal] = {}
    normalized_orders: list[ExternalOrder] = []
    seen_order_ids: set[str] = set()
    complete = True
    reasons: list[str] = []
    excluded_position_count = 0
    excluded_order_count = 0
    excluded_mics: set[str] = set()

    try:
        for raw in raw_positions:
            if not isinstance(raw, dict):
                raise FinamSnapshotError("POSITION_RECORD_INVALID")
            symbol, mic = _exact_finam_symbol(raw.get("symbol"), "POSITION_SYMBOL")
            if mic not in allowed:
                excluded_position_count += 1
                excluded_mics.add(mic)
                continue
            if symbol in signed_positions:
                raise FinamSnapshotError("POSITION_SYMBOL_MISSING_OR_DUPLICATE")
            signed = _decimal_field(raw.get("quantity"), "POSITION_QUANTITY")
            if signed != signed.to_integral_value():
                raise FinamSnapshotError("POSITION_QUANTITY_NOT_INTEGER_CONTRACTS")
            signed_positions[symbol] = signed

        for raw in raw_orders:
            if not isinstance(raw, dict):
                raise FinamSnapshotError("ORDER_RECORD_INVALID")
            order = raw.get("order")
            if not isinstance(order, dict):
                raise FinamSnapshotError("ORDER_BODY_MISSING")
            symbol, mic = _exact_finam_symbol(order.get("symbol"), "ORDER_SYMBOL")
            if mic not in allowed:
                excluded_order_count += 1
                excluded_mics.add(mic)
                continue
            order_id = str(raw.get("order_id") or "").strip()
            side = _SIDE_MAP.get(str(order.get("side") or "").upper())
            status_raw = str(raw.get("status") or "").upper()
            status_info = _ORDER_STATUS_MAP.get(status_raw)
            if not order_id or not symbol or side is None:
                raise FinamSnapshotError("ORDER_ID_SYMBOL_OR_SIDE_INVALID")
            if order_id in seen_order_ids:
                raise FinamSnapshotError("ORDER_ID_DUPLICATE")
            seen_order_ids.add(order_id)
            if status_info is None:
                complete = False
                reasons.append(f"ORDER_STATUS_UNSUPPORTED:{status_raw or 'MISSING'}")
                continue
            status, contributes_theoretical_qty = status_info

            initial_raw = raw.get("initial_quantity") or order.get("quantity")
            total = _integer_quantity(initial_raw, "ORDER_INITIAL_QUANTITY", allow_zero=False)
            filled = _integer_quantity(raw.get("executed_quantity", {"value": "0"}), "ORDER_EXECUTED_QUANTITY")
            remaining = _integer_quantity(raw.get("remaining_quantity"), "ORDER_REMAINING_QUANTITY")
            if filled + remaining != total:
                raise FinamSnapshotError("ORDER_QUANTITY_CONSERVATION_FAILED")

            normalized_orders.append(ExternalOrder(
                order_id=order_id,
                symbol=symbol,
                side=side,
                quantity=total,
                filled_quantity=filled,
                status=status,
            ))
            if contributes_theoretical_qty:
                signed_remaining = Decimal(remaining) * (1 if side == "BUY" else -1)
                signed_positions[symbol] = signed_positions.get(symbol, Decimal(0)) - signed_remaining

        positions: list[ExternalPosition] = []
        for symbol, signed in sorted(signed_positions.items()):
            if signed == 0:
                continue
            positions.append(ExternalPosition(
                symbol=symbol,
                side="BUY" if signed > 0 else "SELL",
                quantity=abs(int(signed)),
            ))
    except FinamSnapshotError as exc:
        complete = False
        reasons.append(str(exc))
        positions = []
        normalized_orders = []

    return FuturesAccountSnapshot(
        source="FINAM_READ_ONLY",
        observed_at=observed.astimezone(timezone.utc),
        complete=complete,
        positions=tuple(positions),
        orders=tuple(normalized_orders),
        reasons=tuple(reasons),
        account_id=scoped_account_id,
        excluded_position_count=excluded_position_count,
        excluded_order_count=excluded_order_count,
        excluded_mics=tuple(sorted(excluded_mics)),
    )


async def fetch_finam_account_snapshot(
    *,
    client: Any,
    account_id: str,
    allowed_mics: Iterable[str] = ("RTSX",),
) -> FuturesAccountSnapshot:
    """Fetch account and orders only under the selected account's current JWT session."""
    account = str(account_id or "").strip()
    if not account:
        raise FinamSnapshotError("FINAM_ACCOUNT_ID_REQUIRED")

    session_token = getattr(client, "jwt_token", None)
    session_token = str(session_token).strip() if session_token else None
    if hasattr(client, "_account_id_jwt"):
        bound_token = str(getattr(client, "_account_id_jwt", "") or "").strip()
        selected_account = str(getattr(client, "account_id", "") or "").strip()
        if not session_token or bound_token != session_token:
            return FuturesAccountSnapshot(
                source="FINAM_READ_ONLY",
                observed_at=datetime.now(timezone.utc),
                complete=False,
                positions=(),
                orders=(),
                reasons=("FINAM_ACCOUNT_SCOPE_SESSION_MISMATCH",),
                account_id=account,
            )
        if selected_account != account:
            return FuturesAccountSnapshot(
                source="FINAM_READ_ONLY",
                observed_at=datetime.now(timezone.utc),
                complete=False,
                positions=(),
                orders=(),
                reasons=("FINAM_ACCOUNT_SCOPE_SELECTION_MISMATCH",),
                account_id=account,
            )

    # Record the start, not the end, of the two-request read. Slow responses must
    # age against the reconciliation freshness limit rather than look artificially new.
    observed_at = datetime.now(timezone.utc)
    try:
        session_lock = getattr(client, "_session_lock", None)
        if session_lock is None:
            account_payload, orders_payload = await _fetch_pair(
                client,
                account,
                expected_session_token=session_token,
            )
        else:
            # FinamBrokerClient protects token rotation for the full read pair.
            # Both GET methods are pinned to this token and will not refresh it.
            async with session_lock:
                if str(getattr(client, "jwt_token", "") or "").strip() != session_token:
                    raise FinamSessionChangedError("FINAM_SESSION_CHANGED_DURING_SNAPSHOT")
                account_payload, orders_payload = await _fetch_pair(
                    client,
                    account,
                    expected_session_token=session_token,
                    pin_session=True,
                )
    except FinamSessionChangedError:
        return FuturesAccountSnapshot(
            source="FINAM_READ_ONLY",
            observed_at=observed_at,
            complete=False,
            positions=(),
            orders=(),
            reasons=("FINAM_SESSION_CHANGED_DURING_SNAPSHOT",),
            account_id=account,
        )
    except FinamSnapshotError as exc:
        return FuturesAccountSnapshot(
            source="FINAM_READ_ONLY",
            observed_at=observed_at,
            complete=False,
            positions=(),
            orders=(),
            reasons=(str(exc),),
            account_id=account,
        )

    if not isinstance(account_payload, dict):
        invalid_reason = "FINAM_ACCOUNT_RESPONSE_INVALID"
    elif not isinstance(orders_payload, dict):
        invalid_reason = "FINAM_ACTIVE_ORDERS_RESPONSE_INVALID"
    else:
        invalid_reason = ""
    if invalid_reason:
        return FuturesAccountSnapshot(
            source="FINAM_READ_ONLY",
            observed_at=observed_at,
            complete=False,
            positions=(),
            orders=(),
            reasons=(invalid_reason,),
            account_id=account,
        )
    return build_finam_account_snapshot(
        account_payload=account_payload,
        orders_payload=orders_payload,
        observed_at=observed_at,
        account_id=account,
        allowed_mics=allowed_mics,
    )


async def _fetch_pair(
    client: Any,
    account_id: str,
    *,
    expected_session_token: str | None = None,
    pin_session: bool = False,
) -> tuple[Any, Any]:
    account_method = getattr(client, "get_account", None)
    orders_method = getattr(client, "get_orders", None)
    if not callable(account_method) or not callable(orders_method):
        raise FinamSnapshotError("FINAM_READ_ONLY_METHODS_UNAVAILABLE")

    def ensure_session_unchanged() -> None:
        if expected_session_token is None:
            return
        current = str(getattr(client, "jwt_token", "") or "").strip()
        if current != expected_session_token:
            # Never include either JWT in the error, logs, or persisted snapshot reasons.
            raise FinamSessionChangedError("FINAM_SESSION_CHANGED_DURING_SNAPSHOT")

    # Sequential calls keep ordering deterministic. A real Finam client is
    # additionally pinned to the same JWT and cannot refresh midway through.
    try:
        if pin_session:
            account = await account_method(
                account_id, session_token=expected_session_token, allow_refresh=False
            )
        else:
            account = await account_method(account_id)
    except FinamSnapshotError:
        raise
    except Exception as exc:
        raise FinamSnapshotError(
            f"FINAM_ACCOUNT_READ_FAILED:{type(exc).__name__}"
        ) from None
    ensure_session_unchanged()
    if account is None:
        raise FinamSnapshotError("FINAM_ACCOUNT_READ_UNAVAILABLE")

    try:
        if pin_session:
            orders = await orders_method(
                account_id, session_token=expected_session_token, allow_refresh=False
            )
        else:
            orders = await orders_method(account_id)
    except FinamSnapshotError:
        raise
    except Exception as exc:
        raise FinamSnapshotError(
            f"FINAM_ACTIVE_ORDERS_READ_FAILED:{type(exc).__name__}"
        ) from None
    ensure_session_unchanged()
    if orders is None:
        raise FinamSnapshotError("FINAM_ACTIVE_ORDERS_READ_UNAVAILABLE")
    return account, orders
