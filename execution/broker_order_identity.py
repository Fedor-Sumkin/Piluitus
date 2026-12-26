"""Strict, idempotent persistence helpers for exact broker order identity."""
from __future__ import annotations

from collections.abc import Mapping
from typing import Any


def attach_broker_order_identity(
    trade: Mapping[str, Any],
    *,
    leg: str,
    order_id: object | None,
    client_id: object | None = None,
) -> dict[str, Any]:
    """Return a trade copy with an explicitly accepted broker order ID attached.

    No ticker/time inference is performed. ENTRY has one accepted order identity;
    EXIT may accumulate multiple distinct order IDs from partial close orders.
    Repeated delivery of the same ID is idempotent. An ID cannot identify two
    legs of the same trade.
    """
    if not isinstance(trade, Mapping):
        raise TypeError("trade must be a mapping")
    normalized_leg = str(leg or "").strip().upper()
    if normalized_leg not in {"ENTRY", "EXIT"}:
        raise ValueError("leg must be ENTRY or EXIT")

    result = dict(trade)
    result["broker_identity_version"] = 1
    if order_id is None:
        if normalized_leg == "ENTRY":
            result.setdefault("entry_broker_order_id", None)
            result.setdefault("entry_broker_client_id", None)
        return result

    normalized_id = str(order_id).strip()
    if not normalized_id:
        raise ValueError("broker order ID must be non-empty")

    entry_id = str(result.get("entry_broker_order_id") or "").strip()
    exit_ids_raw = result.get("exit_broker_order_ids")
    exit_ids = [
        str(value).strip()
        for value in (exit_ids_raw if isinstance(exit_ids_raw, (list, tuple, set)) else [])
        if value is not None and str(value).strip()
    ]
    singular_exit = str(result.get("exit_broker_order_id") or "").strip()
    if singular_exit and singular_exit not in exit_ids:
        exit_ids.append(singular_exit)

    if normalized_leg == "ENTRY":
        if normalized_id in exit_ids:
            raise ValueError("broker order ID is already assigned to EXIT")
        if entry_id and entry_id != normalized_id:
            raise ValueError("conflicting ENTRY broker order ID")
        result["entry_broker_order_id"] = normalized_id
        if client_id is not None and str(client_id).strip():
            result["entry_broker_client_id"] = str(client_id).strip()
        return result

    if normalized_id == entry_id:
        raise ValueError("broker order ID cannot identify both ENTRY and EXIT")
    if normalized_id not in exit_ids:
        exit_ids.append(normalized_id)
    result["exit_broker_order_ids"] = exit_ids
    result["exit_broker_order_id"] = exit_ids[0] if len(exit_ids) == 1 else None
    if client_id is not None and str(client_id).strip():
        client_ids_raw = result.get("exit_broker_client_ids")
        client_ids = list(client_ids_raw) if isinstance(client_ids_raw, (list, tuple)) else []
        normalized_client = str(client_id).strip()
        if normalized_client not in client_ids:
            client_ids.append(normalized_client)
        result["exit_broker_client_ids"] = client_ids
    return result
