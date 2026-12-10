from datetime import datetime, timezone

from futures.finam_account import (
    FinamSnapshotError,
    build_finam_account_snapshot,
    fetch_finam_account_snapshot,
)


def test_finam_snapshot_removes_theoretical_remaining_active_order_quantity():
    snapshot = build_finam_account_snapshot(
        account_payload={
            "positions": [
                {"symbol": "Si-3.27", "quantity": {"value": "5"}},
                {"symbol": "RI-3.27", "quantity": {"value": "-4"}},
            ]
        },
        orders_payload={
            "orders": [
                {
                    "order_id": "buy-1",
                    "status": "ORDER_STATUS_PARTIALLY_FILLED",
                    "order": {"symbol": "Si-3.27", "side": "SIDE_BUY", "quantity": {"value": "3"}},
                    "initial_quantity": {"value": "3"},
                    "executed_quantity": {"value": "1"},
                    "remaining_quantity": {"value": "2"},
                },
                {
                    "order_id": "sell-1",
                    "status": "ORDER_STATUS_NEW",
                    "order": {"symbol": "RI-3.27", "side": "SIDE_SELL", "quantity": {"value": "1"}},
                    "initial_quantity": {"value": "1"},
                    "executed_quantity": {"value": "0"},
                    "remaining_quantity": {"value": "1"},
                },
            ]
        },
        observed_at=datetime(2026, 12, 8, tzinfo=timezone.utc),
    )

    assert snapshot.complete is True
    assert [(p.symbol, p.side, p.quantity) for p in snapshot.positions] == [
        ("RI-3.27", "SELL", 3),
        ("SI-3.27", "BUY", 3),
    ]
    assert len(snapshot.orders) == 2
    assert snapshot.orders[0].status == "PARTIAL"


def test_unknown_finam_order_status_makes_snapshot_incomplete():
    snapshot = build_finam_account_snapshot(
        account_payload={"positions": []},
        orders_payload={
            "orders": [{
                "order_id": "unknown",
                "status": "ORDER_STATUS_UNSPECIFIED",
                "order": {"symbol": "Si-3.27", "side": "SIDE_BUY", "quantity": {"value": "1"}},
                "initial_quantity": {"value": "1"},
                "executed_quantity": {"value": "0"},
                "remaining_quantity": {"value": "1"},
            }]
        },
    )
    assert snapshot.complete is False
    assert snapshot.orders == ()
    assert snapshot.reasons == ("ORDER_STATUS_UNSUPPORTED:ORDER_STATUS_UNSPECIFIED",)


def test_missing_orders_or_positions_array_is_incomplete():
    snapshot = build_finam_account_snapshot(
        account_payload={"positions": []},
        orders_payload={},
    )
    assert snapshot.complete is False
    assert snapshot.reasons == ("ACCOUNT_ORDERS_MISSING",)


def test_fractional_contract_quantity_is_rejected_fail_closed():
    snapshot = build_finam_account_snapshot(
        account_payload={"positions": [{"symbol": "Si-3.27", "quantity": {"value": "1.5"}}]},
        orders_payload={"orders": []},
    )
    assert snapshot.complete is False
    assert "POSITION_QUANTITY_NOT_INTEGER_CONTRACTS" in snapshot.reasons


def test_active_order_quantity_must_reconcile_to_initial_quantity():
    snapshot = build_finam_account_snapshot(
        account_payload={"positions": []},
        orders_payload={"orders": [{
            "order_id": "bad",
            "status": "ORDER_STATUS_NEW",
            "order": {"symbol": "Si-3.27", "side": "SIDE_BUY", "quantity": {"value": "2"}},
            "initial_quantity": {"value": "2"},
            "executed_quantity": {"value": "0"},
            "remaining_quantity": {"value": "1"},
        }]},
    )
    assert snapshot.complete is False
    assert "ORDER_QUANTITY_CONSERVATION_FAILED" in snapshot.reasons


def test_terminal_order_does_not_reduce_actual_account_position():
    snapshot = build_finam_account_snapshot(
        account_payload={"positions": [{"symbol": "Si-3.27", "quantity": {"value": "4"}}]},
        orders_payload={"orders": [{
            "order_id": "filled",
            "status": "ORDER_STATUS_FILLED",
            "order": {"symbol": "Si-3.27", "side": "SIDE_BUY", "quantity": {"value": "4"}},
            "initial_quantity": {"value": "4"},
            "executed_quantity": {"value": "4"},
            "remaining_quantity": {"value": "0"},
        }]},
    )
    assert snapshot.complete is True
    assert [(p.symbol, p.side, p.quantity) for p in snapshot.positions] == [("SI-3.27", "BUY", 4)]
    assert snapshot.orders[0].status == "FILLED"


def test_missing_read_only_account_id_is_rejected():
    import asyncio

    class Client:
        async def get_account(self, account_id):
            raise AssertionError("must not call Finam without an account ID")

        async def get_orders(self, account_id):
            raise AssertionError("must not call Finam without an account ID")

    try:
        asyncio.run(fetch_finam_account_snapshot(client=Client(), account_id=""))
    except FinamSnapshotError as exc:
        assert "ACCOUNT_ID_REQUIRED" in str(exc)
    else:
        raise AssertionError("empty account ID must fail closed")


def test_scoped_snapshot_keeps_requested_account_identity_when_payload_omits_it():
    import asyncio

    class Client:
        async def get_account(self, account_id):
            assert account_id == "DEMO-1001"
            return {"positions": []}

        async def get_orders(self, account_id):
            assert account_id == "DEMO-1001"
            return {"orders": []}

    snapshot = asyncio.run(fetch_finam_account_snapshot(
        client=Client(), account_id="DEMO-1001",
    ))
    assert snapshot.complete is True
    assert snapshot.account_id == "DEMO-1001"


def test_scoped_snapshot_rejects_mismatched_account_identity_in_account_response():
    import asyncio

    class Client:
        async def get_account(self, account_id):
            assert account_id == "DEMO-1001"
            return {"account_id": "DEMO-OTHER", "positions": []}

        async def get_orders(self, account_id):
            assert account_id == "DEMO-1001"
            return {"orders": []}

    snapshot = asyncio.run(fetch_finam_account_snapshot(
        client=Client(), account_id="DEMO-1001",
    ))
    assert snapshot.complete is False
    assert snapshot.positions == ()
    assert "ACCOUNT_ID_MISMATCH:ACCOUNT_RESPONSE" in snapshot.reasons
    assert snapshot.account_id == "DEMO-1001"


def test_scoped_snapshot_rejects_mismatched_account_identity_in_orders_response():
    import asyncio

    class Client:
        async def get_account(self, account_id):
            return {"account": {"id": account_id, "positions": []}}

        async def get_orders(self, account_id):
            return {"account_id": "DEMO-OTHER", "orders": []}

    snapshot = asyncio.run(fetch_finam_account_snapshot(
        client=Client(), account_id="DEMO-1001",
    ))
    assert snapshot.complete is False
    assert "ACCOUNT_ID_MISMATCH:ORDERS_RESPONSE" in snapshot.reasons


def test_scoped_snapshot_rejects_one_order_bound_to_another_account():
    import asyncio

    class Client:
        async def get_account(self, account_id):
            return {"account_id": account_id, "positions": []}

        async def get_orders(self, account_id):
            return {
                "orders": [{
                    "account_id": "DEMO-OTHER",
                    "order_id": "o-1",
                    "status": "ORDER_STATUS_NEW",
                    "order": {"symbol": "Si-3.27", "side": "SIDE_BUY", "quantity": {"value": "1"}},
                    "initial_quantity": {"value": "1"},
                    "executed_quantity": {"value": "0"},
                    "remaining_quantity": {"value": "1"},
                }]
            }

    snapshot = asyncio.run(fetch_finam_account_snapshot(
        client=Client(), account_id="DEMO-1001",
    ))
    assert snapshot.complete is False
    assert snapshot.orders == ()
    assert "ACCOUNT_ID_MISMATCH:ORDERS_RESPONSE" in snapshot.reasons


def test_scoped_snapshot_rejects_malformed_account_identity():
    snapshot = build_finam_account_snapshot(
        account_payload={"account_id": {"unexpected": "object"}, "positions": []},
        orders_payload={"orders": []},
        account_id="DEMO-1001",
    )
    assert snapshot.complete is False
    assert "ACCOUNT_ID_INVALID:RESPONSE" in snapshot.reasons



def test_scoped_snapshot_accepts_matching_declared_account_ids():
    snapshot = build_finam_account_snapshot(
        account_payload={
            "account": {"id": "DEMO-1001", "positions": []},
        },
        orders_payload={"account_id": "DEMO-1001", "orders": []},
        account_id="DEMO-1001",
    )
    assert snapshot.complete is True
    assert snapshot.account_id == "DEMO-1001"


def test_scoped_snapshot_rejects_position_record_from_another_account():
    import asyncio

    class Client:
        async def get_account(self, account_id):
            return {
                "account_id": account_id,
                "positions": [{
                    "account_id": "DEMO-OTHER",
                    "symbol": "Si-3.27",
                    "quantity": {"value": "1"},
                }],
            }

        async def get_orders(self, account_id):
            return {"account_id": account_id, "orders": []}

    snapshot = asyncio.run(fetch_finam_account_snapshot(
        client=Client(), account_id="DEMO-1001",
    ))
    assert snapshot.complete is False
    assert "ACCOUNT_ID_MISMATCH:ACCOUNT_RESPONSE" in snapshot.reasons

