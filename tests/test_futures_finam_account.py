from datetime import datetime, timezone

import pytest

from futures.finam_account import (
    FinamSnapshotError,
    build_finam_account_snapshot,
    fetch_finam_account_snapshot,
)


def test_finam_snapshot_removes_theoretical_remaining_active_order_quantity():
    snapshot = build_finam_account_snapshot(
        account_payload={
            "positions": [
                {"symbol": "SI-3.27@RTSX", "quantity": {"value": "5"}},
                {"symbol": "RI-3.27@RTSX", "quantity": {"value": "-4"}},
            ]
        },
        orders_payload={
            "orders": [
                {
                    "order_id": "buy-1",
                    "status": "ORDER_STATUS_PARTIALLY_FILLED",
                    "order": {"symbol": "SI-3.27@RTSX", "side": "SIDE_BUY", "quantity": {"value": "3"}},
                    "initial_quantity": {"value": "3"},
                    "executed_quantity": {"value": "1"},
                    "remaining_quantity": {"value": "2"},
                },
                {
                    "order_id": "sell-1",
                    "status": "ORDER_STATUS_NEW",
                    "order": {"symbol": "RI-3.27@RTSX", "side": "SIDE_SELL", "quantity": {"value": "1"}},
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
        ("RI-3.27@RTSX", "SELL", 3),
        ("SI-3.27@RTSX", "BUY", 3),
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
                "order": {"symbol": "SI-3.27@RTSX", "side": "SIDE_BUY", "quantity": {"value": "1"}},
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
        account_payload={"positions": [{"symbol": "SI-3.27@RTSX", "quantity": {"value": "1.5"}}]},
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
            "order": {"symbol": "SI-3.27@RTSX", "side": "SIDE_BUY", "quantity": {"value": "2"}},
            "initial_quantity": {"value": "2"},
            "executed_quantity": {"value": "0"},
            "remaining_quantity": {"value": "1"},
        }]},
    )
    assert snapshot.complete is False
    assert "ORDER_QUANTITY_CONSERVATION_FAILED" in snapshot.reasons


def test_terminal_order_does_not_reduce_actual_account_position():
    snapshot = build_finam_account_snapshot(
        account_payload={"positions": [{"symbol": "SI-3.27@RTSX", "quantity": {"value": "4"}}]},
        orders_payload={"orders": [{
            "order_id": "filled",
            "status": "ORDER_STATUS_FILLED",
            "order": {"symbol": "SI-3.27@RTSX", "side": "SIDE_BUY", "quantity": {"value": "4"}},
            "initial_quantity": {"value": "4"},
            "executed_quantity": {"value": "4"},
            "remaining_quantity": {"value": "0"},
        }]},
    )
    assert snapshot.complete is True
    assert [(p.symbol, p.side, p.quantity) for p in snapshot.positions] == [("SI-3.27@RTSX", "BUY", 4)]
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
                    "order": {"symbol": "SI-3.27@RTSX", "side": "SIDE_BUY", "quantity": {"value": "1"}},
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
                    "symbol": "SI-3.27@RTSX",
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




def test_snapshot_rejects_account_cache_bound_to_an_older_jwt_before_fetch():
    import asyncio

    class Client:
        jwt_token = "jwt-new"
        _account_id_jwt = "jwt-old"
        account_id = "DEMO-1001"

        async def get_account(self, account_id):
            raise AssertionError("must not fetch with stale account identity")

        async def get_orders(self, account_id):
            raise AssertionError("must not fetch with stale account identity")

    snapshot = asyncio.run(fetch_finam_account_snapshot(
        client=Client(), account_id="DEMO-1001",
    ))
    assert snapshot.complete is False
    assert snapshot.positions == ()
    assert snapshot.orders == ()
    assert snapshot.reasons == ("FINAM_ACCOUNT_SCOPE_SESSION_MISMATCH",)


def test_snapshot_rejects_account_other_than_the_selected_session_account():
    import asyncio

    class Client:
        jwt_token = "jwt-current"
        _account_id_jwt = "jwt-current"
        account_id = "DEMO-1001"

        async def get_account(self, account_id):
            raise AssertionError("must not fetch a different account")

        async def get_orders(self, account_id):
            raise AssertionError("must not fetch a different account")

    snapshot = asyncio.run(fetch_finam_account_snapshot(
        client=Client(), account_id="DEMO-2002",
    ))
    assert snapshot.complete is False
    assert snapshot.reasons == ("FINAM_ACCOUNT_SCOPE_SELECTION_MISMATCH",)


def test_snapshot_stops_when_jwt_rotates_between_account_and_orders_reads():
    import asyncio

    class Client:
        def __init__(self):
            self.jwt_token = "jwt-old"
            self._account_id_jwt = "jwt-old"
            self.account_id = "DEMO-1001"
            self.orders_calls = 0

        async def get_account(self, account_id):
            assert account_id == "DEMO-1001"
            self.jwt_token = "jwt-new"
            return {"positions": []}

        async def get_orders(self, account_id):
            self.orders_calls += 1
            raise AssertionError("orders must not be fetched under a different JWT")

    client = Client()
    snapshot = asyncio.run(fetch_finam_account_snapshot(
        client=client, account_id="DEMO-1001",
    ))
    assert snapshot.complete is False
    assert snapshot.positions == ()
    assert snapshot.orders == ()
    assert snapshot.reasons == ("FINAM_SESSION_CHANGED_DURING_SNAPSHOT",)
    assert client.orders_calls == 0


def test_snapshot_rejects_jwt_rotation_during_orders_read():
    import asyncio

    class Client:
        def __init__(self):
            self.jwt_token = "jwt-old"
            self._account_id_jwt = "jwt-old"
            self.account_id = "DEMO-1001"

        async def get_account(self, account_id):
            return {"positions": []}

        async def get_orders(self, account_id):
            self.jwt_token = "jwt-new"
            return {"orders": []}

    client = Client()
    snapshot = asyncio.run(fetch_finam_account_snapshot(
        client=client, account_id="DEMO-1001",
    ))
    assert snapshot.complete is False
    assert snapshot.reasons == ("FINAM_SESSION_CHANGED_DURING_SNAPSHOT",)



def test_finam_snapshot_holds_session_lock_and_pins_both_requests_to_one_jwt():
    import asyncio

    class SessionBoundClient:
        def __init__(self):
            self.jwt_token = "jwt-current"
            self._account_id_jwt = "jwt-current"
            self.account_id = "DEMO-1001"
            self._session_lock = asyncio.Lock()
            self.calls = []

        async def get_account(self, account_id, *, session_token=None, allow_refresh=True):
            assert self._session_lock.locked()
            assert account_id == "DEMO-1001"
            self.calls.append(("account", session_token, allow_refresh))
            return {"positions": []}

        async def get_orders(self, account_id, *, session_token=None, allow_refresh=True):
            assert self._session_lock.locked()
            assert account_id == "DEMO-1001"
            self.calls.append(("orders", session_token, allow_refresh))
            return {"orders": []}

    client = SessionBoundClient()
    snapshot = asyncio.run(fetch_finam_account_snapshot(
        client=client, account_id="DEMO-1001",
    ))
    assert snapshot.complete is True
    assert client.calls == [
        ("account", "jwt-current", False),
        ("orders", "jwt-current", False),
    ]
    assert client._session_lock.locked() is False



def test_snapshot_reports_account_read_unavailable_without_calling_orders():
    import asyncio

    class Client:
        async def get_account(self, account_id):
            return None

        async def get_orders(self, account_id):
            raise AssertionError("orders must not be fetched without account snapshot")

    snapshot = asyncio.run(fetch_finam_account_snapshot(
        client=Client(), account_id="DEMO-1001",
    ))
    assert snapshot.complete is False
    assert snapshot.reasons == ("FINAM_ACCOUNT_READ_UNAVAILABLE",)


def test_snapshot_reports_active_orders_read_unavailable_separately():
    import asyncio

    class Client:
        async def get_account(self, account_id):
            return {"positions": []}

        async def get_orders(self, account_id):
            return None

    snapshot = asyncio.run(fetch_finam_account_snapshot(
        client=Client(), account_id="DEMO-1001",
    ))
    assert snapshot.complete is False
    assert snapshot.reasons == ("FINAM_ACTIVE_ORDERS_READ_UNAVAILABLE",)


def test_snapshot_sanitizes_account_read_exception_to_failure_type():
    import asyncio

    class Client:
        async def get_account(self, account_id):
            raise RuntimeError("sensitive response content must not leak")

        async def get_orders(self, account_id):
            raise AssertionError("orders must not be fetched after account failure")

    snapshot = asyncio.run(fetch_finam_account_snapshot(
        client=Client(), account_id="DEMO-1001",
    ))
    assert snapshot.complete is False
    assert snapshot.reasons == ("FINAM_ACCOUNT_READ_FAILED:RuntimeError",)
    assert "sensitive response content" not in repr(snapshot.reasons)


def test_snapshot_sanitizes_orders_read_exception_to_failure_type():
    import asyncio

    class Client:
        async def get_account(self, account_id):
            return {"positions": []}

        async def get_orders(self, account_id):
            raise TimeoutError("sensitive timeout details must not leak")

    snapshot = asyncio.run(fetch_finam_account_snapshot(
        client=Client(), account_id="DEMO-1001",
    ))
    assert snapshot.complete is False
    assert snapshot.reasons == ("FINAM_ACTIVE_ORDERS_READ_FAILED:TimeoutError",)
    assert "sensitive timeout details" not in repr(snapshot.reasons)



def test_duplicate_finam_order_id_makes_adapter_snapshot_incomplete():
    order = {
        "order_id": "duplicate-1",
        "status": "ORDER_STATUS_NEW",
        "order": {"symbol": "SI-3.27@RTSX", "side": "SIDE_BUY", "quantity": {"value": "1"}},
        "initial_quantity": {"value": "1"},
        "executed_quantity": {"value": "0"},
        "remaining_quantity": {"value": "1"},
    }
    snapshot = build_finam_account_snapshot(
        account_payload={"positions": []},
        orders_payload={"orders": [order, dict(order)]},
    )
    assert snapshot.complete is False
    assert snapshot.positions == ()
    assert snapshot.orders == ()
    assert "ORDER_ID_DUPLICATE" in snapshot.reasons



def test_scoped_snapshot_rejects_sltp_order_bound_to_another_account():
    import asyncio

    class Client:
        async def get_account(self, account_id):
            return {"account_id": account_id, "positions": []}

        async def get_orders(self, account_id):
            return {
                "orders": [{
                    "account_id": account_id,
                    "order_id": "parent-1",
                    "status": "ORDER_STATUS_NEW",
                    "order": {
                        "account_id": account_id,
                        "symbol": "SI-3.27@RTSX",
                        "side": "SIDE_BUY",
                        "quantity": {"value": "1"},
                    },
                    "sltp_order": {
                        "account_id": "DEMO-OTHER",
                        "symbol": "SI-3.27@RTSX",
                        "side": "SIDE_SELL",
                        "quantity_sl": {"value": "1"},
                    },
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



def test_non_futures_mic_positions_and_orders_are_excluded_from_futures_snapshot():
    snapshot = build_finam_account_snapshot(
        account_payload={
            "positions": [
                {"symbol": "SI-3.27@RTSX", "quantity": {"value": "2"}},
                {"symbol": "SBER@MISX", "quantity": {"value": "100"}},
            ],
        },
        orders_payload={
            "orders": [
                {
                    "order_id": "paper-scope-future",
                    "status": "ORDER_STATUS_NEW",
                    "order": {
                        "symbol": "SI-3.27@RTSX",
                        "side": "SIDE_BUY",
                        "quantity": {"value": "1"},
                    },
                    "initial_quantity": {"value": "1"},
                    "executed_quantity": {"value": "0"},
                    "remaining_quantity": {"value": "1"},
                },
                {
                    "order_id": "external-equity-order",
                    "status": "ORDER_STATUS_UNKNOWN",
                    "order": {
                        "symbol": "SBER@MISX",
                        "side": "SIDE_BUY",
                        "quantity": {"value": "10"},
                    },
                },
            ],
        },
        allowed_mics=("RTSX",),
    )
    assert snapshot.complete is True
    assert [(p.symbol, p.side, p.quantity) for p in snapshot.positions] == [
        ("SI-3.27@RTSX", "BUY", 1),
    ]
    assert [order.order_id for order in snapshot.orders] == ["paper-scope-future"]
    assert snapshot.excluded_position_count == 1
    assert snapshot.excluded_order_count == 1
    assert snapshot.excluded_mics == ("MISX",)


def test_unqualified_finam_position_symbol_fails_closed():
    snapshot = build_finam_account_snapshot(
        account_payload={
            "positions": [{"symbol": "SI-3.27", "quantity": {"value": "1"}}],
        },
        orders_payload={"orders": []},
        allowed_mics=("RTSX",),
    )
    assert snapshot.complete is False
    assert snapshot.positions == ()
    assert "POSITION_SYMBOL_MIC_REQUIRED" in snapshot.reasons


def test_unqualified_finam_order_symbol_fails_closed():
    snapshot = build_finam_account_snapshot(
        account_payload={"positions": []},
        orders_payload={
            "orders": [{
                "order_id": "missing-mic",
                "status": "ORDER_STATUS_NEW",
                "order": {
                    "symbol": "SI-3.27",
                    "side": "SIDE_BUY",
                    "quantity": {"value": "1"},
                },
                "initial_quantity": {"value": "1"},
                "executed_quantity": {"value": "0"},
                "remaining_quantity": {"value": "1"},
            }]
        },
        allowed_mics=("RTSX",),
    )
    assert snapshot.complete is False
    assert snapshot.orders == ()
    assert "ORDER_SYMBOL_MIC_REQUIRED" in snapshot.reasons


def test_empty_allowed_mic_scope_is_rejected():
    with pytest.raises(FinamSnapshotError, match="ALLOWED_MICS_REQUIRED"):
        build_finam_account_snapshot(
            account_payload={"positions": []},
            orders_payload={"orders": []},
            allowed_mics=(),
        )
