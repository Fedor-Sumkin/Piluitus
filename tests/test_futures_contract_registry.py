from dataclasses import replace
from datetime import date, datetime, timezone
from decimal import Decimal

import pytest

from futures.contracts import FuturesContractSpec, PriceTickBand
from futures.contract_registry import FuturesContractRegistry
from futures.order_flow import BookLevel, OrderBookState


def _spec(**overrides):
    values = dict(
        symbol="SI-3.27@RTSX",
        exchange="RTSX",
        currency="RUB",
        price_tick=Decimal("1"),
        tick_value=Decimal("1"),
        tick_value_source="FINAM_GET_ASSET_PRICE_COST",
        contract_size=Decimal("1000"),
        contract_size_source="FINAM_GET_ASSET_FUTURE_DETAILS_CONTRACT_SIZE",
        quantity_step=1,
        minimum_quantity=1,
        initial_margin_long=Decimal("12000"),
        initial_margin_short=Decimal("12500"),
        expiration_date=date(2027, 3, 18),
        last_trade_date=date(2027, 3, 18),
        is_tradable=True,
        metadata_source="FINAM_GET_ASSET+GET_ASSET_PARAMS",
    )
    values.update(overrides)
    return FuturesContractSpec(**values)


def _book(unit="CONTRACTS", received=100.0):
    return OrderBookState(
        symbol="SI-3.27@RTSX",
        bids=(BookLevel(Decimal("100000"), Decimal("5")),),
        asks=(BookLevel(Decimal("100001"), Decimal("6")),),
        event_time=datetime.now(timezone.utc),
        received_monotonic=received,
        quantity_unit=unit,
        is_snapshot=True,
        source="FINAM_ORDER_BOOK",
    )


def test_registry_accepts_only_complete_authoritative_contract_facts():
    registry = FuturesContractRegistry()
    assert registry.replace([_spec()]) == 1
    result = registry.readiness("SI-3.27@RTSX")
    assert result.ready
    assert result.reasons == ()


def test_registry_blocks_missing_or_unverified_contract_size():
    registry = FuturesContractRegistry()
    for overrides in (
        {"contract_size": None, "contract_size_source": "unknown"},
        {"contract_size": Decimal("1000"), "contract_size_source": "unconfirmed"},
    ):
        registry.replace([_spec(**overrides)])
        result = registry.readiness("SI-3.27@RTSX")
        assert not result.ready
        assert "CONTRACT_SIZE_UNCONFIRMED" in result.reasons


def test_registry_blocks_unknown_tick_value_margin_and_expiration_date():
    registry = FuturesContractRegistry()
    registry.replace([_spec(
        tick_value=None,
        tick_value_source="unconfirmed",
        initial_margin_long=None,
        initial_margin_short=None,
        last_trade_date=None,
        expiration_date=None,
    )])
    result = registry.readiness("SI-3.27@RTSX")
    assert not result.ready
    assert "CONTRACT_TICK_VALUE_UNCONFIRMED" in result.reasons
    assert "CONTRACT_MARGIN_UNCONFIRMED" in result.reasons
    assert "CONTRACT_EXPIRATION_DATE_UNCONFIRMED" in result.reasons


def test_registry_accepts_variable_bands_only_with_verified_price_cost():
    spec = _spec(
        tick_value=None, tick_value_source="unknown",
        price_tick_bands=(
            PriceTickBand(Decimal("0"), Decimal("100"), Decimal("1")),
            PriceTickBand(Decimal("100"), None, Decimal("0.5")),
        ),
        price_cost=Decimal("10"), price_cost_source="FINAM_GET_ASSET",
    )
    registry = FuturesContractRegistry()
    registry.replace([spec])
    readiness = registry.readiness(spec.symbol)
    assert readiness.ready
    assert spec.has_complete_pnl_spec
    assert spec.tick_value_for("100.5") == Decimal("5")


def test_registry_blocks_variable_bands_with_only_fixed_tick_value():
    spec = _spec(
        price_tick_bands=(
            PriceTickBand(Decimal("0"), Decimal("100"), Decimal("1")),
            PriceTickBand(Decimal("100"), None, Decimal("0.5")),
        ),
        tick_value=Decimal("1"), tick_value_source="FINAM_GET_ASSET",
    )
    registry = FuturesContractRegistry()
    registry.replace([spec])
    readiness = registry.readiness(spec.symbol)
    assert not readiness.ready
    assert "VARIABLE_TICK_BANDS_PRICE_COST_UNCONFIRMED" in readiness.reasons
    assert not spec.has_complete_pnl_spec
    assert spec.tick_value_for("100.5") is None


def test_registry_requires_fresh_contracts_unit_book():
    registry = FuturesContractRegistry()
    registry.replace([_spec()])
    assert registry.readiness_with_book(
        "SI-3.27@RTSX", _book(), now_monotonic=100.5
    ).ready
    wrong_unit = registry.readiness_with_book(
        "SI-3.27@RTSX", _book(unit="LOTS"), now_monotonic=100.5
    )
    assert not wrong_unit.ready
    assert "BOOK_QUANTITY_UNIT_NOT_CONTRACTS" in wrong_unit.reasons
    stale = registry.readiness_with_book(
        "SI-3.27@RTSX", _book(), now_monotonic=105.0
    )
    assert "BOOK_STALE" in stale.reasons



def test_registry_rejects_non_finite_and_future_book_receive_clocks():
    registry = FuturesContractRegistry()
    registry.replace([_spec()])
    for received in (0.0, float("nan"), float("inf"), float("-inf")):
        result = registry.readiness_with_book(
            "SI-3.27@RTSX", _book(received=received), now_monotonic=100.5,
        )
        assert not result.ready
        assert "BOOK_RECEIVE_TIMESTAMP_INVALID" in result.reasons

    future = registry.readiness_with_book(
        "SI-3.27@RTSX", _book(received=101.0), now_monotonic=100.5,
    )
    assert not future.ready
    assert "BOOK_RECEIVE_TIMESTAMP_IN_FUTURE" in future.reasons


def test_registry_requires_explicit_mic_even_when_root_is_unique():
    registry = FuturesContractRegistry()
    registry.replace([_spec()])
    assert registry.get("SI-3.27") is None
    assert registry.get("SI-3.27@RTSX") is not None
    assert not registry.readiness("SI-3.27").ready


def test_registry_never_resolves_unknown_mic_to_another_venue():
    registry = FuturesContractRegistry()
    registry.replace([_spec()])
    assert registry.get("SI-3.27@OTHER") is None
    result = registry.readiness_with_book(
        "SI-3.27@OTHER", replace(_book(), symbol="SI-3.27@RTSX"),
        now_monotonic=100.5,
    )
    assert not result.ready
    assert "CONTRACT_METADATA_MISSING" in result.reasons
    assert "BOOK_SYMBOL_MISMATCH" in result.reasons


def test_registry_rejects_ambiguous_root_symbol():
    registry = FuturesContractRegistry()
    registry.replace([
        _spec(),
        _spec(symbol="SI-3.27@OTHER"),
    ])
    assert registry.get("SI-3.27") is None


def test_registry_blocks_expired_contract():
    registry = FuturesContractRegistry()
    registry.replace([_spec(last_trade_date=date(2026, 12, 7))])
    result = registry.readiness("SI-3.27@RTSX", today=date(2026, 12, 8))
    assert not result.ready
    assert "CONTRACT_EXPIRED" in result.reasons

def test_registry_rejects_contract_specs_without_explicit_mic():
    registry = FuturesContractRegistry()
    try:
        registry.replace([_spec(symbol="SI-3.27")])
    except ValueError as exc:
        assert "explicit MIC" in str(exc)
    else:
        raise AssertionError("registry must reject contract specs without MIC")
    assert registry.diagnostics()["count"] == 0


def test_registry_replace_is_atomic_and_rejects_duplicate_symbols():
    registry = FuturesContractRegistry()
    registry.replace([_spec()])
    try:
        registry.replace([_spec(), _spec()])
    except ValueError:
        pass
    else:
        raise AssertionError("duplicate symbols must be rejected")
    assert registry.get("SI-3.27@RTSX") is not None
    assert registry.diagnostics()["count"] == 1


def test_registry_blocks_missing_expiration_date():
    registry = FuturesContractRegistry()
    registry.replace([_spec(expiration_date=None)])
    result = registry.readiness("SI-3.27@RTSX")
    assert not result.ready
    assert "CONTRACT_EXPIRATION_DATE_UNCONFIRMED" in result.reasons


def test_contract_price_tick_bands_use_inclusive_lower_exclusive_upper_bounds():
    spec = _spec(price_tick_bands=(
        PriceTickBand(Decimal("0"), Decimal("100"), Decimal("0.1")),
        PriceTickBand(Decimal("100"), None, Decimal("0.5")),
    ))
    assert spec.price_tick_for("99.99") == Decimal("0.1")
    assert spec.price_tick_for("100") == Decimal("0.5")
    assert spec.price_tick_for("-0.01") is None


def test_contract_price_tick_bands_reject_overlaps_and_invalid_ranges():
    try:
        _spec(price_tick_bands=(
            PriceTickBand(Decimal("0"), Decimal("101"), Decimal("0.1")),
            PriceTickBand(Decimal("100"), None, Decimal("0.5")),
        ))
    except ValueError as exc:
        assert "must not overlap" in str(exc)
    else:
        raise AssertionError("overlapping price tick bands must be rejected")


def test_contract_without_tick_bands_keeps_fixed_tick_behavior():
    spec = _spec()
    assert spec.price_tick_for("123.45") == Decimal("1")
    assert spec.price_tick_for("not-a-price") is None



def test_registry_blocks_unconfirmed_metadata_source_markers():
    registry = FuturesContractRegistry()
    for source in ("unconfirmed", "none", "null", "n/a"):
        registry.replace([_spec(metadata_source=source)])
        result = registry.readiness("SI-3.27@RTSX")
        assert not result.ready
        assert "CONTRACT_METADATA_SOURCE_UNCONFIRMED" in result.reasons



def test_registry_blocks_every_contract_when_finam_catalog_is_incomplete():
    registry = FuturesContractRegistry()
    spec = _spec()
    registry.replace(
        [spec],
        catalog_complete=False,
        discovery_diagnostics={
            "status": "PARTIAL_CATALOG",
            "reasons": ["FINAM_ASSET_CATALOG_INCOMPLETE"],
            "catalog_pagination": {"stop_reason": "PAGE_LIMIT_REACHED"},
        },
    )

    result = registry.readiness(spec.symbol)
    diagnostics = registry.diagnostics()
    assert not result.ready
    assert "CONTRACT_CATALOG_INCOMPLETE" in result.reasons
    assert diagnostics["catalog_complete"] is False
    assert diagnostics["discovery"]["status"] == "PARTIAL_CATALOG"


def test_registry_restores_readiness_after_complete_catalog_refresh():
    registry = FuturesContractRegistry()
    spec = _spec()
    registry.replace([spec], catalog_complete=False)
    assert "CONTRACT_CATALOG_INCOMPLETE" in registry.readiness(spec.symbol).reasons

    registry.replace(
        [spec],
        catalog_complete=True,
        discovery_diagnostics={"status": "COMPLETE", "catalog_complete": True},
    )
    assert registry.readiness(spec.symbol).ready
    assert registry.diagnostics()["catalog_complete"] is True


def test_registry_rejects_non_boolean_catalog_completeness():
    registry = FuturesContractRegistry()
    try:
        registry.replace([_spec()], catalog_complete=1)
    except TypeError as exc:
        assert "catalog_complete" in str(exc)
    else:
        raise AssertionError("catalog completeness must be an explicit boolean")



def test_registry_exposes_and_blocks_cross_source_metadata_conflicts():
    spec = _spec(metadata_conflicts=(
        "tick_value_source_conflict",
        "PRICE_TICK_SOURCE_CONFLICT",
        "tick_value_source_conflict",
    ))
    registry = FuturesContractRegistry()
    registry.replace([spec])

    result = registry.readiness(spec.symbol)
    diagnostics = registry.diagnostics()
    assert not result.ready
    assert "TICK_VALUE_SOURCE_CONFLICT" in result.reasons
    assert "PRICE_TICK_SOURCE_CONFLICT" in result.reasons
    assert diagnostics["contracts"][0]["metadata_conflicts"] == [
        "TICK_VALUE_SOURCE_CONFLICT",
        "PRICE_TICK_SOURCE_CONFLICT",
    ]


def test_contract_spec_rejects_unstable_metadata_conflict_reason_codes():
    try:
        _spec(metadata_conflicts=("tick value conflict",))
    except ValueError as exc:
        assert "stable reason codes" in str(exc)
    else:
        raise AssertionError("metadata conflict reasons must be stable codes")



def test_registry_diagnostics_include_consistent_readiness_aggregates():
    registry = FuturesContractRegistry()
    ready = _spec()
    conflicted = _spec(
        symbol="RI-3.27@RTSX",
        metadata_conflicts=("PRICE_TICK_SOURCE_CONFLICT",),
    )
    registry.replace([ready, conflicted], catalog_complete=True)

    diagnostics = registry.diagnostics()
    assert diagnostics["count"] == 2
    assert diagnostics["ready_count"] == 1
    assert diagnostics["blocked_count"] == 1
    assert diagnostics["metadata_conflicted_count"] == 1
    assert diagnostics["readiness_reason_counts"] == {
        "PRICE_TICK_SOURCE_CONFLICT": 1,
    }
    assert [item["readiness"] for item in diagnostics["contracts"]] == [True, False]


def test_registry_diagnostics_report_catalog_blocker_for_every_contract():
    registry = FuturesContractRegistry()
    registry.replace([_spec()], catalog_complete=False)

    diagnostics = registry.diagnostics()
    assert diagnostics["ready_count"] == 0
    assert diagnostics["blocked_count"] == 1
    assert diagnostics["readiness_reason_counts"] == {
        "CONTRACT_CATALOG_INCOMPLETE": 1,
    }



def test_registry_readiness_rejects_datetime_and_invalid_expiry_dates():
    registry = FuturesContractRegistry()
    registry.replace([_spec()])
    for invalid_today in (datetime(2027, 3, 17), "2027-03-17", 1):
        result = registry.readiness("SI-3.27@RTSX", today=invalid_today)
        assert not result.ready
        assert "INVALID_EXPIRY_VALIDATION_DATE" in result.reasons
        assert "CONTRACT_EXPIRED" not in result.reasons


def test_registry_readiness_accepts_date_and_none_expiry_date():
    registry = FuturesContractRegistry()
    registry.replace([_spec()])
    assert registry.readiness(
        "SI-3.27@RTSX", today=date(2027, 3, 17)
    ).ready
    assert registry.readiness("SI-3.27@RTSX").ready


def test_registry_rejects_boolean_freshness_policy_values():
    registry = FuturesContractRegistry()
    registry.replace([_spec()])
    for now_value, max_age in ((True, 1.5), (100.5, True), (False, False)):
        result = registry.readiness_with_book(
            "SI-3.27@RTSX", _book(), now_monotonic=now_value,
            max_book_age_sec=max_age,
        )
        assert not result.ready
        assert "BOOK_FRESHNESS_POLICY_INVALID" in result.reasons


def test_registry_rejects_boolean_book_receive_clock():
    registry = FuturesContractRegistry()
    registry.replace([_spec()])
    result = registry.readiness_with_book(
        "SI-3.27@RTSX", _book(received=True), now_monotonic=100.5,
    )
    assert not result.ready
    assert "BOOK_RECEIVE_TIMESTAMP_INVALID" in result.reasons



def test_registry_discovery_diagnostics_are_isolated_from_callers():
    registry = FuturesContractRegistry()
    discovery = {
        "status": "PARTIAL_CATALOG",
        "reasons": ["PAGE_LIMIT_REACHED"],
        "pagination": {"pages": [1, 2]},
    }
    registry.replace([_spec()], discovery_diagnostics=discovery)

    # Mutating the caller-owned input must not mutate registry state.
    discovery["reasons"].append("CALLER_MUTATION")
    discovery["pagination"]["pages"].append(3)
    first = registry.diagnostics()
    assert first["discovery"] == {
        "status": "PARTIAL_CATALOG",
        "reasons": ["PAGE_LIMIT_REACHED"],
        "pagination": {"pages": [1, 2]},
    }

    # Nor may a returned diagnostics snapshot expose nested internal objects.
    first["discovery"]["reasons"].append("OUTPUT_MUTATION")
    first["discovery"]["pagination"]["pages"].append(4)
    second = registry.diagnostics()
    assert second["discovery"] == {
        "status": "PARTIAL_CATALOG",
        "reasons": ["PAGE_LIMIT_REACHED"],
        "pagination": {"pages": [1, 2]},
    }


def test_registry_readiness_with_book_rejects_non_order_book_objects():
    registry = FuturesContractRegistry()
    registry.replace([_spec()])
    for invalid_book in ({}, object(), "not-a-book"):
        result = registry.readiness_with_book(
            "SI-3.27@RTSX", invalid_book, now_monotonic=100.5,
        )
        assert not result.ready
        assert "BOOK_INVALID" in result.reasons



def test_registry_refresh_is_atomic_when_discovery_diagnostics_cannot_be_copied():
    registry = FuturesContractRegistry()
    original = _spec()
    registry.replace(
        [original],
        catalog_complete=True,
        discovery_diagnostics={"generation": "original"},
    )
    before = registry.diagnostics()

    class Uncopyable:
        def __deepcopy__(self, memo):
            raise RuntimeError("diagnostics copy failed")

    with pytest.raises(RuntimeError, match="diagnostics copy failed"):
        registry.replace(
            [_spec(symbol="RI-3.27@RTSX")],
            catalog_complete=False,
            discovery_diagnostics={"nested": Uncopyable()},
        )

    after = registry.diagnostics()
    assert after == before
    assert registry.get(original.symbol) == original
    assert registry.get("RI-3.27@RTSX") is None



def test_registry_readiness_uses_one_generation_during_concurrent_refresh():
    registry = FuturesContractRegistry()
    old_spec = _spec()
    new_spec = _spec(symbol="RI-3.27@RTSX")
    registry.replace([old_spec], catalog_complete=True)

    # A readiness call must never combine an old spec with a new catalog flag.
    original_specs = registry._specs
    original_complete = registry._catalog_complete
    try:
        with registry._lock:
            registry._specs = {old_spec.symbol: old_spec}
            registry._catalog_complete = False
            result = registry.readiness(old_spec.symbol)
            assert "CONTRACT_CATALOG_INCOMPLETE" in result.reasons
            assert result.ready is False
    finally:
        with registry._lock:
            registry._specs = original_specs
            registry._catalog_complete = original_complete


def test_registry_readiness_with_book_rejects_malformed_order_book_fields():
    from dataclasses import replace as dataclass_replace

    registry = FuturesContractRegistry()
    registry.replace([_spec()])
    malformed = (
        dataclass_replace(_book(), symbol=None),
        dataclass_replace(_book(), is_snapshot="yes"),
        dataclass_replace(_book(), bids=(object(),)),
    )
    for book in malformed:
        result = registry.readiness_with_book(
            "SI-3.27@RTSX", book, now_monotonic=100.5,
        )
        assert not result.ready
        assert "BOOK_INVALID" in result.reasons


def test_registry_reports_book_missing_even_when_contract_is_blocked():
    registry = FuturesContractRegistry()
    registry.replace([_spec()], catalog_complete=False)
    result = registry.readiness_with_book(
        "SI-3.27@RTSX", None, now_monotonic=100.5,
    )
    assert "CONTRACT_CATALOG_INCOMPLETE" in result.reasons
    assert "FRESH_CONTRACTS_BOOK_MISSING" in result.reasons



def test_registry_diagnostics_expose_contract_steps_margins_and_expiry():
    registry = FuturesContractRegistry()
    spec = _spec(
        contract_size=Decimal("1000"),
        metadata_source="FINAM_GET_ASSET+GET_ASSET_PARAMS+FINAM_GET_ASSET",
        price_tick_bands=(
            PriceTickBand(None, Decimal("100"), Decimal("0.5")),
            PriceTickBand(Decimal("100"), None, Decimal("1")),
        ),
    )
    registry.replace([spec])
    row = registry.diagnostics()["contracts"][0]

    assert row["price_tick"] == "1"
    assert row["price_tick_source"] == "FINAM_GET_ASSET_PRICE_STEP"
    assert row["price_tick_bands"] == [
        {"min_price": None, "max_price": "100", "tick": "0.5"},
        {"min_price": "100", "max_price": None, "tick": "1"},
    ]
    assert row["quantity_unit"] == "CONTRACTS"
    assert row["quantity_step"] == 1
    assert row["minimum_quantity"] == 1
    assert row["contract_size"] == "1000"
    assert row["contract_size_source"] == "FINAM_GET_ASSET_FUTURE_DETAILS_CONTRACT_SIZE"
    assert row["has_verified_contract_size"] is True
    assert row["initial_margin_long"] == "12000"
    assert row["initial_margin_short"] == "12500"
    assert row["initial_margin_source"] == "FINAM_GET_ASSET_PARAMS"
    assert row["expiration_date"] == "2027-03-18"
    assert row["has_margin"] is True
    assert row["has_complete_pnl_spec"] is False
