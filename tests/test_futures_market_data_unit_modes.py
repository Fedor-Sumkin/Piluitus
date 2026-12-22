from __future__ import annotations

from datetime import datetime, timezone

from app.runtime import validate_order_flow_units
from futures.contracts import FuturesContractSpec
from futures.finam_market_data_units import (
    FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE,
    PROVISIONAL_FINAM_RTSX_RESEARCH_UNIT_EVIDENCE,
    build_finam_rtsx_futures_unit_profile,
    build_provisional_finam_rtsx_futures_research_unit_profile,
)
from futures.finam_order_flow import FinamOrderFlowShadow
from futures.scenarios import MarketStructureContext, assess_futures_scenario
import pytest


pytestmark = pytest.mark.smoke


EVIDENCE = "PROVISIONAL_FINAM_RTSX_CONTRACT_UNIT_ASSUMPTION"


def _provisional_units():
    return {
        "SIH7": {
            "finam_symbol": "SIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "book_lot_size_evidence": EVIDENCE,
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": EVIDENCE,
            "price_tick": "1",
        }
    }


def _snapshot_at_scale(scale: int):
    accepted, rejected = validate_order_flow_units(
        _provisional_units(), allow_provisional_research=True
    )
    assert not rejected
    profile = accepted["SIH7"]
    assert profile["quantity_unit"] == "RAW_FEED_UNITS"
    assert profile["trade_quantity_unit"] == "RAW_FEED_UNITS"
    assert profile["book_unit_status"] == "PROVISIONAL"
    assert profile["trade_unit_status"] == "PROVISIONAL"

    shadow = FinamOrderFlowShadow(accepted)
    base = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc)
    first_book = {
        "event_type": "ORDER_BOOK",
        "symbol": "SIH7@RTSX",
        "ticker": "SIH7@RTSX",
        "bid_levels": [[100, 4 * scale], [99, 4 * scale]],
        "ask_levels": [[101, 1 * scale], [102, 1 * scale]],
        "book_valid": True,
        "order_book_timestamp": base.isoformat(),
        "received_monotonic": 100.0,
    }
    assert shadow.ingest_order_book(first_book) is not None

    trade = {
        "event_type": "INSTRUMENT_TRADE",
        "symbol": "SIH7@RTSX",
        "ticker": "SIH7@RTSX",
        "price": "101",
        "size": str(2 * scale),
        "side": "BUY",
        "trade_id": f"trade-{scale}",
        "timestamp": base.replace(microsecond=100000).isoformat(),
        "received_monotonic": 100.1,
    }
    assert shadow.ingest_trade(trade) is not None

    next_book = {
        **first_book,
        "bid_levels": [[100, 5 * scale], [99, 4 * scale]],
        "order_book_timestamp": base.replace(microsecond=200000).isoformat(),
        "received_monotonic": 100.2,
    }
    snapshot = shadow.ingest_order_book(next_book)
    assert snapshot is not None
    return snapshot


def test_finam_support_label_cannot_verify_raw_order_flow_units():
    raw = _provisional_units()
    raw["SIH7"]["book_lot_size_evidence"] = "FINAM_SUPPORT"
    raw["SIH7"]["trade_size_multiplier_evidence"] = "FINAM_SUPPORT"

    accepted, rejected = validate_order_flow_units(
        raw, allow_provisional_research=True,
    )

    assert accepted == {}
    assert len(rejected) == 1
    assert "BOOK_LOT_SIZE_EVIDENCE_NOT_ACCEPTED" in rejected[0]["reasons"]
    assert "TRADE_SIZE_MULTIPLIER_EVIDENCE_NOT_ACCEPTED" in rejected[0]["reasons"]


def test_provisional_unit_mapping_is_research_only_and_never_labels_raw_data_as_contracts():
    accepted, rejected = validate_order_flow_units(
        _provisional_units(), allow_provisional_research=True
    )
    assert not rejected
    profile = accepted["SIH7"]
    assert profile["quantity_unit"] == "RAW_FEED_UNITS"
    assert profile["trade_quantity_unit"] == "RAW_FEED_UNITS"
    assert profile["unit_mapping_status"] == "PROVISIONAL"

    rejected_map, reasons = validate_order_flow_units(
        _provisional_units(), allow_provisional_research=False
    )
    assert rejected_map == {}
    assert reasons


def test_relative_order_flow_and_scenario_are_invariant_to_unknown_constant_volume_scale():
    first = _snapshot_at_scale(1)
    scaled = _snapshot_at_scale(10)

    assert first.quantity_unit == "RAW_FEED_UNITS"
    assert first.trade_quantity_unit == "RAW_FEED_UNITS"
    assert scaled.quantity_unit == "RAW_FEED_UNITS"
    assert scaled.trade_quantity_unit == "RAW_FEED_UNITS"
    assert first.normalized_order_flow_imbalance is not None
    assert scaled.normalized_order_flow_imbalance is not None
    assert abs(first.normalized_order_flow_imbalance - scaled.normalized_order_flow_imbalance) < 1e-12
    assert abs(first.queue_imbalance - scaled.queue_imbalance) < 1e-12
    assert abs(first.trade_imbalance - scaled.trade_imbalance) < 1e-12
    assert first.buy_aggressor_quantity != scaled.buy_aggressor_quantity

    structure = MarketStructureContext(
        regime="TREND",
        trend_direction="BUY",
        structure_age_sec=0.5,
        source="TEST_STRUCTURE",
    )
    scenario = assess_futures_scenario(first, structure)
    scaled_scenario = assess_futures_scenario(scaled, structure)
    assert scenario.status == "SHADOW_READY"
    assert scaled_scenario.status == "SHADOW_READY"
    assert scenario.direction == scaled_scenario.direction == "BUY"


def test_provisional_profile_factory_preserves_raw_units_and_requires_explicit_validation():
    from decimal import Decimal

    spec = FuturesContractSpec(
        symbol="SIH7@RTSX", exchange="RTSX", currency="RUB",
        price_tick=Decimal("1"), tick_value=None, is_tradable=True,
        exchange_lot_size=None, contract_size=None,
    )
    profile = build_provisional_finam_rtsx_futures_research_unit_profile(spec)

    assert profile is not None
    assert profile["finam_symbol"] == "SIH7@RTSX"
    assert profile["research_only"] is True
    assert profile["source"] == "CONFIGURED_PROVISIONAL_RESEARCH_ONLY"
    assert profile["book_lot_size"] == 1
    assert profile["trade_size_multiplier"] == 1
    assert profile["book_lot_size_evidence"] == PROVISIONAL_FINAM_RTSX_RESEARCH_UNIT_EVIDENCE
    assert profile["trade_size_multiplier_evidence"] == PROVISIONAL_FINAM_RTSX_RESEARCH_UNIT_EVIDENCE

    accepted, rejected = validate_order_flow_units(
        {"SIH7": profile}, allow_provisional_research=True
    )
    assert rejected == []
    normalized = accepted["SIH7"]
    assert normalized["quantity_unit"] == "RAW_FEED_UNITS"
    assert normalized["trade_quantity_unit"] == "RAW_FEED_UNITS"
    assert normalized["unit_mapping_status"] == "PROVISIONAL"
    assert normalized["book_unit_status"] == "PROVISIONAL"
    assert normalized["trade_unit_status"] == "PROVISIONAL"

    refused, reasons = validate_order_flow_units(
        {"SIH7": profile}, allow_provisional_research=False
    )
    assert refused == {}
    assert reasons


def test_provisional_profile_factory_rejects_non_rtsx_untradable_and_conflicted_specs():
    from decimal import Decimal

    def spec(**kwargs):
        values = {
            "symbol": "SIH7@RTSX", "exchange": "RTSX", "currency": "RUB",
            "price_tick": Decimal("1"), "tick_value": None,
            "is_tradable": True,
        }
        values.update(kwargs)
        return FuturesContractSpec(**values)

    assert build_provisional_finam_rtsx_futures_research_unit_profile(
        spec(symbol="SIH7@MISX", exchange="MISX")
    ) is None
    assert build_provisional_finam_rtsx_futures_research_unit_profile(
        spec(is_tradable=False)
    ) is None
    assert build_provisional_finam_rtsx_futures_research_unit_profile(
        spec(metadata_conflicts=("PRICE_TICK_SOURCE_CONFLICT",))
    ) is None
    from types import SimpleNamespace

    assert build_provisional_finam_rtsx_futures_research_unit_profile(
        SimpleNamespace(
            symbol="SIH7@RTSX", exchange="RTSX", is_tradable=True,
            metadata_conflicts=(), price_tick=Decimal("0"),
        )
    ) is None


def test_verified_rtsx_unit_profile_ignores_underlying_exchange_lot_size_as_multiplier():
    from decimal import Decimal

    spec = FuturesContractSpec(
        symbol="SIH7@RTSX", exchange="RTSX", currency="RUB",
        price_tick=Decimal("1"), tick_value=None, is_tradable=True,
        exchange_lot_size=Decimal("1000"),
        exchange_lot_size_source="FINAM_GET_ASSET_LOT_SIZE",
        quantity_step=1000,
        quantity_step_source="FINAM_GET_ASSET_PARAMS_TRADE_LOT_SIZE",
        minimum_quantity=1000,
        contract_size=Decimal("1000"),
    )
    profile = build_finam_rtsx_futures_unit_profile(spec)

    assert profile is not None
    assert profile["market_data_source_unit"] == "LOTS"
    assert profile["book_lot_size"] == 1
    assert profile["trade_size_multiplier"] == 1
    assert profile["exchange_lot_size_metadata"] == "1000"
    accepted, rejected = validate_order_flow_units(
        {"SIH7": profile}, allow_provisional_research=False,
    )
    assert not rejected
    assert accepted["SIH7"]["unit_mapping_status"] == "VERIFIED"
    assert accepted["SIH7"]["book_lot_size"] == 1
    assert accepted["SIH7"]["trade_size_multiplier"] == 1
