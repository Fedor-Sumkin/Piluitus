from __future__ import annotations

from datetime import datetime, timezone

from app.runtime import validate_order_flow_units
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
