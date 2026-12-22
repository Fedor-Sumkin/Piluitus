"""Documented Finam market-data lot semantics for RTSX futures only.

Finam Trade API market-data sizes are expressed in instrument lots. For MOEX
FUT/RTSX futures, one lot is one futures contract. This mapping is deliberately
not generalized to equities or other MICs.
"""
from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Any

FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE = (
    "FINAM_OFFICIAL_RTSX_FUTURES_MARKET_DATA_LOTS"
)
FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_SOURCE = (
    "FINAM_TRADE_API_OFFICIAL_DOCUMENTATION_AND_RTSX_FUTURES_REFERENCE_IMPLEMENTATIONS"
)
CONTROLLED_RECONCILIATION_EVIDENCE = "CONTROLLED_RECONCILIATION"
PROVISIONAL_FINAM_RTSX_RESEARCH_UNIT_EVIDENCE = (
    "PROVISIONAL_FINAM_RTSX_CONTRACT_UNIT_ASSUMPTION"
)
VERIFIED_ORDER_FLOW_UNIT_EVIDENCE = frozenset({
    CONTROLLED_RECONCILIATION_EVIDENCE,
    FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE,
})


def is_verified_order_flow_unit_evidence(value: Any) -> bool:
    """Return whether evidence is accepted for contract-normalized quantities."""
    return str(value or "").strip().upper() in VERIFIED_ORDER_FLOW_UNIT_EVIDENCE


def _decimal(value: Any) -> Decimal | None:
    try:
        number = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    return number if number.is_finite() else None


def build_finam_rtsx_futures_unit_profile(spec: Any) -> dict[str, Any] | None:
    """Build the exact 1:1 lots-to-contracts profile for a verified RTSX future.

    The provider's market-data unit rule is the evidence. GetAsset.lot_size is
    an independent per-instrument consistency check; contract_size and
    account trade_lot_size are never used as market-data multipliers.
    """
    if spec is None:
        return None
    symbol = str(getattr(spec, "symbol", "") or "").strip().upper()
    exchange = str(getattr(spec, "exchange", "") or "").strip().upper()
    if symbol.count("@") != 1 or not symbol.endswith("@RTSX") or exchange != "RTSX":
        return None
    if getattr(spec, "is_tradable", False) is not True:
        return None
    if getattr(spec, "metadata_conflicts", ()):
        return None

    exchange_lot_size = _decimal(getattr(spec, "exchange_lot_size", None))
    if (
        exchange_lot_size != Decimal("1")
        or str(getattr(spec, "exchange_lot_size_source", "") or "").strip()
        != "FINAM_GET_ASSET_LOT_SIZE"
    ):
        return None

    price_tick = _decimal(getattr(spec, "price_tick", None))
    if price_tick is None or price_tick <= 0:
        return None

    bands = tuple(getattr(spec, "price_tick_bands", ()) or ())
    return {
        "finam_symbol": symbol,
        "quantity_unit": "CONTRACTS",
        "trade_quantity_unit": "CONTRACTS",
        "book_lot_size": 1,
        "book_lot_size_evidence": FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE,
        "trade_size_multiplier": 1,
        "trade_size_multiplier_evidence": FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE,
        "market_data_source_unit": "LOTS",
        "lot_to_contract_multiplier": 1,
        "book_quantity_multiplier": 1,
        "trade_quantity_multiplier": 1,
        "exchange_lot_size_metadata": str(exchange_lot_size),
        "exchange_lot_size_metadata_source": exchange_lot_size_source,
        "exchange_lot_size_used_as_market_data_multiplier": False,
        "price_tick": str(price_tick),
        "price_tick_bands": [
            {
                "min_price": str(band.min_price) if band.min_price is not None else None,
                "max_price": str(band.max_price) if band.max_price is not None else None,
                "tick": str(band.tick),
            }
            for band in bands
        ],
        "source": FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_SOURCE,
    }


def build_provisional_finam_rtsx_futures_research_unit_profile(
    spec: Any,
) -> dict[str, Any] | None:
    """Build a raw-unit-only profile for an explicitly selected RTSX Research symbol.

    This deliberately does not convert feed lots to contracts. The 1.0 multiplier
    preserves the provider's raw quantity scale so Research can use only
    dimensionless/scale-invariant features. PAPER must continue to require
    independently verified unit evidence.
    """
    if spec is None:
        return None
    symbol = str(getattr(spec, "symbol", "") or "").strip().upper()
    exchange = str(getattr(spec, "exchange", "") or "").strip().upper()
    if (
        symbol.count("@") != 1
        or not symbol.endswith("@RTSX")
        or exchange != "RTSX"
        or getattr(spec, "is_tradable", False) is not True
        or getattr(spec, "metadata_conflicts", ())
    ):
        return None

    price_tick = _decimal(getattr(spec, "price_tick", None))
    if price_tick is None or price_tick <= 0:
        return None

    bands = tuple(getattr(spec, "price_tick_bands", ()) or ())
    return {
        "finam_symbol": symbol,
        "quantity_unit": "CONTRACTS",
        "trade_quantity_unit": "CONTRACTS",
        "book_lot_size": 1,
        "book_lot_size_evidence": PROVISIONAL_FINAM_RTSX_RESEARCH_UNIT_EVIDENCE,
        "trade_size_multiplier": 1,
        "trade_size_multiplier_evidence": PROVISIONAL_FINAM_RTSX_RESEARCH_UNIT_EVIDENCE,
        "price_tick": str(price_tick),
        "price_tick_bands": [
            {
                "min_price": str(band.min_price) if band.min_price is not None else None,
                "max_price": str(band.max_price) if band.max_price is not None else None,
                "tick": str(band.tick),
            }
            for band in bands
        ],
        "source": "CONFIGURED_PROVISIONAL_RESEARCH_ONLY",
        "research_only": True,
    }
