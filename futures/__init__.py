"""Futures-specific domain model and deterministic trading economics."""

from futures.contracts import FuturesContractSpec
from futures.finam_adapter import parse_finam_futures_contract
from futures.economics import (
    FuturesEconomicsError,
    calculate_gross_pnl,
    calculate_required_margin,
    round_to_tick,
    validate_contract_for_entry,
)

__all__ = [
    "FuturesContractSpec",
    "parse_finam_futures_contract",
    "FuturesEconomicsError",
    "calculate_gross_pnl",
    "calculate_required_margin",
    "round_to_tick",
    "validate_contract_for_entry",
]
