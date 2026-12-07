"""Futures-specific domain model and deterministic trading economics."""

from futures.contracts import FuturesContractSpec
from futures.finam_adapter import parse_finam_futures_contract
from futures.moex_iss import fetch_moex_futures_security, parse_moex_futures_security
from futures.moex_reference import get_moex_contract_reference
from futures.finam_order_flow import FinamOrderFlowShadow\nfrom futures.market_structure import (\n    FuturesBar,\n    MarketStructureResult,\n    MarketStructurePolicy,\n    MarketStructureDataError,\n    analyze_market_structure,\n)\nfrom futures.scenarios import (\n    MarketStructureContext,\n    ScenarioPolicy,\n    FuturesScenario,\n    assess_futures_scenario,\n)
from futures.order_flow import (
    OrderFlowDataError,
    BookLevel,
    OrderBookState,
    TradePrint,
    ClassifiedTrade,
    OrderFlowSnapshot,
    classify_aggressor,
    build_order_flow_snapshot,
)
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
    "fetch_moex_futures_security",
    "parse_moex_futures_security",
    "get_moex_contract_reference",
    "FinamOrderFlowShadow",\n    "FuturesBar",\n    "MarketStructureResult",\n    "MarketStructurePolicy",\n    "MarketStructureDataError",\n    "analyze_market_structure",\n    "MarketStructureContext",\n    "ScenarioPolicy",\n    "FuturesScenario",\n    "assess_futures_scenario",
    "OrderFlowDataError",
    "BookLevel",
    "OrderBookState",
    "TradePrint",
    "ClassifiedTrade",
    "OrderFlowSnapshot",
    "classify_aggressor",
    "build_order_flow_snapshot",
    "FuturesEconomicsError",
    "calculate_gross_pnl",
    "calculate_required_margin",
    "round_to_tick",
    "validate_contract_for_entry",
]
