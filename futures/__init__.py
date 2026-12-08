"""Futures-specific domain model and deterministic trading economics."""

from futures.contracts import FuturesContractSpec
from futures.finam_adapter import parse_finam_futures_contract
from futures.finam_account import FinamSnapshotError, build_finam_account_snapshot, fetch_finam_account_snapshot
from futures.moex_iss import fetch_moex_futures_security, parse_moex_futures_security
from futures.moex_reference import get_moex_contract_reference
from futures.finam_order_flow import FinamOrderFlowShadow
from futures.forward_evaluator import FuturesForwardEvaluator, FuturesEconomics, ForwardOutcome
from futures.market_structure import (
    FuturesBar,
    MarketStructureResult,
    MarketStructurePolicy,
    MarketStructureDataError,
    analyze_market_structure,
)
from futures.research import (
    FuturesTradeBarBuilder,
    FuturesResearchShadow,
    FuturesResearchObservation,
)
from futures.paper_runtime import FuturesPaperRuntime
from futures.adaptive_exit import FuturesAdaptiveExitError, FuturesAdaptiveExitPolicy, evaluate_adaptive_exit
from futures.paper_exit_manager import (
    FuturesPaperExitError,
    FuturesPaperExitProfile,
    FuturesPaperExitStateStore,
    FuturesPaperExitManager,
)
from futures.paper_policy import (
    FuturesPaperPolicyError,
    FuturesPaperFeeSchedule,
    FuturesPaperRiskConfig,
    FuturesPaperSizingResult,
    calculate_futures_paper_position_size,
)
from futures.research_paper_bridge import (
    FuturesResearchPaperBridgeError,
    FuturesResearchPaperBridge,
)
from futures.scenarios import (
    MarketStructureContext,
    ScenarioPolicy,
    FuturesScenario,
    assess_futures_scenario,
)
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
from futures.paper_execution import (
    FuturesPaperExecutionError,
    FuturesPaperFill,
    FuturesPaperExecutionReport,
    simulate_futures_market_order,
    simulate_futures_passive_limit_fill,
)
from futures.paper_pipeline import (
    FuturesPaperPipelineError,
    FuturesPaperCandidate,
    FuturesPaperPipelineResult,
    FuturesPaperPipeline,
)
from futures.paper_service import (
    FuturesPaperServiceError,
    FuturesPaperCommitResult,
    FuturesPaperExecutionService,
)
from futures.paper_gate import (
    FuturesPaperGateError,
    FuturesPaperRiskState,
    FuturesPaperGatePolicy,
    FuturesPaperGateResult,
    evaluate_futures_paper_candidate,
)
from futures.portfolio_state import (
    FuturesPaperStateError,
    FuturesPaperPosition,
    FuturesPaperFillResult,
    FuturesPaperOrder,
    FuturesPaperReconciliation,
    FuturesSessionRiskStats,
    FuturesPaperStateStore,
)
from futures.portfolio_risk import (
    FuturesPortfolioRiskError,
    FuturesPositionMark,
    FuturesPortfolioSnapshot,
    FuturesPortfolioRiskPolicy,
    FuturesPortfolioRiskDecision,
    mark_to_market_portfolio,
    evaluate_portfolio_risk,
)
from futures.reconciliation import (
    ExternalPosition,
    ExternalOrder,
    FuturesAccountSnapshot,
    FuturesAccountReconciliation,
    reconcile_futures_account,
)
from futures.paper_coordinator import (
    FuturesIntegratedPaperDecision,
    evaluate_integrated_futures_paper_entry,
    build_integrated_futures_paper_decision,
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
    "FinamSnapshotError",
    "build_finam_account_snapshot",
    "fetch_finam_account_snapshot",
    "fetch_moex_futures_security",
    "parse_moex_futures_security",
    "get_moex_contract_reference",
    "FinamOrderFlowShadow",
    "FuturesForwardEvaluator",
    "FuturesEconomics",
    "ForwardOutcome",
    "FuturesBar",
    "MarketStructureResult",
    "MarketStructurePolicy",
    "MarketStructureDataError",
    "analyze_market_structure",
    "FuturesTradeBarBuilder",
    "FuturesResearchShadow",
    "FuturesResearchObservation",
    "FuturesPaperRuntime",
    "FuturesAdaptiveExitError",
    "FuturesAdaptiveExitPolicy",
    "evaluate_adaptive_exit",
    "FuturesPaperExitError",
    "FuturesPaperExitProfile",
    "FuturesPaperExitStateStore",
    "FuturesPaperExitManager",
    "FuturesPaperPolicyError",
    "FuturesPaperFeeSchedule",
    "FuturesPaperRiskConfig",
    "FuturesPaperSizingResult",
    "calculate_futures_paper_position_size",
    "FuturesResearchPaperBridgeError",
    "FuturesResearchPaperBridge",
    "MarketStructureContext",
    "ScenarioPolicy",
    "FuturesScenario",
    "assess_futures_scenario",
    "OrderFlowDataError",
    "BookLevel",
    "OrderBookState",
    "TradePrint",
    "ClassifiedTrade",
    "OrderFlowSnapshot",
    "classify_aggressor",
    "build_order_flow_snapshot",
    "FuturesPaperExecutionError",
    "FuturesPaperFill",
    "FuturesPaperExecutionReport",
    "simulate_futures_market_order",
    "simulate_futures_passive_limit_fill",
    "FuturesPaperPipelineError",
    "FuturesPaperCandidate",
    "FuturesPaperPipelineResult",
    "FuturesPaperPipeline",
    "FuturesPaperServiceError",
    "FuturesPaperCommitResult",
    "FuturesPaperExecutionService",
    "FuturesPaperGateError",
    "FuturesPaperRiskState",
    "FuturesPaperGatePolicy",
    "FuturesPaperGateResult",
    "evaluate_futures_paper_candidate",
    "FuturesPaperStateError",
    "FuturesPaperPosition",
    "FuturesPaperFillResult",
    "FuturesPaperOrder",
    "FuturesPaperReconciliation",
    "FuturesSessionRiskStats",
    "FuturesPaperStateStore",
    "FuturesPortfolioRiskError",
    "FuturesPositionMark",
    "FuturesPortfolioSnapshot",
    "FuturesPortfolioRiskPolicy",
    "FuturesPortfolioRiskDecision",
    "mark_to_market_portfolio",
    "evaluate_portfolio_risk",
    "FuturesEconomicsError",
    "calculate_gross_pnl",
    "calculate_required_margin",
    "round_to_tick",
    "validate_contract_for_entry",
]
