"""Combined readiness diagnostics for the isolated futures PAPER pipeline.

A contract is start-ready only when its contract/book, verified fees and exact
contract-specific verified exchange session profile and explicit execution assumptions are present.
"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from futures.adaptive_exit import FuturesAdaptiveExitError, FuturesAdaptiveExitPolicy
from futures.paper_policy import FuturesPaperPolicyError, FuturesPaperRiskConfig
from futures.session_calendar import FuturesSessionCalendar


def build_futures_paper_readiness(
    config: Mapping[str, object],
    contracts: Sequence[Mapping[str, Any]],
    session_calendars: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Return safe, serializable readiness diagnostics without side effects."""
    reasons: list[str] = []
    try:
        policy = FuturesPaperRiskConfig.from_mapping(config)
    except FuturesPaperPolicyError as exc:
        return {
            "status": "INVALID_CONFIGURATION", "enabled": False,
            "execution_started": False, "execution_routed": False,
            "reasons": ["FUTURES_PAPER_POLICY_INVALID"],
            "configuration_error": str(exc), "ready_contract_count": 0, "contracts": [],
        }

    if not policy.enabled:
        reasons.append("FUTURES_PAPER_DISABLED")
    calendar = FuturesSessionCalendar(session_calendars or {})
    contract_rows: list[dict[str, Any]] = []
    ready_count = 0
    for raw in contracts:
        symbol = str(raw.get("symbol") or "").strip().upper()
        if not symbol:
            continue
        row_reasons = [str(item) for item in raw.get("readiness_reasons", [])]
        if not bool(raw.get("paper_readiness")):
            row_reasons = row_reasons or ["CONTRACT_OR_BOOK_NOT_READY"]
        fee_verified = False
        if policy.enabled:
            try:
                policy.fee_for(symbol)
                fee_verified = True
            except FuturesPaperPolicyError:
                row_reasons.append("VERIFIED_FEE_SCHEDULE_MISSING")
        else:
            row_reasons.append("PAPER_POLICY_DISABLED")
        execution_profiles = config.get("execution_profiles", {})
        execution_profile = execution_profiles.get(symbol) if isinstance(execution_profiles, Mapping) else None
        execution_verified = False
        if isinstance(execution_profile, Mapping):
            stop_ticks = execution_profile.get("stop_distance_ticks")
            slippage_ticks = execution_profile.get("slippage_ticks_per_side")
            latency_ms = execution_profile.get("latency_ms")
            adverse_selection_ticks = execution_profile.get("adverse_selection_ticks")
            try:
                stop_valid = isinstance(stop_ticks, int) and not isinstance(stop_ticks, bool) and stop_ticks > 0
                if isinstance(slippage_ticks, bool):
                    raise ValueError("boolean slippage is invalid")
                if isinstance(latency_ms, bool) or isinstance(adverse_selection_ticks, bool):
                    raise ValueError("boolean execution assumptions are invalid")
                slippage_value = float(slippage_ticks)
                latency_value = float(latency_ms)
                adverse_value = float(adverse_selection_ticks)
                slippage_valid = slippage_value >= 0 and slippage_value < float("inf")
                latency_valid = latency_value >= 0 and latency_value < float("inf")
                adverse_valid = adverse_value >= 0 and adverse_value < float("inf")
            except (TypeError, ValueError, OverflowError):
                stop_valid = slippage_valid = latency_valid = adverse_valid = False
            execution_verified = (
                execution_profile.get("verified") is True
                and bool(str(execution_profile.get("source") or "").strip())
                and stop_valid and slippage_valid and latency_valid and adverse_valid
            )
        if not execution_verified:
            row_reasons.append("VERIFIED_EXECUTION_PROFILE_MISSING_OR_INVALID")
        exit_profiles = config.get("exit_profiles", {})
        exit_profile = exit_profiles.get(symbol) if isinstance(exit_profiles, Mapping) else None
        exit_verified = False
        if isinstance(exit_profile, Mapping):
            try:
                stop_exit = exit_profile.get("stop_distance_ticks")
                stop_entry = execution_profile.get("stop_distance_ticks") if isinstance(execution_profile, Mapping) else None
                numeric_fields = ("take_profit_r", "breakeven_arm_r", "trailing_arm_r", "trailing_distance_r", "partial_profit_arm_r", "retry_interval_sec")
                numeric_valid = all(float(exit_profile.get(name)) > 0 and float(exit_profile.get(name)) < float("inf") for name in numeric_fields)
                fraction = float(exit_profile.get("partial_profit_fraction"))
                buffer_ticks = exit_profile.get("breakeven_buffer_ticks")
                adaptive = FuturesAdaptiveExitPolicy.from_mapping(exit_profile.get("adaptive"))
                exit_verified = (
                    exit_profile.get("verified") is True
                    and bool(str(exit_profile.get("source") or "").strip())
                    and isinstance(stop_exit, int) and not isinstance(stop_exit, bool)
                    and stop_exit > 0 and stop_exit == stop_entry
                    and isinstance(buffer_ticks, int) and not isinstance(buffer_ticks, bool) and buffer_ticks >= 0
                    and 0 <= fraction < 1 and numeric_valid
                    and (not adaptive.enabled or adaptive.verified)
                )
            except (TypeError, ValueError, OverflowError, FuturesAdaptiveExitError):
                exit_verified = False
        if not exit_verified:
            row_reasons.append("VERIFIED_EXIT_PROFILE_MISSING_OR_INVALID")
        session_status = calendar.profile_status(symbol)
        if not session_status["ready"]:
            row_reasons.append(str(session_status["reason"]))
        contract_ready = bool(
            policy.enabled and raw.get("paper_readiness") and fee_verified
            and session_status["ready"] and execution_verified and exit_verified
        )
        if contract_ready:
            ready_count += 1
        contract_rows.append({
            "symbol": symbol,
            "ready": contract_ready,
            "contract_and_book_ready": bool(raw.get("paper_readiness")),
            "verified_fees": fee_verified,
            "verified_session_calendar": bool(session_status["ready"]),
            "verified_execution_profile": execution_verified,
            "verified_exit_profile": exit_verified,
            "session_calendar_source": session_status.get("source"),
            "session_timezone": session_status.get("timezone"),
            "exchange_date": raw.get("exchange_date"),
            "session_status": raw.get("session_status"),
            "session_reason": raw.get("session_reason"),
            "reasons": list(dict.fromkeys(row_reasons)),
        })

    if not contracts:
        reasons.append("CONTRACT_METADATA_NOT_REFRESHED")
    elif ready_count == 0:
        reasons.append("NO_CONTRACT_WITH_VERIFIED_FEES_BOOK_AND_SESSION")
    status = "READY_FOR_EXPLICIT_START" if policy.enabled and ready_count else (
        "DISABLED" if not policy.enabled else "BLOCKED"
    )
    return {
        "status": status, "enabled": policy.enabled,
        "execution_started": False, "execution_routed": False,
        "ready_contract_count": ready_count, "contract_count": len(contract_rows),
        "risk_limits": {
            "starting_equity": str(policy.starting_equity) if policy.starting_equity is not None else None,
            "risk_per_trade_pct": str(policy.risk_per_trade_pct) if policy.risk_per_trade_pct is not None else None,
            "max_daily_loss_pct": str(policy.max_daily_loss_pct) if policy.max_daily_loss_pct is not None else None,
            "max_margin_utilization_pct": str(policy.max_margin_utilization_pct) if policy.max_margin_utilization_pct is not None else None,
            "max_consecutive_losses": policy.max_consecutive_losses,
            "max_open_positions": policy.max_open_positions,
        },
        "contracts": contract_rows, "reasons": reasons,
        "operator_start_required": True,
    }
