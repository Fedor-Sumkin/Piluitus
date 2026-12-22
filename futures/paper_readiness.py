"""Combined readiness diagnostics for the isolated futures PAPER pipeline.

A contract is start-ready only when its contract/book, verified fees and exact
contract-specific verified exchange session profile and explicit execution assumptions are present.
"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from decimal import Decimal, InvalidOperation
from typing import Any

from futures.adaptive_exit import FuturesAdaptiveExitError, FuturesAdaptiveExitPolicy
from futures.paper_policy import FuturesPaperPolicyError, FuturesPaperRiskConfig
from futures.session_calendar import FuturesSessionCalendar


def _configured_decimal(value: Any, *, positive: bool = False) -> Decimal | None:
    if isinstance(value, bool):
        return None
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    if not parsed.is_finite() or (parsed <= 0 if positive else parsed < 0):
        return None
    return parsed


def _verified_source(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    return value.strip().lower() not in {
        "", "unknown", "unconfirmed", "none", "null", "n/a",
    }


# These blockers can clear automatically as the live feed/session changes.
# Everything not explicitly listed remains a verification/configuration blocker.
_RECOVERABLE_READINESS_REASONS = frozenset({
    "BOOK_STALE",
    "FRESH_CONTRACTS_BOOK_MISSING",
    "ORDER_BOOK_NOT_FRESH",
    "TRADES_NOT_FRESH",
    "MARKET_DATA_NOT_READY",
    "MARKET_DATA_NOT_STARTED",
    "MARKET_DATA_DISCONNECTED",
    "MARKET_DATA_QUEUE_BACKLOG",
    "CONTRACT_MARKET_DATA_NOT_SUBSCRIBED",
    "CONTRACT_MARKET_DATA_NOT_READY",
    "SUBSCRIPTION_DIAGNOSTICS_NOT_CURRENT",
    "ORDER_BOOK_SUBSCRIPTION_NOT_REQUESTED",
    "TRADES_SUBSCRIPTION_NOT_REQUESTED",
    "ORDER_BOOK_FULL_SNAPSHOT_REQUIRED",
    "SUBSCRIPTION_REQUESTS_INCOMPLETE",
    "OUTSIDE_VERIFIED_SESSION",
    "TRADING_SESSION_CLOSED",
})


def _readiness_reason_code(reason: Any) -> str:
    raw = str(reason or "").strip().upper()
    if ":" in raw:
        prefix, suffix = raw.split(":", 1)
        if "@" in prefix:
            return suffix.strip()
    return raw


def build_readiness_reason_details(
    reasons: Sequence[Any],
) -> list[dict[str, str]]:
    """Classify blockers for diagnostics only; never changes readiness decisions."""
    normalized = list(dict.fromkeys(
        str(reason).strip() for reason in reasons
        if isinstance(reason, str) and reason.strip()
    ))
    codes = {_readiness_reason_code(reason) for reason in normalized}
    has_recoverable_feed_reason = bool(codes & _RECOVERABLE_READINESS_REASONS)
    details: list[dict[str, str]] = []
    for reason in normalized:
        code = _readiness_reason_code(reason)
        recoverable = code in _RECOVERABLE_READINESS_REASONS
        if code == "CONTRACT_OR_BOOK_NOT_READY" and has_recoverable_feed_reason:
            recoverable = True
        details.append({
            "code": reason,
            "category": "TEMPORARY" if recoverable else "CONFIRMATION_REQUIRED",
        })
    return details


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
            "warnings": [],
            "reasons": ["FUTURES_PAPER_POLICY_INVALID"],
            "configuration_error": str(exc), "ready_contract_count": 0, "contracts": [],
        }

    if not policy.enabled:
        reasons.append("FUTURES_PAPER_DISABLED")
    try:
        calendar = FuturesSessionCalendar(session_calendars if session_calendars is not None else {})
    except (TypeError, ValueError):
        # A malformed top-level calendar must become a readiness blocker,
        # never an exception that can interrupt status/API reporting.
        calendar = FuturesSessionCalendar()
        reasons.append("SESSION_CALENDAR_INPUT_INVALID")
    contract_rows: list[dict[str, Any]] = []
    ready_count = 0
    if not isinstance(contracts, Sequence) or isinstance(contracts, (str, bytes)):
        contracts = ()
        reasons.append("CONTRACT_READINESS_INPUT_INVALID")

    symbol_counts: dict[str, int] = {}
    for item in contracts:
        if isinstance(item, Mapping):
            key = str(item.get("symbol") or "").strip().upper()
            if key:
                symbol_counts[key] = symbol_counts.get(key, 0) + 1

    for index, raw in enumerate(contracts):
        if not isinstance(raw, Mapping):
            contract_rows.append({
                "symbol": None, "ready": False, "contract_and_book_ready": False,
                "verified_fees": False, "verified_session_calendar": False,
                "verified_execution_profile": False, "verified_exit_profile": False,
                "reasons": ["CONTRACT_READINESS_ROW_INVALID"],
            })
            continue
        symbol = str(raw.get("symbol") or "").strip().upper()
        if not symbol:
            contract_rows.append({
                "symbol": None, "ready": False, "contract_and_book_ready": False,
                "verified_fees": False, "verified_session_calendar": False,
                "verified_execution_profile": False, "verified_exit_profile": False,
                "reasons": ["CONTRACT_SYMBOL_MISSING"],
            })
            continue
        row_reasons: list[str] = []
        raw_reasons = raw.get("readiness_reasons", [])
        if raw_reasons is None:
            raw_reasons = []
        if not isinstance(raw_reasons, (list, tuple)):
            row_reasons.append("CONTRACT_READINESS_REASONS_INVALID")
        else:
            row_reasons.extend(
                str(item).strip() for item in raw_reasons
                if isinstance(item, str) and item.strip()
            )
            if any(not isinstance(item, str) or not item.strip() for item in raw_reasons):
                row_reasons.append("CONTRACT_READINESS_REASON_INVALID")
        readiness_flag = raw.get("paper_readiness")
        contract_book_ready = readiness_flag is True
        if readiness_flag not in (True, False) or not isinstance(readiness_flag, bool):
            row_reasons.append("CONTRACT_READINESS_FLAG_INVALID")
        elif not contract_book_ready:
            row_reasons.append("CONTRACT_OR_BOOK_NOT_READY")
        if symbol_counts.get(symbol, 0) > 1:
            row_reasons.append("DUPLICATE_CONTRACT_READINESS_ROW")
        provisional_units = raw.get("provisional_market_data_units") is True

        # Explicit Finam-specific unit evidence is mandatory. A ready book
        # does not prove whether provider quantities are lots or contracts.
        book_flag = raw.get("book_units_verified")
        trade_flag = raw.get("trade_units_verified")
        if not isinstance(book_flag, bool):
            row_reasons.append(
                "BOOK_UNIT_VERIFICATION_FLAG_MISSING"
                if "book_units_verified" not in raw
                else "BOOK_UNIT_VERIFICATION_FLAG_INVALID"
            )
            book_units_verified = False
        else:
            book_units_verified = book_flag
        if not isinstance(trade_flag, bool):
            row_reasons.append(
                "TRADE_UNIT_VERIFICATION_FLAG_MISSING"
                if "trade_units_verified" not in raw
                else "TRADE_UNIT_VERIFICATION_FLAG_INVALID"
            )
            trade_units_verified = False
        else:
            trade_units_verified = trade_flag

        if not book_units_verified:
            row_reasons.append("BOOK_QUANTITY_UNITS_UNVERIFIED")
        if not trade_units_verified:
            row_reasons.append("TRADE_QUANTITY_UNITS_UNVERIFIED")
        if provisional_units or not (book_units_verified and trade_units_verified):
            row_reasons.append("PROVISIONAL_ORDER_FLOW_UNITS_NOT_ALLOWED_FOR_PAPER")
        if config.get("allow_provisional_market_data_units_for_paper") is True:
            # There is deliberately no override: a configuration switch must
            # never turn a raw feed scale into contract-denominated execution.
            row_reasons.append("PROVISIONAL_PAPER_UNIT_OVERRIDE_UNSUPPORTED")
        fee_schedule = policy.fee_schedule_diagnostics(
            symbol, as_of_date=raw.get("exchange_date")
        ) if policy.enabled else {
            "status": "DISABLED", "verified": False,
            "reason": "PAPER_POLICY_DISABLED",
        }
        fee_verified = fee_schedule.get("status") == "ACTIVE"
        if not policy.enabled:
            row_reasons.append("PAPER_POLICY_DISABLED")
        elif not fee_verified:
            row_reasons.append(
                str(fee_schedule.get("reason") or "VERIFIED_FEE_SCHEDULE_MISSING")
            )
        if (
            policy.enabled and policy.broker_commission_rate > 0
            and raw.get("price_cost_verified") is not True
        ):
            row_reasons.append("BROKER_TURNOVER_PRICE_COST_UNVERIFIED")
        execution_profiles = config.get("execution_profiles", {})
        execution_profile = execution_profiles.get(symbol) if isinstance(execution_profiles, Mapping) else None
        execution_verified = False
        execution_provisional = False
        execution_accepted = False
        if isinstance(execution_profile, Mapping):
            stop_ticks = execution_profile.get("stop_distance_ticks")
            slippage_ticks = execution_profile.get("slippage_ticks_per_side")
            latency_ms = execution_profile.get("latency_ms")
            adverse_selection_ticks = execution_profile.get("adverse_selection_ticks")
            stop_valid = (
                isinstance(stop_ticks, int)
                and not isinstance(stop_ticks, bool)
                and stop_ticks > 0
            )
            slippage_value = _configured_decimal(slippage_ticks)
            latency_value = _configured_decimal(latency_ms)
            adverse_value = _configured_decimal(adverse_selection_ticks)
            slippage_valid = slippage_value is not None
            latency_valid = latency_value is not None
            # The simulator adjusts prices only in whole exchange ticks.
            # Fractional slippage is rounded up; adverse selection must already
            # be an executable whole-tick assumption.
            adverse_valid = (
                adverse_value is not None
                and adverse_value == adverse_value.to_integral_value()
            )
            execution_inputs_valid = (
                stop_valid and slippage_valid and latency_valid and adverse_valid
            )
            source_valid = _verified_source(execution_profile.get("source"))
            execution_verified = (
                execution_profile.get("verified") is True
                and execution_profile.get("provisional") is not True
                and source_valid and execution_inputs_valid
            )
            execution_provisional = (
                policy.allow_provisional_profiles
                and execution_profile.get("verified") is False
                and execution_profile.get("provisional") is True
                and source_valid and execution_inputs_valid
            )
            execution_accepted = execution_verified or execution_provisional
        if not execution_accepted:
            row_reasons.append("VERIFIED_EXECUTION_PROFILE_MISSING_OR_INVALID")
        exit_profiles = config.get("exit_profiles", {})
        exit_profile = exit_profiles.get(symbol) if isinstance(exit_profiles, Mapping) else None
        exit_verified = False
        exit_provisional = False
        exit_accepted = False
        if isinstance(exit_profile, Mapping):
            try:
                stop_exit = exit_profile.get("stop_distance_ticks")
                stop_entry = execution_profile.get("stop_distance_ticks") if isinstance(execution_profile, Mapping) else None
                numeric_fields = (
                    "take_profit_r", "breakeven_arm_r", "trailing_arm_r",
                    "trailing_distance_r", "partial_profit_arm_r", "retry_interval_sec",
                )
                numeric_values = {
                    name: _configured_decimal(exit_profile.get(name), positive=True)
                    for name in numeric_fields
                }
                numeric_valid = all(value is not None for value in numeric_values.values())
                fraction = _configured_decimal(exit_profile.get("partial_profit_fraction"))
                buffer_ticks = exit_profile.get("breakeven_buffer_ticks")
                adaptive = FuturesAdaptiveExitPolicy.from_mapping(exit_profile.get("adaptive"))
                exit_inputs_valid = (
                    isinstance(stop_exit, int) and not isinstance(stop_exit, bool)
                    and stop_exit > 0 and stop_exit == stop_entry
                    and isinstance(buffer_ticks, int) and not isinstance(buffer_ticks, bool) and buffer_ticks >= 0
                    and fraction is not None and fraction < 1 and numeric_valid
                    and (not adaptive.enabled or adaptive.verified)
                )
                source_valid = _verified_source(exit_profile.get("source"))
                exit_verified = (
                    exit_profile.get("verified") is True
                    and exit_profile.get("provisional") is not True
                    and source_valid and exit_inputs_valid
                )
                exit_provisional = (
                    policy.allow_provisional_profiles
                    and exit_profile.get("verified") is False
                    and exit_profile.get("provisional") is True
                    and source_valid and exit_inputs_valid
                )
                exit_accepted = exit_verified or exit_provisional
            except (TypeError, ValueError, OverflowError, FuturesAdaptiveExitError):
                exit_verified = False
        if not exit_accepted:
            row_reasons.append("VERIFIED_EXIT_PROFILE_MISSING_OR_INVALID")
        session_status = calendar.profile_status(symbol)
        if not session_status["ready"]:
            row_reasons.append(str(session_status["reason"]))
        contract_ready = bool(
            policy.enabled and contract_book_ready
            and symbol_counts.get(symbol, 0) == 1
            and book_units_verified and trade_units_verified
            and not provisional_units
            and config.get("allow_provisional_market_data_units_for_paper") is not True
            and fee_verified and session_status.get("ready") is True
            and execution_accepted and exit_accepted
            and not row_reasons
        )
        if contract_ready:
            ready_count += 1
        contract_rows.append({
            "symbol": symbol,
            "ready": contract_ready,
            "contract_and_book_ready": contract_book_ready,
            "book_units_verified": book_units_verified,
            "trade_units_verified": trade_units_verified,
            "verified_fees": fee_verified,
            "fee_schedule": fee_schedule,
            "verified_session_calendar": session_status.get("ready") is True,
            "verified_execution_profile": execution_verified,
            "provisional_execution_profile": execution_provisional,
            "execution_profile_accepted": execution_accepted,
            "verified_exit_profile": exit_verified,
            "provisional_exit_profile": exit_provisional,
            "exit_profile_accepted": exit_accepted,
            "provisional_market_data_units": provisional_units,
            "market_data_units_accepted_for_paper": (
                book_units_verified and trade_units_verified
                and not provisional_units
                and config.get("allow_provisional_market_data_units_for_paper") is not True
            ),
            "session_calendar_source": session_status.get("source"),
            "session_timezone": session_status.get("timezone"),
            "exchange_date": raw.get("exchange_date"),
            "session_status": raw.get("session_status"),
            "session_reason": raw.get("session_reason"),
            "session_next_open_at": raw.get("session_next_open_at"),
            "reasons": list(dict.fromkeys(row_reasons)),
        })

    reason_counts: dict[str, int] = {}
    reason_category_counts: dict[str, int] = {
        "TEMPORARY": 0, "CONFIRMATION_REQUIRED": 0,
    }
    for contract_row in contract_rows:
        details = build_readiness_reason_details(contract_row.get("reasons", ()))
        contract_row["reason_details"] = details
        for detail in details:
            code = detail["code"]
            reason_counts[code] = reason_counts.get(code, 0) + 1
            category = detail["category"]
            reason_category_counts[category] = reason_category_counts.get(category, 0) + 1

    if not contract_rows:
        reasons.append("CONTRACT_METADATA_NOT_REFRESHED")
    elif ready_count == 0:
        reasons.append("NO_CONTRACT_WITH_VERIFIED_FEES_BOOK_AND_SESSION")
    status = "READY_FOR_EXPLICIT_START" if policy.enabled and ready_count else (
        "DISABLED" if not policy.enabled else "BLOCKED"
    )
    provisional_assumptions_present = any(
        row.get("provisional_execution_profile") is True
        or row.get("provisional_exit_profile") is True
        or row.get("provisional_market_data_units") is True
        for row in contract_rows
    )
    provisional_used = any(
        row.get("ready") is True and (
            row.get("provisional_execution_profile") is True
            or row.get("provisional_exit_profile") is True
            or row.get("provisional_market_data_units") is True
        )
        for row in contract_rows
    )
    provisional_units_blocked = any(
        row.get("provisional_market_data_units") is True
        and row.get("market_data_units_accepted_for_paper") is False
        for row in contract_rows
    )
    warnings = []
    if provisional_used:
        warnings.append("PROVISIONAL_ASSUMPTIONS_ACTIVE_PAPER_CALIBRATION_ONLY")
    if provisional_units_blocked:
        warnings.append("PROVISIONAL_ORDER_FLOW_UNITS_BLOCK_PAPER")
    return {
        "status": status, "enabled": policy.enabled,
        "profile_mode": (
            "PROVISIONAL_CALIBRATION" if provisional_used
            else "PROVISIONAL_BLOCKED" if provisional_assumptions_present
            else "VERIFIED"
        ),
        "execution_started": False, "execution_routed": False,
        "warnings": warnings,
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
        "reason_counts": reason_counts,
        "reason_category_counts": reason_category_counts,
        "operator_start_required": True,
    }
