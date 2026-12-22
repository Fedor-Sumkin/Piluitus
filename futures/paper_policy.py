"""Verified configuration and deterministic position sizing for futures PAPER.

This module is deliberately independent of broker APIs. Missing/unverified
commission data blocks sizing; it never invents fee or capital defaults.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation, ROUND_DOWN, ROUND_CEILING
from types import MappingProxyType
from typing import Mapping
from urllib.parse import urlparse

from futures.contracts import FuturesContractSpec


PAPER_FEE_CURRENCY = "RUB"


def exchange_fee_schedule_for_contract(
    contract: FuturesContractSpec,
) -> dict[str, object] | None:
    """Build a fee schedule only from explicit, independently verified fee data."""
    if not isinstance(contract, FuturesContractSpec) or not contract.has_verified_exchange_fees:
        return None
    buy_sell = contract.exchange_buy_sell_fee
    scalper = contract.exchange_scalper_fee
    if buy_sell is None or scalper is None:
        return None
    per_execution = max(buy_sell, scalper)
    return {
        "currency": PAPER_FEE_CURRENCY,
        "round_trip_per_contract": str(per_execution * Decimal("2")),
        "execution_per_contract": str(per_execution),
        "exit_per_contract": str(per_execution),
        "source": "EXTERNAL_EXCHANGE_FEE_REFERENCE_UPPER_BOUND",
        "source_url": "https://www.moex.com/s93",
        "fee_scope": "EXCHANGE_PARTICIPANT_REFERENCE_ONLY",
        "effective_from": None,
        "verified": False,
    }


class FuturesPaperPolicyError(ValueError):
    """Raised when futures PAPER policy is missing, unsafe or malformed."""


def _decimal(value: object, name: str, *, positive: bool = False) -> Decimal:
    try:
        result = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise FuturesPaperPolicyError(f"{name} must be a decimal number") from None
    if not result.is_finite() or (result <= 0 if positive else result < 0):
        qualifier = "positive" if positive else "non-negative"
        raise FuturesPaperPolicyError(f"{name} must be finite and {qualifier}")
    return result


def _fraction(value: object, name: str) -> Decimal:
    result = _decimal(value, name, positive=True)
    if result > 1:
        raise FuturesPaperPolicyError(f"{name} must be in (0, 1]")
    return result


def _positive_int(value: object, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        raise FuturesPaperPolicyError(f"{name} must be a positive integer")
    return value


def _fee_date(value: object, name: str, *, optional: bool = False) -> date | None:
    if value is None or value == "":
        if optional:
            return None
        raise FuturesPaperPolicyError(f"{name} is required")
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if not isinstance(value, str):
        raise FuturesPaperPolicyError(f"{name} must be an ISO date")
    try:
        return date.fromisoformat(value.strip()[:10])
    except ValueError:
        raise FuturesPaperPolicyError(f"{name} must be an ISO date") from None


def _optional_decimal(value: object, name: str) -> Decimal | None:
    if value in (None, ""):
        return None
    return _decimal(value, name)


def _optional_positive_int(value: object, name: str) -> int | None:
    if value in (None, ""):
        return None
    try:
        parsed = int(str(value).strip())
    except (TypeError, ValueError):
        raise FuturesPaperPolicyError(f"{name} must be a positive integer") from None
    if parsed <= 0:
        raise FuturesPaperPolicyError(f"{name} must be a positive integer")
    return parsed


@dataclass(frozen=True, slots=True)
class FuturesPaperFeeSchedule:
    symbol: str
    round_trip_per_contract: Decimal
    execution_per_contract: Decimal
    exit_per_contract: Decimal
    currency: str
    source: str
    verified: bool
    source_url: str
    fee_scope: str
    effective_from: date
    effective_until: date | None
    moex_security_id: str | None = None
    moex_scalper_fee: Decimal | None = None
    moex_negotiated_fee: Decimal | None = None
    moex_exercise_fee: Decimal | None = None
    moex_trade_session_date: date | None = None
    moex_initial_margin_time: str | None = None
    moex_dataversion_seqnum: int | None = None
    moex_fetched_at: str | None = None
    fee_model: str | None = None

    @classmethod
    def from_mapping(cls, symbol: str, raw: Mapping[str, object]) -> "FuturesPaperFeeSchedule":
        if not isinstance(raw, Mapping):
            raise FuturesPaperPolicyError(f"{symbol}: fee schedule must be an object")
        normalized_symbol = str(symbol or "").strip().upper()
        if not normalized_symbol or normalized_symbol.count("@") != 1:
            raise FuturesPaperPolicyError("fee schedule symbol must include an explicit MIC")
        source = str(raw.get("source", "")).strip()
        currency = str(raw.get("currency", "")).strip().upper()
        verified = raw.get("verified")
        source_url = str(raw.get("source_url", "") or "").strip()
        fee_scope = str(raw.get("fee_scope", "") or "").strip().upper()
        if source.lower() in {"", "unknown", "unconfirmed", "none", "null", "n/a"}:
            raise FuturesPaperPolicyError(f"{symbol}: fee source is not confirmed")
        if verified is not True:
            raise FuturesPaperPolicyError(f"{symbol}: fees are not explicitly verified")
        if currency != PAPER_FEE_CURRENCY:
            raise FuturesPaperPolicyError(
                f"{symbol}: fee currency must be explicitly {PAPER_FEE_CURRENCY} for the PAPER account"
            )
        url = urlparse(source_url)
        if url.scheme != "https" or not url.netloc:
            raise FuturesPaperPolicyError(f"{symbol}: verified fee source_url must be an HTTPS URL")
        moex_security_id = str(raw.get("moex_security_id") or "").strip()
        if fee_scope not in {"FINAM_CLIENT_ACTUAL", "MOEX_EXCHANGE_PASSTHROUGH"}:
            raise FuturesPaperPolicyError(
                f"{symbol}: fee_scope must be FINAM_CLIENT_ACTUAL or MOEX_EXCHANGE_PASSTHROUGH"
            )
        if fee_scope == "MOEX_EXCHANGE_PASSTHROUGH":
            if source != "MOEX_ISS_FORTS_SECURITIES" or url.hostname != "iss.moex.com":
                raise FuturesPaperPolicyError(
                    f"{symbol}: MOEX pass-through fees require the official MOEX ISS source"
                )
            expected_security_id = normalized_symbol.split("@", 1)[0].upper()
            if moex_security_id.upper() != expected_security_id:
                raise FuturesPaperPolicyError(
                    f"{symbol}: MOEX security id does not match the exact contract symbol"
                )
        effective_from = _fee_date(raw.get("effective_from"), f"{symbol}.effective_from")
        effective_until = _fee_date(
            raw.get("effective_until"), f"{symbol}.effective_until", optional=True
        )
        if effective_from is None:
            raise FuturesPaperPolicyError(f"{symbol}: effective_from is required")
        if effective_until is not None and effective_until < effective_from:
            raise FuturesPaperPolicyError(f"{symbol}: effective_until precedes effective_from")
        round_trip = _decimal(raw.get("round_trip_per_contract"), f"{symbol}.round_trip_per_contract")
        execution = _decimal(raw.get("execution_per_contract"), f"{symbol}.execution_per_contract")
        exit_fee = _decimal(raw.get("exit_per_contract"), f"{symbol}.exit_per_contract")
        if round_trip != execution + exit_fee:
            raise FuturesPaperPolicyError(f"{symbol}: round_trip_per_contract must equal execution_per_contract + exit_per_contract")
        moex_trade_session_date = _fee_date(
            raw.get("moex_trade_session_date"),
            f"{symbol}.moex_trade_session_date",
            optional=True,
        )
        if (
            fee_scope == "MOEX_EXCHANGE_PASSTHROUGH"
            and moex_trade_session_date != effective_from
        ):
            raise FuturesPaperPolicyError(
                f"{symbol}: MOEX fee effective date must match its trade session date"
            )
        return cls(
            symbol=normalized_symbol, round_trip_per_contract=round_trip,
            execution_per_contract=execution, exit_per_contract=exit_fee,
            currency=currency, source=source, verified=True,
            source_url=source_url, fee_scope=fee_scope,
            effective_from=effective_from, effective_until=effective_until,
            moex_security_id=moex_security_id or None,
            moex_scalper_fee=_optional_decimal(
                raw.get("moex_scalper_fee"), f"{symbol}.moex_scalper_fee"
            ),
            moex_negotiated_fee=_optional_decimal(
                raw.get("moex_negotiated_fee"), f"{symbol}.moex_negotiated_fee"
            ),
            moex_exercise_fee=_optional_decimal(
                raw.get("moex_exercise_fee"), f"{symbol}.moex_exercise_fee"
            ),
            moex_trade_session_date=moex_trade_session_date,
            moex_initial_margin_time=str(raw.get("moex_initial_margin_time") or "").strip() or None,
            moex_dataversion_seqnum=_optional_positive_int(
                raw.get("moex_dataversion_seqnum"),
                f"{symbol}.moex_dataversion_seqnum",
            ),
            moex_fetched_at=str(raw.get("moex_fetched_at") or "").strip() or None,
            fee_model=str(raw.get("fee_model") or "").strip() or None,
        )


@dataclass(frozen=True, slots=True)
class FuturesPaperRiskConfig:
    enabled: bool
    starting_equity: Decimal | None
    risk_per_trade_pct: Decimal | None
    max_daily_loss_pct: Decimal | None
    max_margin_utilization_pct: Decimal | None
    max_consecutive_losses: int | None
    max_open_positions: int | None
    fees: Mapping[str, FuturesPaperFeeSchedule]
    broker_commission_rate: Decimal = Decimal("0")
    broker_commission_source: str = ""
    broker_commission_verified: bool = False
    allow_provisional_profiles: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.fees, Mapping):
            raise FuturesPaperPolicyError("PAPER fee schedules must be a mapping")
        object.__setattr__(self, "fees", MappingProxyType(dict(self.fees)))

    @classmethod
    def from_mapping(cls, raw: Mapping[str, object]) -> "FuturesPaperRiskConfig":
        if not isinstance(raw, Mapping):
            raise FuturesPaperPolicyError("FUTURES_PAPER config must be an object")
        enabled = raw.get("enabled", False)
        if not isinstance(enabled, bool):
            raise FuturesPaperPolicyError("FUTURES_PAPER.enabled must be boolean")

        broker_raw = raw.get("broker_commission", {})
        if broker_raw is None:
            broker_raw = {}
        if not isinstance(broker_raw, Mapping):
            raise FuturesPaperPolicyError("FUTURES_PAPER.broker_commission must be an object")
        broker_rate = _decimal(broker_raw.get("rate", "0"), "broker_commission.rate")
        if broker_rate > 1:
            raise FuturesPaperPolicyError("broker_commission.rate must be a fraction in [0, 1]")
        broker_mode = str(broker_raw.get("mode", "TURNOVER_RATE")).strip().upper()
        broker_source = str(broker_raw.get("source", "")).strip()
        broker_currency = str(broker_raw.get("currency", "")).strip().upper()
        broker_verified = broker_raw.get("verified") is True
        allow_provisional_profiles = raw.get("allow_provisional_profiles", False)
        if not isinstance(allow_provisional_profiles, bool):
            raise FuturesPaperPolicyError("allow_provisional_profiles must be boolean")
        if broker_rate > 0 and (
            broker_mode != "TURNOVER_RATE"
            or broker_currency != PAPER_FEE_CURRENCY
            or broker_source.lower() in {"", "unknown", "unconfirmed", "none", "null", "n/a"}
            or not broker_verified
        ):
            raise FuturesPaperPolicyError(
                "broker turnover commission requires a verified RUB TURNOVER_RATE source"
            )

        # A disabled configuration can be safely loaded before operator setup.
        if not enabled:
            return cls(
                False, None, None, None, None, None, None, {},
                broker_rate, broker_source, broker_verified,
                allow_provisional_profiles,
            )

        required = (
            "starting_equity", "risk_per_trade_pct", "max_daily_loss_pct",
            "max_margin_utilization_pct", "max_consecutive_losses",
            "max_open_positions",
        )
        missing = [key for key in required if raw.get(key) in (None, "")]
        if missing:
            raise FuturesPaperPolicyError("missing required PAPER settings: " + ",".join(missing))

        # Fee schedules are explicitly configured per contract. Finam discovery
        # does not infer exchange fees; an empty map is a valid pre-refresh state,
        # but fee_for(symbol) fails closed for every contract without a verified row.
        fee_raw = raw.get("fees")
        if not isinstance(fee_raw, Mapping):
            raise FuturesPaperPolicyError("PAPER fee schedules must be a mapping")
        fees = {}
        for raw_symbol, schedule in fee_raw.items():
            normalized_symbol = str(raw_symbol or "").strip().upper()
            if normalized_symbol in fees:
                raise FuturesPaperPolicyError(f"duplicate fee schedule symbol: {normalized_symbol}")
            fees[normalized_symbol] = FuturesPaperFeeSchedule.from_mapping(normalized_symbol, schedule)
        return cls(
            enabled=True,
            starting_equity=_decimal(raw["starting_equity"], "starting_equity", positive=True),
            risk_per_trade_pct=_fraction(raw["risk_per_trade_pct"], "risk_per_trade_pct"),
            max_daily_loss_pct=_fraction(raw["max_daily_loss_pct"], "max_daily_loss_pct"),
            max_margin_utilization_pct=_fraction(raw["max_margin_utilization_pct"], "max_margin_utilization_pct"),
            max_consecutive_losses=_positive_int(raw["max_consecutive_losses"], "max_consecutive_losses"),
            max_open_positions=_positive_int(raw["max_open_positions"], "max_open_positions"),
            fees=fees,
            broker_commission_rate=broker_rate,
            broker_commission_source=broker_source,
            broker_commission_verified=broker_verified,
            allow_provisional_profiles=allow_provisional_profiles,
        )

    def fee_for(
        self, symbol: str, *, as_of_date: date | str | None = None,
    ) -> FuturesPaperFeeSchedule:
        if not self.enabled:
            raise FuturesPaperPolicyError("futures PAPER is disabled")
        fee = self.fees.get(str(symbol).strip().upper())
        if fee is None or not fee.verified or fee.currency != PAPER_FEE_CURRENCY:
            raise FuturesPaperPolicyError(
                "VERIFIED_FEE_SCHEDULE_MISSING: verified RUB exchange-fee schedule is missing"
            )
        try:
            as_of = _fee_date(as_of_date, "fee schedule as_of_date") if as_of_date is not None else date.today()
        except FuturesPaperPolicyError:
            raise FuturesPaperPolicyError("EXCHANGE_FEE_SCHEDULE_AS_OF_DATE_INVALID") from None
        if fee.effective_from > as_of:
            raise FuturesPaperPolicyError("EXCHANGE_FEE_SCHEDULE_NOT_YET_EFFECTIVE")
        if fee.effective_until is not None and fee.effective_until < as_of:
            raise FuturesPaperPolicyError("EXCHANGE_FEE_SCHEDULE_EXPIRED")
        return fee

    def fee_schedule_diagnostics(
        self, symbol: str, *, as_of_date: date | str | None = None,
    ) -> dict[str, object]:
        normalized_symbol = str(symbol or "").strip().upper()
        fee = self.fees.get(normalized_symbol)
        if fee is None:
            return {
                "status": "MISSING", "verified": False,
                "fee_scope_required": "FINAM_CLIENT_ACTUAL or MOEX_EXCHANGE_PASSTHROUGH",
                "reason": "VERIFIED_FEE_SCHEDULE_MISSING",
            }
        result: dict[str, object] = {
            "status": "INACTIVE", "verified": bool(fee.verified),
            "currency": fee.currency, "source": fee.source,
            "source_url": fee.source_url, "fee_scope": fee.fee_scope,
            "effective_from": fee.effective_from.isoformat(),
            "effective_until": fee.effective_until.isoformat() if fee.effective_until else None,
            "round_trip_per_contract": str(fee.round_trip_per_contract),
            "execution_per_contract": str(fee.execution_per_contract),
            "exit_per_contract": str(fee.exit_per_contract),
            "moex_security_id": fee.moex_security_id,
            "moex_scalper_fee": (
                str(fee.moex_scalper_fee) if fee.moex_scalper_fee is not None else None
            ),
            "moex_negotiated_fee": (
                str(fee.moex_negotiated_fee) if fee.moex_negotiated_fee is not None else None
            ),
            "moex_exercise_fee": (
                str(fee.moex_exercise_fee) if fee.moex_exercise_fee is not None else None
            ),
            "moex_trade_session_date": (
                fee.moex_trade_session_date.isoformat()
                if fee.moex_trade_session_date else None
            ),
            "moex_initial_margin_time": fee.moex_initial_margin_time,
            "moex_dataversion_seqnum": fee.moex_dataversion_seqnum,
            "moex_fetched_at": fee.moex_fetched_at,
            "fee_model": fee.fee_model,
        }
        try:
            self.fee_for(normalized_symbol, as_of_date=as_of_date)
        except FuturesPaperPolicyError as exc:
            result["reason"] = str(exc)
        else:
            result["status"] = "ACTIVE"
            result["reason"] = None
        return result

    def broker_commission_for(
        self, contract: FuturesContractSpec, price: Decimal | str | int | float,
        quantity: int = 1,
    ) -> Decimal:
        """Calculate the verified tariff rate on actual RUB contract turnover."""
        if self.broker_commission_rate == 0:
            return Decimal(0)
        if not self.broker_commission_verified or not self.broker_commission_source:
            raise FuturesPaperPolicyError("broker turnover commission is not verified")
        if not isinstance(contract, FuturesContractSpec) or contract.currency != PAPER_FEE_CURRENCY:
            raise FuturesPaperPolicyError("broker turnover calculation requires a RUB contract")
        if not contract.has_verified_price_cost or contract.price_cost is None or contract.price_cost <= 0:
            raise FuturesPaperPolicyError(
                f"{contract.symbol}: verified price_cost is required for turnover commission"
            )
        if isinstance(quantity, bool) or not isinstance(quantity, int) or quantity <= 0:
            raise FuturesPaperPolicyError("broker commission quantity must be a positive integer")
        trade_price = _decimal(price, f"{contract.symbol}.turnover_price", positive=True)
        return trade_price * contract.price_cost * Decimal(quantity) * self.broker_commission_rate

    def round_trip_fee_estimate(
        self, *, contract: FuturesContractSpec, entry_price: Decimal | str | int | float,
        direction: str, stop_distance_ticks: int,
        slippage_ticks_per_side: Decimal | str | int | float,
        as_of_date: date | str | None = None,
    ) -> Decimal:
        """Combine fixed exchange fees with a conservative entry/stop broker estimate."""
        schedule = self.fee_for(contract.symbol, as_of_date=as_of_date)
        estimate = schedule.round_trip_per_contract
        if self.broker_commission_rate == 0:
            return estimate
        if (
            not contract.has_verified_price_cost or contract.price_cost is None
            or contract.price_cost <= 0 or contract.currency != PAPER_FEE_CURRENCY
        ):
            raise FuturesPaperPolicyError(
                f"{contract.symbol}: verified RUB price_cost is required for turnover commission"
            )
        if direction not in {"BUY", "SELL"}:
            raise FuturesPaperPolicyError("direction must be BUY or SELL")
        if isinstance(stop_distance_ticks, bool) or not isinstance(stop_distance_ticks, int) or stop_distance_ticks <= 0:
            raise FuturesPaperPolicyError("stop_distance_ticks must be a positive integer")
        price = _decimal(entry_price, f"{contract.symbol}.entry_price", positive=True)
        slippage = _decimal(slippage_ticks_per_side, "slippage_ticks_per_side")
        max_tick = max((contract.price_tick, *(band.tick for band in contract.price_tick_bands)))
        conservative_turnover_price_sum = (
            Decimal(2) * price
            + Decimal(stop_distance_ticks + 2 * int(slippage.to_integral_value(rounding=ROUND_CEILING))) * max_tick
        )
        estimate += conservative_turnover_price_sum * contract.price_cost * self.broker_commission_rate
        return estimate


@dataclass(frozen=True, slots=True)
class FuturesPaperSizingResult:
    quantity: int
    risk_budget: Decimal
    estimated_risk_per_contract: Decimal
    estimated_total_risk: Decimal
    margin_per_contract: Decimal
    estimated_total_margin: Decimal
    estimated_round_trip_fee_per_contract: Decimal


def calculate_futures_paper_position_size(
    *,
    config: FuturesPaperRiskConfig,
    contract: FuturesContractSpec,
    direction: str,
    stop_distance_ticks: int,
    slippage_ticks_per_side: Decimal | str | int | float,
    available_margin: Decimal | str | int | float,
    entry_price: Decimal | str | int | float | None = None,
    account_equity: Decimal | str | int | float | None = None,
    as_of_date: date | str | None = None,
) -> FuturesPaperSizingResult:
    """Size down using whole-tick conservative slippage and margin constraints."""
    if not config.enabled:
        raise FuturesPaperPolicyError("futures PAPER is disabled")
    if config.starting_equity is None or config.risk_per_trade_pct is None or config.max_margin_utilization_pct is None:
        raise FuturesPaperPolicyError("PAPER risk configuration is incomplete")
    if isinstance(stop_distance_ticks, bool) or not isinstance(stop_distance_ticks, int) or stop_distance_ticks <= 0:
        raise FuturesPaperPolicyError("stop_distance_ticks must be a positive integer")
    if direction not in {"BUY", "SELL"}:
        raise FuturesPaperPolicyError("direction must be BUY or SELL")
    if not isinstance(contract, FuturesContractSpec):
        raise FuturesPaperPolicyError("contract must be a validated FuturesContractSpec")
    fees = config.fee_for(contract.symbol, as_of_date=as_of_date)
    if config.broker_commission_rate and entry_price is None:
        raise FuturesPaperPolicyError("entry_price is required for percentage turnover commission")
    if entry_price is None and contract.price_tick_bands:
        raise FuturesPaperPolicyError("entry_price is required for variable tick bands")
    entry_tick_value = contract.tick_value_for(entry_price if entry_price is not None else "1")
    if entry_tick_value is None:
        raise FuturesPaperPolicyError("verified monetary tick value is unavailable at entry_price")
    if contract.price_tick_bands:
        # The stop may cross a price-band boundary. Without an exact stop price,
        # use the largest verified band tick value for the whole stop/slippage
        # estimate; using only the entry band's value could understate risk.
        entry_tick_value = max(
            band.tick * contract.price_cost
            for band in contract.price_tick_bands
        )

    slippage = _decimal(slippage_ticks_per_side, "slippage_ticks_per_side")
    slippage = slippage.to_integral_value(rounding=ROUND_CEILING)
    margin = contract.initial_margin_long if direction == "BUY" else contract.initial_margin_short
    if margin is None:
        raise FuturesPaperPolicyError("verified side-specific initial margin is required")
    available = _decimal(available_margin, "available_margin")
    estimated_round_trip_fee = config.round_trip_fee_estimate(
        contract=contract,
        entry_price=entry_price if entry_price is not None else "1",
        direction=direction,
        stop_distance_ticks=stop_distance_ticks,
        slippage_ticks_per_side=slippage,
        as_of_date=as_of_date,
    )
    per_contract_risk = (
        Decimal(stop_distance_ticks) * entry_tick_value
        + estimated_round_trip_fee
        + Decimal(2) * slippage * entry_tick_value
    )
    if per_contract_risk <= 0:
        raise FuturesPaperPolicyError("estimated risk per contract must be positive")

    # Position risk and portfolio margin limits must scale with current
    # marked equity after realized and unrealized PnL, not remain fixed at
    # the initial deposit. Keep the configured starting equity as a
    # compatibility default for standalone sizing callers.
    sizing_equity = _decimal(
        config.starting_equity if account_equity is None else account_equity,
        "account_equity",
        positive=True,
    )
    risk_budget = sizing_equity * config.risk_per_trade_pct
    margin_budget = min(available, sizing_equity * config.max_margin_utilization_pct)
    risk_quantity = int((risk_budget / per_contract_risk).to_integral_value(rounding=ROUND_DOWN))
    margin_quantity = int((margin_budget / margin).to_integral_value(rounding=ROUND_DOWN))
    raw_quantity = min(risk_quantity, margin_quantity)
    quantity = (raw_quantity // contract.quantity_step) * contract.quantity_step
    if quantity < contract.minimum_quantity:
        raise FuturesPaperPolicyError("risk or margin budget is below the minimum contract quantity")

    contract.validate_quantity(quantity)
    return FuturesPaperSizingResult(
        quantity=quantity,
        risk_budget=risk_budget,
        estimated_risk_per_contract=per_contract_risk,
        estimated_total_risk=per_contract_risk * quantity,
        margin_per_contract=margin,
        estimated_total_margin=margin * quantity,
        estimated_round_trip_fee_per_contract=estimated_round_trip_fee,
    )
