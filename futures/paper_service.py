"""Safe bridge from deterministic futures PAPER simulations to the local ledger.

This service accepts only already-simulated fill reports. It has no broker,
network, order-routing, or live-trading dependency. A report is persisted with
deterministic fill IDs so retrying the same report after a restart is idempotent.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
import json

from futures.contracts import FuturesContractSpec
from futures.paper_execution import (
    FuturesPaperFill,
    FuturesPaperExecutionReport,
    simulate_futures_market_order,
    simulate_futures_passive_limit_fill,
)
from futures.portfolio_state import (
    FuturesPaperFillResult,
    FuturesPaperOrder,
    FuturesPaperStateStore,
)


class FuturesPaperServiceError(ValueError):
    """Raised when a simulated report cannot be safely committed to the PAPER ledger."""


@dataclass(frozen=True, slots=True)
class FuturesPaperCommitResult:
    order: FuturesPaperOrder
    report: FuturesPaperExecutionReport
    fills: tuple[FuturesPaperFillResult, ...]
    replayed: bool


class FuturesPaperExecutionService:
    """Persist simulator output to the durable PAPER ledger; never talks to Finam."""

    def __init__(self, store: FuturesPaperStateStore) -> None:
        self.store = store

    def commit_report(
        self,
        *,
        spec: FuturesContractSpec,
        order_id: str,
        report: FuturesPaperExecutionReport,
    ) -> FuturesPaperCommitResult:
        if not isinstance(spec, FuturesContractSpec):
            raise FuturesPaperServiceError("a verified futures contract specification is required")
        if not isinstance(order_id, str) or not order_id.strip():
            raise FuturesPaperServiceError("a local PAPER order_id must be non-empty text")
        order_key = order_id.strip()
        if not isinstance(report, FuturesPaperExecutionReport):
            raise FuturesPaperServiceError("a valid futures PAPER execution report is required")
        if report.symbol != spec.symbol:
            raise FuturesPaperServiceError("execution report symbol does not match contract")
        if report.side not in {"BUY", "SELL"}:
            raise FuturesPaperServiceError("execution report side is invalid")
        for value, name in (
            (report.requested_quantity, "requested_quantity"),
            (report.filled_quantity, "filled_quantity"),
            (report.remaining_quantity, "remaining_quantity"),
        ):
            if isinstance(value, bool) or not isinstance(value, int):
                raise FuturesPaperServiceError(f"execution report {name} must be an integer")
            if value < 0 or (name == "requested_quantity" and value == 0):
                qualifier = "positive" if name == "requested_quantity" else "non-negative"
                raise FuturesPaperServiceError(f"execution report {name} must be {qualifier}")
        try:
            spec.validate_quantity(report.requested_quantity)
        except ValueError as exc:
            raise FuturesPaperServiceError(str(exc)) from None
        if not isinstance(report.fills, tuple) or any(
            not isinstance(fill, FuturesPaperFill) for fill in report.fills
        ):
            raise FuturesPaperServiceError("execution report fills must be a tuple of valid fill records")
        if report.filled_quantity + report.remaining_quantity != report.requested_quantity:
            raise FuturesPaperServiceError("execution report quantity conservation failed")
        if any(
            isinstance(fill.quantity, bool)
            or not isinstance(fill.quantity, int)
            or fill.quantity <= 0
            or fill.quantity % spec.quantity_step
            for fill in report.fills
        ):
            raise FuturesPaperServiceError("execution report contains an invalid contract quantity")
        if sum(fill.quantity for fill in report.fills) != report.filled_quantity:
            raise FuturesPaperServiceError("execution report fill details do not match filled quantity")
        expected_status = (
            "FILLED" if report.filled_quantity == report.requested_quantity
            else "PARTIAL" if report.filled_quantity else "UNFILLED"
        )
        if report.status != expected_status:
            raise FuturesPaperServiceError("execution report status is inconsistent with its quantities")
        if not isinstance(report.reason, str) or not report.reason.strip():
            raise FuturesPaperServiceError("execution report reason must be non-empty text")
        for fill in report.fills:
            if not isinstance(fill.source, str) or not fill.source.strip():
                raise FuturesPaperServiceError("execution report fill source must be non-empty text")
            try:
                price = Decimal(str(fill.price))
                fee = Decimal(str(fill.fee))
            except (InvalidOperation, TypeError, ValueError):
                raise FuturesPaperServiceError("execution report contains invalid price or fee") from None
            fill_tick = spec.price_tick_for(price)
            if not price.is_finite() or price <= 0 or fill_tick is None or price % fill_tick:
                raise FuturesPaperServiceError("execution report contains an invalid or off-tick fill price")
            if not fee.is_finite() or fee < 0:
                raise FuturesPaperServiceError("execution report contains an invalid fill fee")
            if fill.exchange_fee is None or fill.broker_commission is None:
                raise FuturesPaperServiceError("execution report fee component breakdown is missing")
            try:
                exchange_fee = Decimal(str(fill.exchange_fee))
                broker_commission = Decimal(str(fill.broker_commission))
            except (InvalidOperation, TypeError, ValueError):
                raise FuturesPaperServiceError("execution report fee component breakdown is invalid") from None
            if (
                not exchange_fee.is_finite() or exchange_fee < 0
                or not broker_commission.is_finite() or broker_commission < 0
                or exchange_fee + broker_commission != fee
            ):
                raise FuturesPaperServiceError("execution report fee components do not match fill fee")
        try:
            total_fee = Decimal(str(report.total_fee))
        except (InvalidOperation, TypeError, ValueError):
            raise FuturesPaperServiceError("execution report total_fee is invalid") from None
        if not total_fee.is_finite() or total_fee < 0:
            raise FuturesPaperServiceError("execution report total_fee is invalid")
        if sum((Decimal(str(fill.fee)) for fill in report.fills), Decimal(0)) != total_fee:
            raise FuturesPaperServiceError("execution report fill fees do not match total_fee")
        if report.filled_quantity and report.average_price is None:
            raise FuturesPaperServiceError("filled execution report is missing average_price")
        if not report.filled_quantity and report.average_price is not None:
            raise FuturesPaperServiceError("unfilled execution report cannot have average_price")
        if report.filled_quantity:
            try:
                average_price = Decimal(str(report.average_price))
            except (InvalidOperation, TypeError, ValueError):
                raise FuturesPaperServiceError("execution report average_price is invalid") from None
            if not average_price.is_finite() or average_price <= 0:
                raise FuturesPaperServiceError("execution report average_price is invalid")
            weighted_notional = sum(
                (Decimal(str(fill.price)) * fill.quantity for fill in report.fills),
                Decimal(0),
            )
            if weighted_notional / report.filled_quantity != average_price:
                raise FuturesPaperServiceError("execution report average_price does not match its fills")

        for value, name in (
            (report.latency_ms, "latency_ms"),
            (
                report.configured_latency_ms
                if report.configured_latency_ms is not None else report.latency_ms,
                "configured_latency_ms",
            ),
            (report.adverse_selection_ticks, "adverse_selection_ticks"),
            (report.slippage_ticks, "slippage_ticks"),
        ):
            try:
                parsed_value = Decimal(str(value))
            except (InvalidOperation, TypeError, ValueError):
                raise FuturesPaperServiceError(f"execution report {name} is invalid") from None
            if not parsed_value.is_finite() or parsed_value < 0:
                raise FuturesPaperServiceError(f"execution report {name} is invalid")
            if name in {"adverse_selection_ticks", "slippage_ticks"} and parsed_value != parsed_value.to_integral_value():
                raise FuturesPaperServiceError(f"execution report {name} must be a whole number of ticks")

        report_payload = json.dumps({
            "fee_breakdown_version": 1,
            "symbol": report.symbol,
            "side": report.side,
            "requested_quantity": report.requested_quantity,
            "filled_quantity": report.filled_quantity,
            "remaining_quantity": report.remaining_quantity,
            "status": report.status,
            "average_price": str(report.average_price) if report.average_price is not None else None,
            "total_fee": str(report.total_fee),
            "fills": [
                {
                    "quantity": fill.quantity,
                    "price": str(fill.price),
                    "fee": str(fill.fee),
                    "exchange_fee": str(fill.exchange_fee),
                    "broker_commission": str(fill.broker_commission),
                    "source": fill.source,
                }
                for fill in report.fills
            ],
            "latency_ms": str(report.latency_ms),
            "configured_latency_ms": str(
                report.configured_latency_ms
                if report.configured_latency_ms is not None else report.latency_ms
            ),
            "adverse_selection_ticks": str(report.adverse_selection_ticks),
            "slippage_ticks": str(report.slippage_ticks),
            "reason": report.reason,
        }, sort_keys=True, separators=(",", ":"))

        existing = self.store.get_order(order_key)
        if existing is not None and (
            existing.symbol != spec.symbol
            or existing.side != report.side
            or existing.quantity != report.requested_quantity
        ):
            raise FuturesPaperServiceError("order_id already belongs to a different PAPER order")

        self.store.record_order(
            order_id=order_key,
            symbol=spec.symbol,
            side=report.side,
            quantity=report.requested_quantity,
            execution_report_json=report_payload,
        )
        committed: list[FuturesPaperFillResult] = []
        replayed = existing is not None
        for index, fill in enumerate(report.fills):
            result = self.store.apply_fill(
                spec=spec,
                fill_id=f"{order_key}:fill:{index}",
                order_id=order_key,
                side=report.side,
                quantity=fill.quantity,
                price=fill.price,
                fee=fill.fee,
            )
            committed.append(result)
            replayed = replayed and result.duplicate

        # A simulation is one observation, not a persistent exchange order.
        # Unfilled remainder is explicitly cancelled in PAPER; no later fill is invented.
        if report.status in {"PARTIAL", "UNFILLED"}:
            order = self.store.update_order_status(order_key, "CANCELLED")
        else:
            order = self.store.get_order(order_key)
            if order is None or order.status != "FILLED":
                raise FuturesPaperServiceError("fully filled report was not fully committed to the PAPER ledger")

        return FuturesPaperCommitResult(
            order=order,
            report=report,
            fills=tuple(committed),
            replayed=replayed,
        )

    def recover_report(
        self, *, spec: FuturesContractSpec, order_id: str,
    ) -> FuturesPaperCommitResult:
        """Resume an interrupted commit from its immutable SQLite execution report."""
        if not isinstance(spec, FuturesContractSpec):
            raise FuturesPaperServiceError("a verified futures contract specification is required")
        if not isinstance(order_id, str) or not order_id.strip():
            raise FuturesPaperServiceError("a local PAPER order_id must be non-empty text")
        order_key = order_id.strip()
        payload = self.store.get_execution_report(order_key)
        if payload is None:
            raise FuturesPaperServiceError("persisted execution report is missing; re-simulation is forbidden")
        try:
            data = json.loads(payload)
            if (
                not isinstance(data, dict)
                or type(data.get("fee_breakdown_version")) is not int
                or data.get("fee_breakdown_version") != 1
                or not isinstance(data.get("fills"), list)
            ):
                raise ValueError("invalid report payload or missing fee attribution")
            required_strings = ("symbol", "side", "status", "total_fee", "latency_ms",
                                "adverse_selection_ticks", "reason")
            if any(not isinstance(data.get(key), str) for key in required_strings):
                raise ValueError("invalid report field types")
            integer_fields = ("requested_quantity", "filled_quantity", "remaining_quantity")
            if any(type(data.get(key)) is not int for key in integer_fields):
                raise ValueError("invalid report quantity types")
            slippage_raw = data.get("slippage_ticks", "0")
            configured_latency_raw = data.get("configured_latency_ms", data["latency_ms"])
            if not isinstance(slippage_raw, str) or not isinstance(configured_latency_raw, str):
                raise ValueError("invalid slippage ticks")
            average_raw = data.get("average_price")
            if average_raw is not None and not isinstance(average_raw, str):
                raise ValueError("invalid average price type")
            if not isinstance(data["fills"], list):
                raise ValueError("invalid fill collection")
            parsed_fills = []
            for item in data["fills"]:
                if not isinstance(item, dict):
                    raise ValueError("invalid fill record")
                if type(item.get("quantity")) is not int or item["quantity"] <= 0:
                    raise ValueError("invalid fill quantity")
                if any(not isinstance(item.get(field), str) for field in (
                    "price", "fee", "exchange_fee", "broker_commission"
                )):
                    raise ValueError("invalid fill numeric types")
                if not isinstance(item.get("source"), str) or not item["source"].strip():
                    raise ValueError("invalid fill source")
                parsed_fills.append(FuturesPaperFill(
                    quantity=item["quantity"],
                    price=Decimal(item["price"]),
                    fee=Decimal(item["fee"]),
                    source=item["source"],
                    exchange_fee=Decimal(item["exchange_fee"]),
                    broker_commission=Decimal(item["broker_commission"]),
                ))
            fills = tuple(parsed_fills)
            report = FuturesPaperExecutionReport(
                symbol=data["symbol"],
                side=data["side"],
                requested_quantity=data["requested_quantity"],
                filled_quantity=data["filled_quantity"],
                remaining_quantity=data["remaining_quantity"],
                status=data["status"],
                average_price=Decimal(average_raw) if average_raw is not None else None,
                total_fee=Decimal(data["total_fee"]),
                fills=fills,
                latency_ms=Decimal(data["latency_ms"]),
                configured_latency_ms=Decimal(configured_latency_raw),
                adverse_selection_ticks=Decimal(data["adverse_selection_ticks"]),
                slippage_ticks=Decimal(slippage_raw),
                reason=data["reason"],
            )
        except (KeyError, TypeError, ValueError, InvalidOperation, OverflowError):
            raise FuturesPaperServiceError("persisted execution report is invalid") from None
        return self.commit_report(spec=spec, order_id=order_key, report=report)

    def simulate_and_commit_market_order(self, *, spec: FuturesContractSpec, order_id: str, **kwargs) -> FuturesPaperCommitResult:
        report = simulate_futures_market_order(spec=spec, **kwargs)
        return self.commit_report(spec=spec, order_id=order_id, report=report)

    def simulate_and_commit_passive_limit(self, *, spec: FuturesContractSpec, order_id: str, **kwargs) -> FuturesPaperCommitResult:
        report = simulate_futures_passive_limit_fill(spec=spec, **kwargs)
        return self.commit_report(spec=spec, order_id=order_id, report=report)
