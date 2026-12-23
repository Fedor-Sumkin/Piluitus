"""Isolated Futures runtime: no equity strategy, Telegram, or order routing imports."""
from __future__ import annotations

import asyncio
import json
import logging
import time
import threading
from functools import wraps
from math import isfinite
from typing import Any, Callable, Mapping
from datetime import date, datetime, timezone

from app.market_data import FuturesMarketDataManager
from exchange.finam_client import FinamBrokerClient
from futures.contract_registry import FuturesContractRegistry
from futures.research import FuturesResearchShadow, _event_datetime
from futures.research_diagnostics import FuturesResearchDiagnostics
from futures.research_journal import FuturesResearchJournal
from futures.volume_diagnostics import FuturesFeedVolumeDiagnostics
from futures.finam_market_data_units import (
    FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE,
    PROVISIONAL_FINAM_RTSX_RESEARCH_UNIT_EVIDENCE,
    build_finam_rtsx_futures_unit_profile,
    build_provisional_finam_rtsx_futures_research_unit_profile,
    is_verified_order_flow_unit_evidence,
)
from futures.paper_readiness import (
    build_futures_paper_readiness, build_readiness_reason_details,
)
from futures.session_calendar import (
    FuturesSessionCalendar, finam_schedule_diagnostics,
    finam_schedule_to_calendar_profile,
)
from futures.finam_account import fetch_finam_account_snapshot
from futures.reconciliation import reconcile_futures_account
from decimal import Decimal

from futures.portfolio_state import FuturesPaperStateStore
from futures.paper_control import FuturesPaperOperatorControl
from futures.paper_worker import FuturesPaperWorker
from futures.paper_pipeline import FuturesPaperPipeline
from futures.research_paper_bridge import FuturesResearchPaperBridge
from futures.paper_runtime import FuturesPaperRuntime
from futures.paper_exit_manager import FuturesPaperExitManager
from futures.paper_service import FuturesPaperExecutionService
from futures.paper_policy import (
    FuturesPaperRiskConfig, FuturesPaperFeeSchedule, FuturesPaperPolicyError,
)
from futures.moex_fee_schedule import MoexFuturesFeeScheduleProvider
from futures.paper_soak import FuturesPaperSoakError, FuturesPaperSoakMonitor
from monitoring.futures_logging import futures_log_status
from monitoring.resource_usage import ProcessResourceMonitor
logger = logging.getLogger("Piluitus.FuturesApp")


def _should_defer_futures_catalog_refresh(market_state: object) -> bool:
    """Avoid expensive catalog discovery while the Finam WebSocket is recovering."""
    return str(market_state or "").strip().upper() == "RECONNECTING"


def validate_order_flow_units(
    raw: str | Mapping[str, Any] | None,
    *,
    allow_provisional: bool = False,
    allow_provisional_research: bool | None = None,
) -> tuple[dict[str, dict[str, Any]], list[dict[str, Any]]]:
    """Validate unit mappings; provisional scales are explicitly Research-only.

    allow_provisional remains a compatibility alias for older callers. It
    never grants PAPER eligibility or labels provisional quantities as contracts.
    """
    if allow_provisional_research is None:
        allow_provisional_research = allow_provisional
    if isinstance(raw, Mapping):
        value: Any = dict(raw)
    elif isinstance(raw, str) and raw.strip():
        try:
            value = json.loads(raw)
        except (TypeError, ValueError):
            return {}, [{"symbol": "", "reasons": ["UNIT_MAP_INVALID_JSON"]}]
    else:
        return {}, []
    if not isinstance(value, dict):
        return {}, [{"symbol": "", "reasons": ["UNIT_MAP_MUST_BE_OBJECT"]}]

    from decimal import Decimal, InvalidOperation
    from futures.contracts import PriceTickBand
    accepted: dict[str, dict[str, Any]] = {}
    rejected: list[dict[str, Any]] = []
    normalized_root_counts: dict[str, int] = {}
    for raw_root in value:
        normalized_root = str(raw_root or "").strip().upper()
        normalized_root_counts[normalized_root] = normalized_root_counts.get(normalized_root, 0) + 1

    for raw_root, raw_spec in value.items():
        root = str(raw_root or "").strip().upper()
        reasons: list[str] = []
        if not isinstance(raw_root, str):
            reasons.append("UNIT_MAP_ROOT_MUST_BE_STRING")
        elif raw_root != raw_root.strip() or not root or "@" in root or any(ch.isspace() for ch in root):
            reasons.append("UNIT_MAP_ROOT_INVALID")
        if normalized_root_counts.get(root, 0) > 1:
            reasons.append("UNIT_MAP_DUPLICATE_NORMALIZED_ROOT")
        if not isinstance(raw_spec, Mapping):
            rejected.append({"symbol": root, "reasons": ["UNIT_SPEC_MUST_BE_OBJECT"]})
            continue

        finam_symbol = str(raw_spec.get("finam_symbol") or "").strip().upper()
        if finam_symbol.count("@") != 1 or finam_symbol.split("@", 1)[0] != root:
            reasons.append("EXACT_FINAM_SYMBOL_REQUIRED")
        elif not finam_symbol.split("@", 1)[1] or any(ch.isspace() for ch in finam_symbol):
            reasons.append("EXACT_FINAM_SYMBOL_INVALID")

        declared_unit = str(raw_spec.get("quantity_unit") or "").strip().upper()
        if declared_unit not in {"CONTRACTS", "RAW_FEED_UNITS"}:
            reasons.append("NORMALIZED_QUANTITY_UNIT_INVALID")

        def positive_multiplier(field: str) -> int | str | None:
            raw_number = raw_spec.get(field)
            if isinstance(raw_number, bool) or raw_number in (None, ""):
                return None
            try:
                number = Decimal(str(raw_number))
                if not number.is_finite() or number <= 0:
                    return None
                return int(number) if number == number.to_integral_value() else str(number.normalize())
            except (InvalidOperation, TypeError, ValueError, OverflowError):
                return None

        book_multiplier = positive_multiplier("book_lot_size")
        if book_multiplier is None:
            reasons.append("BOOK_LOT_SIZE_EXPLICIT_POSITIVE_MULTIPLIER_REQUIRED")
        book_evidence = str(raw_spec.get("book_lot_size_evidence") or "").strip().upper()
        provider_book_evidence = (
            book_evidence == FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE
        )
        provider_book_evidence_valid = (
            provider_book_evidence
            and finam_symbol.endswith("@RTSX")
            and declared_unit == "CONTRACTS"
            and book_multiplier == 1
        )
        book_evidence_valid = (
            is_verified_order_flow_unit_evidence(book_evidence)
            and (
                not provider_book_evidence
                or provider_book_evidence_valid
            )
        ) or (
            allow_provisional_research
            and book_evidence == PROVISIONAL_FINAM_RTSX_RESEARCH_UNIT_EVIDENCE
        )
        if provider_book_evidence and not provider_book_evidence_valid:
            reasons.append("FINAM_RTSX_DOCUMENTED_UNITS_REQUIRE_RTSX_CONTRACTS_1_TO_1")
        elif not book_evidence:
            reasons.append("BOOK_LOT_SIZE_CONTROLLED_RECONCILIATION_REQUIRED")
        elif not book_evidence_valid:
            reasons.append("BOOK_LOT_SIZE_EVIDENCE_NOT_ACCEPTED")

        try:
            price_tick = Decimal(str(raw_spec.get("price_tick")))
            if not price_tick.is_finite() or price_tick <= 0:
                raise InvalidOperation
        except (InvalidOperation, TypeError, ValueError):
            price_tick = None
            reasons.append("PRICE_TICK_EXPLICIT_POSITIVE_VALUE_REQUIRED")

        normalized_bands: tuple[dict[str, str | None], ...] = ()
        raw_bands = raw_spec.get("price_tick_bands")
        if raw_bands not in (None, (), []):
            if not isinstance(raw_bands, (list, tuple)):
                reasons.append("PRICE_TICK_BANDS_INVALID")
            else:
                try:
                    parsed_bands = []
                    for raw_band in raw_bands:
                        if isinstance(raw_band, PriceTickBand):
                            band = raw_band
                        elif isinstance(raw_band, Mapping):
                            band = PriceTickBand(
                                min_price=raw_band.get("min_price"),
                                max_price=raw_band.get("max_price"),
                                tick=raw_band.get("tick"),
                            )
                        else:
                            raise ValueError("tick band must be an object")
                        parsed_bands.append(band)
                    parsed_bands.sort(
                        key=lambda band: band.min_price
                        if band.min_price is not None else Decimal("-Infinity")
                    )
                    for previous, current in zip(parsed_bands, parsed_bands[1:]):
                        if previous.max_price is None or current.min_price is None:
                            raise ValueError("unbounded tick bands overlap")
                        if previous.max_price > current.min_price:
                            raise ValueError("tick bands overlap")
                    normalized_bands = tuple({
                        "min_price": str(band.min_price) if band.min_price is not None else None,
                        "max_price": str(band.max_price) if band.max_price is not None else None,
                        "tick": str(band.tick),
                    } for band in parsed_bands)
                    if not normalized_bands:
                        reasons.append("PRICE_TICK_BANDS_EMPTY")
                except (TypeError, ValueError):
                    reasons.append("PRICE_TICK_BANDS_INVALID")

        declared_trade_unit = str(
            raw_spec.get("trade_quantity_unit") or declared_unit
        ).strip().upper()
        if declared_trade_unit not in {"CONTRACTS", "RAW_FEED_UNITS"}:
            reasons.append("TRADE_NORMALIZED_QUANTITY_UNIT_INVALID")

        trade_multiplier = None
        trade_evidence = str(raw_spec.get("trade_size_multiplier_evidence") or "").strip().upper()
        if raw_spec.get("trade_size_multiplier") not in (None, ""):
            trade_multiplier = positive_multiplier("trade_size_multiplier")
            if trade_multiplier is None:
                reasons.append("TRADE_SIZE_MULTIPLIER_INVALID")
            provider_trade_evidence = (
                trade_evidence == FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE
            )
            provider_trade_evidence_valid = (
                provider_trade_evidence
                and finam_symbol.endswith("@RTSX")
                and declared_trade_unit == "CONTRACTS"
                and trade_multiplier == 1
            )
            trade_evidence_valid = (
                is_verified_order_flow_unit_evidence(trade_evidence)
                and (
                    not provider_trade_evidence
                    or provider_trade_evidence_valid
                )
            ) or (
                allow_provisional_research
                and trade_evidence == PROVISIONAL_FINAM_RTSX_RESEARCH_UNIT_EVIDENCE
            )
            if provider_trade_evidence and not provider_trade_evidence_valid:
                reasons.append("FINAM_RTSX_DOCUMENTED_UNITS_REQUIRE_RTSX_CONTRACTS_1_TO_1")
            elif not trade_evidence:
                reasons.append("TRADE_SIZE_MULTIPLIER_CONTROLLED_RECONCILIATION_REQUIRED")
            elif not trade_evidence_valid:
                reasons.append("TRADE_SIZE_MULTIPLIER_EVIDENCE_NOT_ACCEPTED")
        elif trade_evidence:
            reasons.append("TRADE_SIZE_EVIDENCE_WITHOUT_MULTIPLIER")

        if reasons:
            rejected.append({"symbol": root, "reasons": list(dict.fromkeys(reasons))})
            continue
        book_verified = is_verified_order_flow_unit_evidence(book_evidence)
        book_provisional = book_evidence == PROVISIONAL_FINAM_RTSX_RESEARCH_UNIT_EVIDENCE
        trade_verified = (
            trade_multiplier is not None
            and is_verified_order_flow_unit_evidence(trade_evidence)
        )
        trade_provisional = (
            trade_multiplier is not None
            and trade_evidence == PROVISIONAL_FINAM_RTSX_RESEARCH_UNIT_EVIDENCE
        )
        book_unit = "CONTRACTS" if book_verified else "RAW_FEED_UNITS"
        trade_unit = (
            "CONTRACTS" if trade_verified
            else "RAW_FEED_UNITS" if trade_provisional
            else "UNKNOWN"
        )
        unit_status = (
            "VERIFIED" if book_verified and trade_verified
            else "PROVISIONAL" if book_provisional or trade_provisional
            else "PARTIAL"
        )
        normalized = dict(raw_spec)
        normalized.update({
            "finam_symbol": finam_symbol,
            "quantity_unit": book_unit,
            "trade_quantity_unit": trade_unit,
            "book_lot_size": book_multiplier,
            "book_lot_size_evidence": book_evidence,
            "price_tick": str(price_tick),
            "book_unit_status": "VERIFIED" if book_verified else "PROVISIONAL",
            "trade_unit_status": (
                "VERIFIED" if trade_verified
                else "PROVISIONAL" if trade_provisional
                else "UNKNOWN"
            ),
            "unit_mapping_status": unit_status,
        })
        if book_evidence == FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE:
            normalized["market_data_source_unit"] = str(
                raw_spec.get("market_data_source_unit") or "LOTS"
            ).strip().upper()
        if (
            book_evidence == FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE
            or trade_evidence == FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE
        ):
            normalized["unit_evidence_source"] = (
                raw_spec.get("source")
                or FINAM_RTSX_FUTURES_MARKET_DATA_UNIT_EVIDENCE
            )
        if normalized_bands:
            normalized["price_tick_bands"] = normalized_bands
        else:
            normalized.pop("price_tick_bands", None)
        if trade_multiplier is not None:
            normalized["trade_size_multiplier"] = trade_multiplier
            normalized["trade_size_multiplier_evidence"] = trade_evidence
        else:
            normalized.pop("trade_size_multiplier", None)
            normalized.pop("trade_size_multiplier_evidence", None)
        accepted[root] = normalized

    return accepted, rejected


def load_order_flow_units(
    raw: str | Mapping[str, Any] | None, *, allow_provisional: bool = False,
) -> dict[str, Any]:
    """Return only validated mappings safe for normalized Futures research."""
    accepted, rejected = validate_order_flow_units(raw, allow_provisional=allow_provisional)
    for item in rejected:
        logger.error(
            "Futures unit mapping rejected symbol=%s reasons=%s",
            item.get("symbol") or "<map>",
            ",".join(item.get("reasons", [])),
        )
    return accepted


def _serialize_finam_control_plane(method):
    """Serialize REST control-plane actions that share one Finam JWT/account context."""
    @wraps(method)
    async def wrapped(self, *args, **kwargs):
        async with self._finam_control_lock:
            return await method(self, *args, **kwargs)
    return wrapped


class FuturesRuntime:
    """Owns Futures metadata, normalized market data, and shadow research only."""

    def __init__(
        self,
        *,
        finam_token: str = "",
        finam_demo: bool = True,
        order_flow_units: str | Mapping[str, Any] | None = None,
        allowed_mics: tuple[str, ...] | list[str] = ("RTSX",),
        paper_config: Mapping[str, Any] | None = None,
        session_calendars: Mapping[str, Any] | None = None,
        market_data_config: Mapping[str, Any] | None = None,
        broker_factory: Callable[..., Any] = FinamBrokerClient,
        moex_fee_provider: Any | None = None,
    ) -> None:
        self._runtime_started_at = datetime.now(timezone.utc)
        self._runtime_started_monotonic = time.monotonic()
        self.resource_monitor = ProcessResourceMonitor()
        self._finam_control_lock = asyncio.Lock()
        self._close_lock = asyncio.Lock()
        self._close_complete = False
        self._finam_token = str(finam_token or "").strip()
        self._finam_demo = bool(finam_demo)
        self._broker_factory = broker_factory
        self._allowed_mics = frozenset(str(x).strip().upper() for x in allowed_mics if str(x).strip())
        self._paper_config = dict(paper_config or {"enabled": False})
        configured_fees = self._paper_config.get("fees", {})
        self._configured_paper_fees = (
            dict(configured_fees) if isinstance(configured_fees, Mapping) else {}
        )
        raw_moex_fee_config = self._paper_config.get("exchange_fee_source", {})
        self._moex_fee_source_config = (
            dict(raw_moex_fee_config)
            if isinstance(raw_moex_fee_config, Mapping) else {}
        )
        self._moex_fee_refresh_interval_sec = float(
            self._moex_fee_source_config.get("refresh_interval_sec", 1800)
        )
        self._moex_fee_timeout_sec = float(
            self._moex_fee_source_config.get("timeout_sec", 5)
        )
        if any(
            not isfinite(value) or value <= 0
            for value in (
                self._moex_fee_refresh_interval_sec,
                self._moex_fee_timeout_sec,
            )
        ):
            raise ValueError("MOEX fee source intervals and timeout must be positive finite numbers")
        self._moex_fee_provider = moex_fee_provider
        if self._moex_fee_provider is None and self._moex_fee_source_config.get("enabled") is True:
            self._moex_fee_provider = MoexFuturesFeeScheduleProvider(
                timeout_sec=self._moex_fee_timeout_sec,
            )
        self._moex_fee_last_refresh_monotonic: float | None = None
        self._moex_dynamic_fee_schedules: dict[str, dict[str, Any]] = {}
        self._moex_fee_status: dict[str, Any] = {
            "status": "NOT_REFRESHED" if self._moex_fee_provider is not None else "DISABLED",
            "source": "MOEX_ISS_FORTS_SECURITIES",
            "source_url": "https://iss.moex.com/iss/engines/futures/markets/forts/securities.json",
            "requested_symbols": [],
            "available_symbols": [],
            "fresh_symbols": [],
            "missing_symbols": [],
            "errors": {},
            "scalper_discount_applied": False,
            "fee_model": "BUYSELLFEE_STANDARD_TAKER; MAKER_NON_ADDRESSED_ZERO",
        }
        self._session_calendars = dict(session_calendars or {})
        self._session_calendar = FuturesSessionCalendar(self._session_calendars)
        self._market_data_config = dict(market_data_config or {})
        self._allow_provisional_research_units = (
            self._market_data_config.get("allow_provisional_market_data_units_for_research") is True
            or self._market_data_config.get("allow_provisional_contract_units") is True
        )

        self._base_order_flow_units: dict[str, dict[str, Any]] = {}
        if isinstance(order_flow_units, Mapping):
            self._configured_order_flow_units = dict(order_flow_units)
        elif isinstance(order_flow_units, str) and order_flow_units.strip():
            try:
                parsed_units = json.loads(order_flow_units)
                self._configured_order_flow_units = (
                    parsed_units if isinstance(parsed_units, dict) else {}
                )
            except (TypeError, ValueError):
                self._configured_order_flow_units = {}
        else:
            self._configured_order_flow_units = {}
        raw_exchange_time_validation = self._market_data_config.get(
            "validate_exchange_timestamps", True
        )
        self._validate_exchange_timestamps = (
            raw_exchange_time_validation is True
            or str(raw_exchange_time_validation).strip().lower() in {"1", "true", "yes", "on"}
        )

        def positive_config_seconds(name: str, default: float) -> float:
            value = self._market_data_config.get(name, default)
            if isinstance(value, bool):
                raise ValueError(f"{name} must be a positive number")
            try:
                parsed = float(value)
            except (TypeError, ValueError, OverflowError):
                raise ValueError(f"{name} must be a positive number") from None
            if not isfinite(parsed) or parsed <= 0:
                raise ValueError(f"{name} must be a positive number")
            return parsed

        # Exchange timestamps and receive-time freshness serve different purposes,
        # but neither may admit an event older than the PAPER feed freshness window.
        self._max_book_age_sec = positive_config_seconds("max_book_age_sec", 1.5)
        self._max_trade_age_sec = positive_config_seconds("max_trade_age_sec", 3.0)
        self._configured_max_exchange_book_age_sec = positive_config_seconds(
            "max_exchange_book_age_sec", self._max_book_age_sec
        )
        self._configured_max_exchange_trade_age_sec = positive_config_seconds(
            "max_exchange_trade_age_sec", self._max_trade_age_sec
        )
        self._max_exchange_book_age_sec = min(
            self._configured_max_exchange_book_age_sec, self._max_book_age_sec
        )
        self._max_exchange_trade_age_sec = min(
            self._configured_max_exchange_trade_age_sec, self._max_trade_age_sec
        )
        self._max_exchange_future_skew_sec = positive_config_seconds(
            "max_exchange_future_skew_sec", 2.0
        )
        self._exchange_time_validation = {
            "enabled": self._validate_exchange_timestamps,
            "configured_max_exchange_book_age_sec": self._configured_max_exchange_book_age_sec,
            "configured_max_exchange_trade_age_sec": self._configured_max_exchange_trade_age_sec,
            "max_book_receive_age_sec": self._max_book_age_sec,
            "max_trade_receive_age_sec": self._max_trade_age_sec,
            "max_exchange_future_skew_sec": self._max_exchange_future_skew_sec,
            "future_timestamp_bucket_semantics": (
                "FUTURE_WITHIN_TOLERANCE is accepted clock skew; "
                "FUTURE_BEYOND_TOLERANCE is rejected"
            ),
            "order_book_delta_chain_invalidations": 0,
            "last_invalidated_symbol": None,
            "last_invalidation_reason": None,
            "checked": 0,
            "rejected_stale_order_book": 0,
            "rejected_stale_trades": 0,
            "rejected_future": 0,
            "rejected_missing_or_invalid": 0,
            "last_event_age_sec": None,
            "socket_ingress_age_sec": {"order_book": None, "trades": None},
            "max_socket_ingress_age_sec": {"order_book": None, "trades": None},
            "socket_ingress_age_samples": {"order_book": 0, "trades": 0},
            "socket_ingress_age_buckets": {
                "order_book": {"PROVIDER_TIMESTAMP_AHEAD_OF_INGRESS": 0, "0_TO_1_SEC": 0, "1_TO_3_SEC": 0, "3_TO_10_SEC": 0, "10_TO_30_SEC": 0, "OVER_30_SEC": 0, "INVALID": 0},
                "trades": {"PROVIDER_TIMESTAMP_AHEAD_OF_INGRESS": 0, "0_TO_1_SEC": 0, "1_TO_3_SEC": 0, "3_TO_10_SEC": 0, "10_TO_30_SEC": 0, "OVER_30_SEC": 0, "INVALID": 0},
            },
            "event_age_buckets": {
                "order_book": {
                    "FUTURE_WITHIN_TOLERANCE": 0, "FUTURE_BEYOND_TOLERANCE": 0, "0_TO_1_SEC": 0, "1_TO_3_SEC": 0,
                    "3_TO_10_SEC": 0, "10_TO_30_SEC": 0, "OVER_30_SEC": 0,
                },
                "trades": {
                    "FUTURE_WITHIN_TOLERANCE": 0, "FUTURE_BEYOND_TOLERANCE": 0, "0_TO_1_SEC": 0, "1_TO_3_SEC": 0,
                    "3_TO_10_SEC": 0, "10_TO_30_SEC": 0, "OVER_30_SEC": 0,
                },
            },
            "max_event_age_sec": {"order_book": None, "trades": None},
            "last_event_type": None,
            "last_symbol": None,
            "last_rejection": None,
        }

        def positive_config_integer(name: str, default: int) -> int:
            value = self._market_data_config.get(name, default)
            if isinstance(value, bool):
                raise ValueError(f"{name} must be a positive integer")
            try:
                parsed = float(value)
            except (TypeError, ValueError, OverflowError):
                raise ValueError(f"{name} must be a positive integer") from None
            if not isfinite(parsed) or parsed <= 0 or not parsed.is_integer():
                raise ValueError(f"{name} must be a positive integer")
            return int(parsed)

        self._market_data_queue_capacity = positive_config_integer("queue_capacity", 5000)
        self._max_queue_depth_for_ready = positive_config_integer("max_queue_depth_for_ready", 100)
        if self._max_queue_depth_for_ready > self._market_data_queue_capacity:
            raise ValueError("max_queue_depth_for_ready cannot exceed queue_capacity")
        self._paper_soak_monitor = FuturesPaperSoakMonitor(
            duration_sec=self._market_data_config.get("paper_soak_duration_sec", 7200),
            sample_interval_sec=self._market_data_config.get("paper_soak_sample_interval_sec", 5),
            max_sample_gap_sec=self._market_data_config.get("paper_soak_max_sample_gap_sec", 15),
            min_contracts=positive_config_integer("paper_soak_min_contracts", 2),
            max_queue_depth=self._max_queue_depth_for_ready,
        )
        self._paper_soak_task: asyncio.Task | None = None
        self._paper_soak_last_audit_monotonic = 0.0
        self._paper_soak_journal_baseline: dict[str, int] | None = None
        self.broker: Any | None = None
        self.registry = FuturesContractRegistry()
        self.units, self._invalid_unit_mappings = validate_order_flow_units(
            order_flow_units,
            allow_provisional_research=self._allow_provisional_research_units,
        )
        self._provisional_unit_symbols = {
            str(item.get("finam_symbol") or "").strip().upper()
            for item in self.units.values()
            if isinstance(item, Mapping)
            and item.get("unit_mapping_status") != "VERIFIED"
        }
        self.research = FuturesResearchShadow(self.units) if self.units else None
        self.diagnostics = FuturesResearchDiagnostics(history_limit=100)
        journal_path = str(self._market_data_config.get("research_journal_path", "logs/futures/research.sqlite3") or "").strip()
        self.research_journal = FuturesResearchJournal(
            journal_path or "logs/futures/research.sqlite3",
            queue_capacity=positive_config_integer("research_journal_queue_capacity", 20000),
            batch_size=positive_config_integer("research_journal_batch_size", 250),
            flush_interval_sec=self._market_data_config.get("research_journal_flush_interval_sec", 1.0),
            retention_days=positive_config_integer("research_journal_retention_days", 30),
            max_file_bytes=positive_config_integer("research_journal_max_file_bytes", 10 * 1024 * 1024),
            market_event_aggregation_interval_sec=self._market_data_config.get(
                "research_journal_market_event_aggregation_sec", 15.0
            ),
        )
        self._system_metrics_interval_sec = max(
            30.0, float(self._market_data_config.get("system_metrics_interval_sec", 60))
        )
        self._last_system_metrics_monotonic = 0.0
        volume_storage_path = str(self._market_data_config.get("diagnostics_storage_path", "") or "").strip()
        try:
            max_diagnostic_rows = int(self._market_data_config.get("max_diagnostic_contract_rows", 100))
        except (TypeError, ValueError, OverflowError):
            max_diagnostic_rows = 100
        self.volume_diagnostics = FuturesFeedVolumeDiagnostics(
            history_limit=20, storage_path=volume_storage_path,
            max_contract_event_rows=max_diagnostic_rows,
        )
        paper_state_path = str(self._market_data_config.get(
            "paper_state_database_path", "data/futures/paper_state.sqlite3"
        ) or "").strip()
        self.paper_state = FuturesPaperStateStore(paper_state_path) if paper_state_path else None
        self._paper_ledger_audit: dict[str, Any] = {
            "available": False,
            "consistent": False,
            "issues": ["PAPER_STATE_STORE_UNAVAILABLE"],
            "checked_at": datetime.now(timezone.utc).isoformat(),
        }
        self._last_account_reconciliation: dict[str, Any] | None = None
        if self.paper_state is not None:
            checked_at = datetime.now(timezone.utc).isoformat()
            try:
                ledger_report = self.paper_state.audit_ledger(require_execution_reports=True, require_fee_breakdown=True)
                self._paper_ledger_audit = {
                    "available": True,
                    "consistent": ledger_report.consistent,
                    "issues": list(ledger_report.issues),
                    "checked_at": checked_at,
                }
            except Exception as exc:
                self._paper_ledger_audit = {
                    "available": False,
                    "consistent": False,
                    "issues": [f"PAPER_LEDGER_AUDIT_ERROR:{type(exc).__name__}"],
                    "checked_at": checked_at,
                }
            try:
                latest = self.paper_state.latest_reconciliation()
            except Exception as exc:
                latest = None
                logger.warning("Unable to restore last futures reconciliation: %s", type(exc).__name__)
            if latest is not None:
                reasons = list(latest.get("reasons") or ())
                trusted = bool(latest.get("trusted"))
                consistent = bool(latest.get("consistent"))
                source = str(latest.get("source") or "")
                snapshot_complete = (
                    source == "FINAM_READ_ONLY"
                    and "SNAPSHOT_INCOMPLETE" not in reasons
                )
                scope_blocked = any(reason.startswith((
                    "ACCOUNT_ID_", "FINAM_ACCOUNT_SCOPE_", "FINAM_SESSION_CHANGED_",
                    "SNAPSHOT_ACCOUNT_ID_", "SNAPSHOT_ACCOUNT_",
                )) for reason in reasons)
                self._last_account_reconciliation = {
                    "status": "CONSISTENT" if trusted and consistent else "BLOCKED",
                    "trusted": trusted,
                    "consistent": consistent,
                    "source": source,
                    "account_scope": (
                        "MATCHED" if snapshot_complete and not scope_blocked else "BLOCKED"
                    ),
                    "observed_at": latest.get("observed_at"),
                    "attempted_at": latest.get("attempted_at"),
                    "audit_id": latest.get("id"),
                    "snapshot_complete": snapshot_complete,
                    "snapshot_reasons": reasons,
                    "reasons": reasons,
                    "positions_count": None,
                    "orders_count": None,
                    "read_only": True,
                    "state_repair_performed": False,
                    "order_actions_performed": False,
                    "restored_from_history": True,
                    "freshness": "HISTORICAL_REQUIRES_NEW_RECONCILIATION",
                }
        self._connection_status = "NOT_CONNECTED"
        self._connection_error: str | None = None
        self._connected = False
        self._closed = False
        self.market_manager: FuturesMarketDataManager | None = None
        self._active_market_symbols: frozenset[str] = frozenset()
        self._feed_validation = {
            "received": 0, "accepted": 0, "unexpected_symbol": 0, "malformed": 0,
            "duplicate_trade_id": 0, "research_rejected": 0,
            "last_research_rejection_reason": None,
            "research_rejection_reasons": {},
        }
        self._research_pipeline_metrics: dict[str, Any] = {
            "ingest_attempted": 0,
            "ingest_rejected": 0,
            "events_without_engine": 0,
            "accepted_without_observation": 0,
            "observations_emitted": 0,
            "decision_records_accepted": 0,
            "decision_records_rejected": 0,
            "ingest_rejection_reasons": {},
            "observation_status_counts": {},
            "observation_reason_counts": {},
            "last_event_outcome": None,
            "last_unavailable_reason": None,
            "last_no_observation_reason": None,
            "last_observation_at": None,
            "last_observation_symbol": None,
            "last_observation_status": None,
            "last_observation_reason": None,
        }
        self.paper_control = FuturesPaperOperatorControl()
        self.paper_worker = FuturesPaperWorker()
        self._paper_lifecycle_lock = threading.RLock()
        self._paper_auto_paused = False
        self._paper_auto_start_state: dict[str, Any] = {
            "enabled": False, "status": "INITIALIZING",
            "message": "Проверка условий автоматического запуска PAPER.",
            "reasons": [], "updated_at": None,
        }
        self._paper_runtime: FuturesPaperRuntime | None = None
        self._paper_exit_manager: FuturesPaperExitManager | None = None

        def config_positive_integer(name: str, default: int) -> int:
            value = self._market_data_config.get(name, default)
            if isinstance(value, bool):
                raise ValueError(f"{name} must be a positive integer")
            try:
                parsed = float(value)
            except (TypeError, ValueError, OverflowError):
                raise ValueError(f"{name} must be a positive integer") from None
            if not isfinite(parsed) or parsed <= 0 or not parsed.is_integer():
                raise ValueError(f"{name} must be a positive integer")
            return int(parsed)

        def config_bool(name: str, default: bool) -> bool:
            value = self._market_data_config.get(name, default)
            if isinstance(value, bool):
                return value
            if isinstance(value, str):
                return value.strip().lower() in {"1", "true", "yes", "on"}
            return default

        self._automatic_start_enabled = config_bool("automatic_start", True)
        # PAPER is local-only; start automatically after data, ledger and strategy gates pass.
        self._automatic_paper_start_enabled = config_bool("auto_start_paper", True)
        self._automatic_paper_min_strategy_contracts = config_positive_integer(
            "auto_start_min_strategy_contracts", 2
        )
        self._paper_auto_start_state = {
            "enabled": self._automatic_paper_start_enabled,
            "status": "WAITING_FOR_STARTUP" if self._automatic_start_enabled else "DISABLED",
            "message": "Автоматический PAPER ожидает готовности приложения.",
            "reasons": [], "updated_at": None,
        }
        self._automatic_subscribe_enabled = config_bool("auto_subscribe", True)
        self._automatic_max_symbols = config_positive_integer("auto_subscribe_max_symbols", 15)
        self._automatic_refresh_interval_sec = max(
            300, config_positive_integer("metadata_refresh_interval_sec", 21_600)
        )
        self._automatic_session_refresh_interval_sec = max(
            30, config_positive_integer("session_refresh_interval_sec", 300)
        )
        self._automatic_retry_interval_sec = max(
            3, config_positive_integer("connection_retry_interval_sec", 10)
        )
        self._automatic_poll_interval_sec = min(
            30, max(2, config_positive_integer("automation_poll_interval_sec", 5))
        )
        self._automatic_data_task: asyncio.Task | None = None
        self._automatic_data_state: dict[str, Any] = {
            "enabled": self._automatic_start_enabled,
            "status": "WAITING_FOR_STARTUP" if self._automatic_start_enabled else "DISABLED",
            "message": (
                "Автоматическое подключение ожидает запуска приложения."
                if self._automatic_start_enabled
                else "Автоматический сбор отключён настройкой."
            ),
            "last_attempt_at": None,
            "last_catalog_refresh_at": None,
            "last_session_refresh_at": None,
            "last_error": None,
            "session_profiles_loaded": 0,
            "session_profiles_blocked": 0,
            "session_profiles_excluded_types": {},
        }

    async def startup(self) -> dict[str, Any]:
        """Start automatic Finam connection, metadata refresh and market-data collection."""
        if self._closed:
            raise RuntimeError("FUTURES_RUNTIME_CLOSED")
        self.research_journal.start()
        if not self._automatic_start_enabled:
            self._automatic_data_state.update({
                "enabled": False,
                "status": "DISABLED",
                "message": "Автоматический сбор рыночных данных отключён.",
            })
            return self.status()
        task = self._automatic_data_task
        if task is None or task.done():
            self._automatic_data_task = asyncio.create_task(
                self._automatic_data_loop(),
                name="futures-automatic-market-data",
            )
            logger.info(
                "[FUTURES AUTO] startup scheduled; local PAPER auto-start enabled=%s; "
                "worker stays disarmed until market, readiness and strategy warm-up gates pass; "
                "Finam token configured=%s; live order routing disabled.",
                self._automatic_paper_start_enabled,
                bool(self._finam_token),
            )
        return self.status()

    def _set_automatic_data_state(
        self, status: str, message: str, *, error: str | None = None
    ) -> None:
        self._automatic_data_state.update({
            "enabled": self._automatic_start_enabled,
            "status": status,
            "message": message,
            "last_attempt_at": datetime.now(timezone.utc).isoformat(),
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "last_error": error,
        })

    async def _refresh_finam_session_calendars(
        self, symbols: tuple[str, ...] | None = None
    ) -> dict[str, Any]:
        """Load exact futures trading schedules from Finam; failures never invent hours."""
        if self.broker is None or not self._connected:
            return {"loaded": 0, "blocked": len(symbols or ()), "reason": "FINAM_NOT_CONNECTED"}
        requested = symbols or tuple(sorted(
            set(self.subscription_symbols()) | set(self.diagnostic_subscription_symbols())
        ))
        requested = tuple(dict.fromkeys(
            str(symbol or "").strip().upper()
            for symbol in requested
            if str(symbol or "").strip()
        ))
        if not requested:
            return {"loaded": 0, "blocked": 0, "reason": "NO_SELECTED_CONTRACTS"}

        get_schedule = getattr(self.broker, "get_asset_schedule", None)
        if not callable(get_schedule):
            result = {
                "loaded": 0,
                "blocked": len(requested),
                "reason": "FINAM_SCHEDULE_API_UNAVAILABLE",
            }
            self._automatic_data_state.update({
                "session_profiles_loaded": 0,
                "session_profiles_blocked": len(requested),
                "session_refresh_progress": {
                    "status": "FAILED", "total": len(requested), "completed": 0,
                    "loaded": 0, "blocked": len(requested), "progress_pct": 0,
                    "reason": "FINAM_SCHEDULE_API_UNAVAILABLE",
                },
            })
            logger.warning(
                "[FUTURES AUTO SESSIONS] Finam schedule API unavailable; "
                "session readiness remains blocked."
            )
            return result

        semaphore = asyncio.Semaphore(4)
        progress_started_monotonic = time.monotonic()
        progress_started_at = datetime.now(timezone.utc).isoformat()
        progress_lock = asyncio.Lock()
        active_symbols: set[str] = set()
        recent_results: list[dict[str, str]] = []
        completed_count = 0
        loaded_count = 0
        blocked_count = 0
        calendar_progress: dict[str, Any] = {
            "status": "RUNNING",
            "started_at": progress_started_at,
            "updated_at": progress_started_at,
            "finished_at": None,
            "total": len(requested),
            "completed": 0,
            "loaded": 0,
            "blocked": 0,
            "in_flight": 0,
            "queued": len(requested),
            "progress_pct": 0,
            "concurrency": 4,
            "current_symbols": [],
            "last_completed_symbol": None,
            "last_completed_result": None,
            "recent_results": [],
            "elapsed_seconds": 0.0,
            "rate_per_sec": 0.0,
            "eta_seconds": None,
        }
        self._automatic_data_state.update({
            "status": "REFRESHING_SESSION_CALENDARS",
            "message": f"Finam: загрузка торговых календарей 0/{len(requested)}.",
            "session_refresh_progress": dict(calendar_progress),
            "updated_at": progress_started_at,
        })

        async def publish_calendar_progress(symbol: str, *, started: bool, outcome: Any = None):
            nonlocal completed_count, loaded_count, blocked_count
            async with progress_lock:
                result_label = None
                if started:
                    active_symbols.add(symbol)
                else:
                    active_symbols.discard(symbol)
                    completed_count += 1
                    is_loaded = (
                        isinstance(outcome, tuple)
                        and len(outcome) >= 2
                        and outcome[1] is not None
                    )
                    if is_loaded:
                        loaded_count += 1
                        result_label = "LOADED"
                    else:
                        blocked_count += 1
                        result_label = (
                            str(outcome[2]) if isinstance(outcome, tuple) and len(outcome) > 2
                            else type(outcome).__name__ if isinstance(outcome, BaseException)
                            else "FINAM_SCHEDULE_UNAVAILABLE"
                        )
                    recent_results.append({
                        "symbol": symbol, "result": result_label,
                    })
                    del recent_results[:-12]
                elapsed = max(0.001, time.monotonic() - progress_started_monotonic)
                remaining = max(0, len(requested) - completed_count)
                rate = completed_count / elapsed
                calendar_progress.update(
                    status="RUNNING",
                    updated_at=datetime.now(timezone.utc).isoformat(),
                    completed=completed_count,
                    loaded=loaded_count,
                    blocked=blocked_count,
                    in_flight=len(active_symbols),
                    queued=remaining - len(active_symbols),
                    progress_pct=int(completed_count * 100 / max(1, len(requested))),
                    current_symbols=sorted(active_symbols)[:8],
                    recent_results=list(recent_results),
                    elapsed_seconds=round(elapsed, 3),
                    rate_per_sec=round(rate, 2),
                    eta_seconds=round(remaining / rate, 1) if rate > 0 else None,
                )
                if not started:
                    calendar_progress["last_completed_symbol"] = symbol
                    calendar_progress["last_completed_result"] = result_label
                progress_message = (
                    f"Finam: торговые календари {completed_count}/{len(requested)} "
                    f"· загружено {loaded_count} · заблокировано {blocked_count}."
                )
                self._automatic_data_state.update({
                    "status": "REFRESHING_SESSION_CALENDARS",
                    "message": progress_message,
                    "session_refresh_progress": dict(calendar_progress),
                    "updated_at": calendar_progress["updated_at"],
                })

        async def fetch_one(symbol: str):
            async with semaphore:
                await publish_calendar_progress(symbol, started=True)
                outcome = None
                try:
                    payload = await get_schedule(symbol)
                    if not isinstance(payload, Mapping):
                        outcome = (
                            symbol, None, "FINAM_SCHEDULE_UNAVAILABLE",
                            {"payload_type": type(payload).__name__},
                        )
                        return outcome
                    provider_diagnostics = finam_schedule_diagnostics(payload)
                    reported_symbol = str(payload.get("symbol") or "").strip().upper()
                    if reported_symbol != symbol:
                        outcome = (
                            symbol, None, "FINAM_SCHEDULE_SYMBOL_MISMATCH",
                            provider_diagnostics,
                        )
                        return outcome
                    try:
                        profile = finam_schedule_to_calendar_profile(payload)
                    except (TypeError, ValueError, OverflowError) as exc:
                        outcome = (
                            symbol, None, str(exc) or "FINAM_SCHEDULE_INVALID",
                            provider_diagnostics,
                        )
                        return outcome
                    outcome = (symbol, profile, None, provider_diagnostics)
                    return outcome
                finally:
                    await publish_calendar_progress(symbol, started=False, outcome=outcome)

        outcomes = await asyncio.gather(
            *(fetch_one(symbol) for symbol in requested),
            return_exceptions=True,
        )
        profiles = dict(self._session_calendars)
        loaded = 0
        blocked: list[dict[str, Any]] = []
        excluded_session_types: dict[str, int] = {}
        for symbol, outcome in zip(requested, outcomes):
            if isinstance(outcome, BaseException):
                blocked.append({
                    "symbol": symbol,
                    "reason": type(outcome).__name__,
                    "provider_diagnostics": {},
                })
                existing = profiles.get(symbol)
                if isinstance(existing, Mapping) and existing.get("source") == "FINAM_ASSET_SCHEDULE":
                    profiles.pop(symbol, None)
                continue
            result_symbol, profile, reason, provider_diagnostics = outcome
            if profile is not None:
                profiles[result_symbol] = profile
                loaded += 1
                exclusions = profile.get("excluded_session_types", {})
                if isinstance(exclusions, Mapping):
                    for raw_type, raw_count in exclusions.items():
                        session_type = str(raw_type or "").strip().upper()
                        if (
                            session_type and isinstance(raw_count, int)
                            and not isinstance(raw_count, bool) and raw_count > 0
                        ):
                            excluded_session_types[session_type] = (
                                excluded_session_types.get(session_type, 0) + raw_count
                            )
            else:
                blocked.append({
                    "symbol": result_symbol,
                    "reason": str(reason or "FINAM_SCHEDULE_UNAVAILABLE"),
                    "provider_diagnostics": provider_diagnostics,
                })
                existing = profiles.get(result_symbol)
                if isinstance(existing, Mapping) and existing.get("source") == "FINAM_ASSET_SCHEDULE":
                    profiles.pop(result_symbol, None)

        self._session_calendars = profiles
        self._session_calendar = FuturesSessionCalendar(profiles)
        calendar_elapsed = round(
            max(0.0, time.monotonic() - progress_started_monotonic), 3
        )
        calendar_progress.update(
            status="COMPLETE",
            completed=len(requested),
            loaded=loaded,
            blocked=len(blocked),
            queued=0,
            in_flight=0,
            progress_pct=100,
            elapsed_seconds=calendar_elapsed,
            rate_per_sec=round(len(requested) / max(0.001, calendar_elapsed), 2),
            eta_seconds=0.0,
            finished_at=datetime.now(timezone.utc).isoformat(),
            updated_at=datetime.now(timezone.utc).isoformat(),
            blocked_symbols=[
                {"symbol": item["symbol"], "reason": item["reason"]}
                for item in blocked[:20]
            ],
        )
        self._automatic_data_state.update({
            "session_refresh_progress": dict(calendar_progress),
            "session_profiles_loaded": loaded,
            "session_profiles_blocked": len(blocked),
            "session_profiles_excluded_types": dict(sorted(excluded_session_types.items())),
            "session_profiles_blocked_details": [
                {
                    "symbol": item["symbol"],
                    "reason": item["reason"],
                    "provider_diagnostics": item.get("provider_diagnostics", {}),
                }
                for item in blocked[:20]
            ],
            "last_session_refresh_at": datetime.now(timezone.utc).isoformat(),
        })
        logger.info(
            "[FUTURES AUTO SESSIONS] requested=%d loaded=%d blocked=%d "
            "excluded_types=%s symbols=%s",
            len(requested), loaded, len(blocked),
            dict(sorted(excluded_session_types.items())),
            ",".join(requested[:20]) or "NONE",
        )
        for item in blocked[:20]:
            provider_diagnostics = item.get("provider_diagnostics", {})
            logger.warning(
                "[FUTURES AUTO SESSIONS] schedule unavailable symbol=%s reason=%s "
                "provider_sessions=%s provider_session_types=%s provider_interval_shapes=%s",
                item["symbol"],
                item["reason"],
                provider_diagnostics.get("session_count", "unknown"),
                provider_diagnostics.get("session_types", {}),
                provider_diagnostics.get("interval_shapes", {}),
            )
        return {
            "loaded": loaded,
            "blocked": len(blocked),
            "blocked_symbols": blocked,
            "excluded_session_types": dict(sorted(excluded_session_types.items())),
            "requested": len(requested),
        }

    async def _automatic_data_loop(self) -> None:
        """Reconnect, refresh contract/session metadata and keep the diagnostic feed alive."""
        next_refresh = 0.0
        next_session_refresh = 0.0
        next_summary_log = 0.0
        missing_token_logged = False

        while not self._closed:
            try:
                if not self._finam_token:
                    self._set_automatic_data_state(
                        "WAITING_FOR_FINAM_TOKEN",
                        "Добавьте FINAM_TOKEN в .env и перезапустите приложение.",
                        error="FINAM_TOKEN_NOT_CONFIGURED",
                    )
                    if not missing_token_logged:
                        logger.error(
                            "[FUTURES AUTO] FINAM_TOKEN is not configured; "
                            "automatic connection and market data are waiting."
                        )
                        missing_token_logged = True
                    await asyncio.sleep(max(15, self._automatic_retry_interval_sec))
                    continue

                if not self._connected:
                    self._set_automatic_data_state(
                        "CONNECTING",
                        "Автоматическое подключение к Finam и получение JWT.",
                    )
                    connection = await self.connect_finam()
                    finam = connection.get("finam", {}) if isinstance(connection, Mapping) else {}
                    if not bool(finam.get("jwt_available")):
                        error = str(finam.get("error") or "FINAM_AUTHENTICATION_FAILED")
                        self._set_automatic_data_state(
                            "CONNECTION_RETRY",
                            "Не удалось подключиться к Finam. Повторная попытка выполняется автоматически.",
                            error=error,
                        )
                        await asyncio.sleep(self._automatic_retry_interval_sec)
                        continue
                    logger.info("[FUTURES AUTO] Finam authenticated; JWT is available.")

                now = time.monotonic()
                if now >= next_refresh:
                    if (
                        self.paper_worker.status().get("running")
                        or self.paper_control.status().get("armed")
                    ):
                        self._set_automatic_data_state(
                            "PAPER_ACTIVE_REFRESH_DEFERRED",
                            "Обновление спецификаций отложено до остановки PAPER.",
                        )
                        next_refresh = now + 60.0
                    else:
                        market = self.market_manager.status() if self.market_manager else {}
                        market_state_for_refresh = str(
                            market.get("status") or "NOT_STARTED"
                        ).strip().upper()
                        if _should_defer_futures_catalog_refresh(market_state_for_refresh):
                            # A transient WebSocket interruption must not trigger a
                            # full 522-contract discovery while the feed is recovering.
                            # Keep the existing registry and let the stream reconnect;
                            # the scheduled catalog refresh will be retried afterwards.
                            self._set_automatic_data_state(
                                "CATALOG_REFRESH_DEFERRED_DURING_RECONNECT",
                                "Каталог сохранён; ждём восстановления потока Finam перед плановым обновлением.",
                                error=str(market.get("error") or "") or None,
                            )
                            logger.info(
                                "[FUTURES AUTO] catalog refresh deferred: market feed is reconnecting"
                            )
                            next_refresh = now + min(
                                60.0, max(5.0, self._automatic_retry_interval_sec)
                            )
                        else:
                            if market_state_for_refresh in {"RUNNING", "STARTING"}:
                                await self.stop_market_data()
                            self._set_automatic_data_state(
                                "REFRESHING_CONTRACTS",
                                "Finam: автоматическое обновление каталога и спецификаций фьючерсов.",
                            )
                            result = await self.refresh_contracts()
                            next_refresh = time.monotonic() + self._automatic_refresh_interval_sec
                            next_session_refresh = 0.0
                            self._automatic_data_state["last_catalog_refresh_at"] = (
                                datetime.now(timezone.utc).isoformat()
                            )
                            selected = tuple(sorted(
                                set(self.subscription_symbols())
                                | set(self.diagnostic_subscription_symbols())
                            ))
                            logger.info(
                                "[FUTURES AUTO] catalog refreshed discovered=%d registered=%d "
                                "catalog_complete=%s ready=%d auto_feed_symbols=%d symbols=%s",
                                int(result.get("discovered", 0) or 0),
                                int(result.get("registered", 0) or 0),
                                bool(result.get("catalog_complete")),
                                int(self._contract_summary().get("ready_count", 0) or 0),
                                len(selected),
                                ",".join(selected[:20]) or "NONE",
                            )

                now = time.monotonic()
                if (
                    now >= next_session_refresh
                    and not self.paper_worker.status().get("running")
                    and not self.paper_control.status().get("armed")
                ):
                    session_symbols = tuple(sorted(
                        set(self.subscription_symbols())
                        | set(self.diagnostic_subscription_symbols())
                    ))
                    if session_symbols:
                        await self._refresh_finam_session_calendars(session_symbols)
                    next_session_refresh = (
                        time.monotonic() + self._automatic_session_refresh_interval_sec
                    )

                market = self.market_manager.status() if self.market_manager else {}
                market_state = str(market.get("status") or "NOT_STARTED").upper()
                if market_state in {"NOT_STARTED", "STOPPED", "FAILED"}:
                    symbols = tuple(sorted(
                        set(self.subscription_symbols())
                        | set(self.diagnostic_subscription_symbols())
                    ))
                    if not symbols:
                        self._set_automatic_data_state(
                            "WAITING_FOR_ELIGIBLE_CONTRACTS",
                            "Каталог обновлён; пока нет подтверждённых торгуемых RTSX-контрактов для сбора данных.",
                            error="NO_ELIGIBLE_MARKET_DATA_SYMBOLS",
                        )
                    else:
                        self._set_automatic_data_state(
                            "STARTING_MARKET_DATA",
                            f"Запуск потока стаканов и сделок по {len(symbols)} контрактам.",
                        )
                        feed = await self.start_market_data()
                        market_state = str(feed.get("status") or "STARTING").upper()
                        logger.info(
                            "[FUTURES AUTO] market feed started status=%s symbols=%d "
                            "subscription_types=ORDER_BOOK,INSTRUMENT_TRADES",
                            market_state, len(symbols),
                        )

                if market_state == "RECONNECTING":
                    self._set_automatic_data_state(
                        "RECONNECTING_MARKET_DATA",
                        "Поток Finam переподключается автоматически.",
                        error=str(market.get("error") or "") or None,
                    )
                elif market_state in {"RUNNING", "STARTING"}:
                    self._set_automatic_data_state(
                        "COLLECTING_MARKET_DATA",
                        (
                            "Стаканы и лента сделок собираются автоматически; локальный PAPER "
                            "запустится после прохождения проверок готовности и прогрева стратегии."
                            if self._automatic_paper_start_enabled
                            else "Стаканы и лента сделок собираются автоматически; автозапуск PAPER отключён настройкой."
                        ),
                    )
                elif market_state in {"NOT_STARTED", "STOPPED", "FAILED"}:
                    if self._automatic_data_state.get("status") != "WAITING_FOR_ELIGIBLE_CONTRACTS":
                        self._set_automatic_data_state(
                            "WAITING_FOR_MARKET_DATA",
                            "Ожидается запуск рыночного потока.",
                        )

                await self._refresh_moex_fee_schedules()
                self._maybe_auto_start_paper()

                now = time.monotonic()
                if now >= next_summary_log:
                    latest = self.market_manager.status() if self.market_manager else {}
                    counts = latest.get("counts", {}) if isinstance(latest, Mapping) else {}
                    research_diagnostics = (
                        self.research.diagnostics() if self.research is not None else {}
                    )
                    order_flow_diagnostics = (
                        research_diagnostics.get("order_flow", {})
                        if isinstance(research_diagnostics, Mapping) else {}
                    )
                    raw_order_flow_rejections = (
                        order_flow_diagnostics.get("rejected", {})
                        if isinstance(order_flow_diagnostics, Mapping) else {}
                    )
                    order_flow_rejections = {}
                    if isinstance(raw_order_flow_rejections, Mapping):
                        ranked_rejections = [
                            (str(name)[:64], int(value))
                            for name, value in raw_order_flow_rejections.items()
                            if isinstance(value, int) and not isinstance(value, bool) and value > 0
                        ]
                        ranked_rejections.sort(key=lambda item: (-item[1], item[0]))
                        order_flow_rejections = dict(ranked_rejections[:8])
                    feed_rejection_fields = (
                        "malformed_json", "malformed_envelope",
                        "unsupported_subscription", "invalid_event_type",
                        "unconfigured_symbol", "queue_saturated",
                        "processing_rejected_order_book", "processing_rejected_trades",
                        "processing_errors_order_book", "processing_errors_trades",
                    )
                    feed_rejection_breakdown = {
                        key: int(counts.get(key, 0) or 0)
                        for key in feed_rejection_fields
                        if int(counts.get(key, 0) or 0) > 0
                    }
                    feed_rejection_diagnostics = self._build_feed_rejection_diagnostics(
                        self._feed_validation, self._exchange_time_validation,
                    )
                    logger.info(
                        "[FUTURES AUTO FEED] state=%s connected=%s symbols=%d queue=%d "
                        "book_processed=%d trades_processed=%d rejected=%d stale_dropped=%d "
                        "feed_rejection_breakdown=%s "
                        "feed_research_rejected=%d feed_rejection_reasons=%s "
                        "order_flow_rejections=%s feed_event_rejections=%s "
                        "exchange_time_rejections=%s exchange_event_age_buckets=%s exchange_event_age_max_sec=%s "
                        "session_profiles_loaded=%d session_profiles_blocked=%d",
                        latest.get("status", "NOT_STARTED"),
                        bool(latest.get("connected")),
                        len(latest.get("symbols", [])),
                        int(latest.get("queue_depth", 0) or 0),
                        int(counts.get("processed_order_book", 0) or 0),
                        int(counts.get("processed_trades", 0) or 0),
                        int(counts.get("rejected", 0) or 0),
                        int(counts.get("stale_dropped", 0) or 0),
                        feed_rejection_breakdown,
                        int(self._feed_validation.get("research_rejected", 0) or 0),
                        dict(self._feed_validation.get("research_rejection_reasons", {})),
                        order_flow_rejections,
                        feed_rejection_diagnostics["event_validation"],
                        feed_rejection_diagnostics["exchange_timestamps"],
                        dict(self._exchange_time_validation.get("event_age_buckets", {})),
                        dict(self._exchange_time_validation.get("max_event_age_sec", {})),
                        int(self._automatic_data_state.get("session_profiles_loaded", 0)),
                        int(self._automatic_data_state.get("session_profiles_blocked", 0)),
                    )
                    next_summary_log = now + 60.0

                self._record_system_metrics()
                await asyncio.sleep(self._automatic_poll_interval_sec)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._set_automatic_data_state(
                    "AUTOMATIC_RETRY",
                    "Ошибка фонового обновления. Приложение повторит попытку автоматически.",
                    error=type(exc).__name__,
                )
                logger.exception(
                    "[FUTURES AUTO] background data cycle failed (%s)",
                    type(exc).__name__,
                )
                await asyncio.sleep(self._automatic_retry_interval_sec)

    @_serialize_finam_control_plane
    async def connect_finam(self) -> dict[str, Any]:
        if self._closed:
            return self.status()
        if not self._finam_token:
            self._connection_status = "NOT_CONFIGURED"
            self._connection_error = "FINAM_TOKEN is not configured"
            return self.status()
        try:
            if self.broker is None:
                self.broker = self._broker_factory(token=self._finam_token, is_demo=self._finam_demo)
            await self.broker.connect()
            self._connected = bool(str(getattr(self.broker, "jwt_token", "") or "").strip())
            self._connection_status = "CONNECTED" if self._connected else "AUTH_FAILED"
            self._connection_error = None if self._connected else "Finam JWT was not returned"
            self.research_journal.record_runtime_event("INFO" if self._connected else "ERROR",
                "FINAM_AUTHENTICATION", {"status": self._connection_status})
        except Exception as exc:
            self._connected = False
            self._connection_status = "AUTH_FAILED"
            self._connection_error = type(exc).__name__
            self.research_journal.record_runtime_event("ERROR", "FINAM_AUTHENTICATION_FAILED",
                {"error_type": type(exc).__name__})
            logger.warning("Finam authentication failed: %s", type(exc).__name__)
        return self.status()

    def _contract_summary(self) -> dict[str, Any]:
        diagnostics = self.registry.diagnostics()
        contracts = diagnostics.get("contracts", [])
        return {
            "count": diagnostics.get("count", 0),
            "updated_at": diagnostics.get("updated_at"),
            "catalog_complete": diagnostics.get("catalog_complete", False),
            "discovery": diagnostics.get("discovery", {}),
            "ready_count": diagnostics.get("ready_count", 0),
            "blocked_count": diagnostics.get("blocked_count", 0),
            "metadata_conflicted_count": diagnostics.get("metadata_conflicted_count", 0),
            "blocked_reasons": diagnostics.get("readiness_reason_counts", {}),
            "sample": contracts[:20],
        }

    def _apply_finam_unit_profiles(self) -> dict[str, Any]:
        """Apply validated unit profiles and keep the Research engine synchronized."""
        raw_units = {
            str(root): dict(profile)
            for root, profile in self._base_order_flow_units.items()
            if isinstance(profile, Mapping)
        }
        new_units, invalid = validate_order_flow_units(
            raw_units,
            allow_provisional_research=self._allow_provisional_research_units,
        )
        changed = self.units != new_units
        profile_symbols = {
            str(profile.get("finam_symbol") or "").strip().upper()
            for profile in new_units.values()
            if isinstance(profile, Mapping)
            and str(profile.get("finam_symbol") or "").strip()
        }
        current_engine_symbols = set(
            getattr(self.research, "_configured_symbols", set())
            if self.research is not None else ()
        )
        research_engine_mismatch = current_engine_symbols != profile_symbols

        if (changed or research_engine_mismatch) and self.paper_worker.status().get("running"):
            raise RuntimeError("FINAM_UNIT_PROFILE_CHANGE_WHILE_PAPER_RUNNING")

        self.units = new_units
        self._invalid_unit_mappings = invalid
        self._provisional_unit_symbols = {
            str(value.get("finam_symbol") or "").upper()
            for value in new_units.values()
            if isinstance(value, Mapping)
            and value.get("unit_mapping_status") != "VERIFIED"
        }
        if changed or research_engine_mismatch:
            self.research = FuturesResearchShadow(self.units) if self.units else None

        verified_count = sum(
            1 for value in new_units.values()
            if isinstance(value, Mapping)
            and value.get("unit_mapping_status") == "VERIFIED"
        )
        provisional_count = sum(
            1 for value in new_units.values()
            if isinstance(value, Mapping)
            and value.get("unit_mapping_status") == "PROVISIONAL"
        )
        self.research_journal.record_runtime_event(
            "INFO" if self.research is not None else "WARNING",
            "FINAM_NATIVE_UNIT_PROFILES_APPLIED",
            {
                "changed": changed,
                "research_engine_rebuilt": bool(changed or research_engine_mismatch),
                "research_initialized": self.research is not None,
                "research_initialization_reason": (
                    None if self.research is not None
                    else "RESEARCH_UNIT_PROFILES_REJECTED"
                    if invalid else "RESEARCH_UNIT_PROFILES_UNAVAILABLE"
                ),
                "valid_profiles": len(new_units),
                "verified_profiles": verified_count,
                "provisional_research_only_profiles": provisional_count,
                "profile_symbols": sorted(profile_symbols),
                "invalid_mappings": invalid,
            },
        )
        return {
            "changed": changed,
            "research_engine_rebuilt": bool(changed or research_engine_mismatch),
            "research_initialized": self.research is not None,
            "valid_profile_count": len(new_units),
            "verified_profile_count": verified_count,
            "provisional_research_only_profile_count": provisional_count,
            "invalid_mappings": invalid,
        }

    def _apply_discovered_finam_unit_profiles(self, specs: list[Any]) -> dict[str, Any]:
        """Build unit profiles only for exact selected RTSX futures in a metadata batch."""
        raw_units = dict(self._configured_order_flow_units)
        execution_profiles = self._paper_config.get("execution_profiles", {})
        exit_profiles = self._paper_config.get("exit_profiles", {})
        configured_research_symbols = self._market_data_config.get(
            "research_symbols", self._market_data_config.get("diagnostic_symbols", ())
        )
        research_symbols = set()
        if isinstance(configured_research_symbols, (list, tuple, set)):
            for raw_symbol in configured_research_symbols:
                exact_symbol = str(raw_symbol or "").strip().upper()
                if (
                    exact_symbol.count("@") == 1
                    and not any(ch.isspace() for ch in exact_symbol)
                    and exact_symbol.split("@", 1)[1] in self._allowed_mics
                ):
                    research_symbols.add(exact_symbol)

        for spec in specs:
            if str(getattr(spec, "exchange", "") or "").strip().upper() not in self._allowed_mics:
                continue
            symbol = str(getattr(spec, "symbol", "") or "").strip().upper()
            if symbol.count("@") != 1:
                continue
            root = symbol.split("@", 1)[0]
            if root in raw_units:
                continue
            execution_selected = (
                isinstance(execution_profiles, Mapping)
                and isinstance(exit_profiles, Mapping)
                and symbol in execution_profiles
                and symbol in exit_profiles
            )
            research_selected = symbol in research_symbols
            if not execution_selected and not research_selected:
                continue

            documented_profile = (
                build_finam_rtsx_futures_unit_profile(spec)
                if execution_selected else None
            )
            if (
                documented_profile is None
                and research_selected
                and self._allow_provisional_research_units
            ):
                documented_profile = (
                    build_provisional_finam_rtsx_futures_research_unit_profile(spec)
                )
            if documented_profile is not None:
                raw_units[root] = documented_profile

        self._base_order_flow_units = {
            str(root): dict(profile)
            for root, profile in raw_units.items()
            if isinstance(profile, Mapping)
        }
        return self._apply_finam_unit_profiles()

    def _increment_research_pipeline_bucket(self, name: str, raw_value: Any) -> None:
        """Increment a bounded low-cardinality Research status/reason counter."""
        counters = self._research_pipeline_metrics.setdefault(name, {})
        if not isinstance(counters, dict):
            counters = {}
            self._research_pipeline_metrics[name] = counters
        value = str(raw_value or "UNSPECIFIED")[:128]
        if value not in counters and len(counters) >= 64:
            value = "OTHER"
        counters[value] = int(counters.get(value, 0) or 0) + 1

    def _research_pipeline_status(self) -> dict[str, Any]:
        """Describe whether the feed can actually enter Research, not just the socket."""
        profiles = [
            value for value in self.units.values()
            if isinstance(value, Mapping)
        ]
        profile_symbols = sorted({
            str(value.get("finam_symbol") or "").strip().upper()
            for value in profiles
            if str(value.get("finam_symbol") or "").strip()
        })
        verified_symbols = sorted({
            str(value.get("finam_symbol") or "").strip().upper()
            for value in profiles
            if value.get("unit_mapping_status") == "VERIFIED"
        })
        provisional_symbols = sorted({
            str(value.get("finam_symbol") or "").strip().upper()
            for value in profiles
            if value.get("unit_mapping_status") == "PROVISIONAL"
        })
        if self.research is not None:
            initialization_reason = None
            pipeline_state = "ACTIVE"
            engine_symbols = sorted(
                str(symbol).strip().upper()
                for symbol in getattr(self.research, "_configured_symbols", ())
            )
        else:
            pipeline_state = "DISABLED"
            engine_symbols = []
            initialization_reason = (
                "RESEARCH_UNIT_PROFILES_REJECTED"
                if self._invalid_unit_mappings
                else "RESEARCH_UNIT_PROFILES_UNAVAILABLE"
                if not self.units
                else "RESEARCH_ENGINE_NOT_INITIALIZED"
            )

        counters = {
            key: dict(value) if isinstance(value, Mapping) else value
            for key, value in self._research_pipeline_metrics.items()
        }
        journal = self.research_journal.status()
        journal_counts = journal.get("counts", {}) if isinstance(journal, Mapping) else {}
        return {
            "state": pipeline_state,
            "initialized": self.research is not None,
            "initialization_reason": initialization_reason,
            "provisional_research_enabled": self._allow_provisional_research_units,
            "profile_count": len(profiles),
            "verified_profile_count": len(verified_symbols),
            "provisional_research_only_profile_count": len(provisional_symbols),
            "profile_symbols": profile_symbols,
            "verified_symbols": verified_symbols,
            "provisional_research_only_symbols": provisional_symbols,
            "engine_symbols": engine_symbols,
            "paper_requires_verified_units": True,
            "decision_journal_running": bool(journal.get("running")) if isinstance(journal, Mapping) else False,
            "decision_journal_written": int(journal_counts.get("written_strategy_decisions", 0) or 0),
            "decision_journal_write_errors": int(journal_counts.get("write_errors", 0) or 0),
            "counters": counters,
        }

    @staticmethod
    def _build_feed_rejection_diagnostics(
        feed_validation: Mapping[str, Any],
        exchange_time_validation: Mapping[str, Any],
    ) -> dict[str, dict[str, int]]:
        """Expose why events returned False without conflating transport counters."""
        def positive_counts(source: Mapping[str, Any], fields: tuple[str, ...]) -> dict[str, int]:
            return {
                name: value
                for name in fields
                if isinstance((value := source.get(name)), int)
                and not isinstance(value, bool)
                and value > 0
            }

        return {
            "event_validation": positive_counts(
                feed_validation,
                ("malformed", "unexpected_symbol", "research_rejected"),
            ),
            "deduplication": positive_counts(
                feed_validation, ("duplicate_trade_id",),
            ),
            "exchange_timestamps": positive_counts(
                exchange_time_validation,
                (
                    "rejected_stale_order_book", "rejected_stale_trades",
                    "rejected_future", "rejected_missing_or_invalid",
                ),
            ),
        }

    def _apply_moex_fee_schedules_to_paper(self) -> None:
        """Merge official exchange schedules without replacing Finam's broker tariff."""
        fees = dict(self._configured_paper_fees)
        for symbol, schedule in self._moex_dynamic_fee_schedules.items():
            fees.setdefault(symbol, dict(schedule))
        self._paper_config["fees"] = fees

        active_runtime = getattr(self, "_paper_runtime", None)
        active_policy = getattr(active_runtime, "paper_policy", None)
        if active_policy is None:
            return
        try:
            configured_policy = FuturesPaperRiskConfig.from_mapping(self._paper_config)
            from dataclasses import replace as dataclass_replace
            refreshed_policy = dataclass_replace(
                active_policy,
                fees=configured_policy.fees,
            )
            active_runtime.paper_policy = refreshed_policy
            active_exit_manager = getattr(self, "_paper_exit_manager", None)
            if active_exit_manager is not None:
                active_exit_manager.paper_policy = refreshed_policy
        except (FuturesPaperPolicyError, TypeError, ValueError) as exc:
            logger.warning(
                "[FUTURES FEES] active PAPER fee policy refresh rejected (%s).",
                type(exc).__name__,
            )

    async def _refresh_moex_fee_schedules(self, *, force: bool = False) -> dict[str, Any]:
        """Refresh exact per-contract MOEX exchange fees; Finam remains market-data-only."""
        provider = self._moex_fee_provider
        if provider is None:
            self._apply_moex_fee_schedules_to_paper()
            self._moex_fee_status = {
                **self._moex_fee_status,
                "status": "DISABLED",
                "requested_symbols": [],
                "available_symbols": [],
                "fresh_symbols": [],
                "missing_symbols": [],
                "errors": {},
            }
            return dict(self._moex_fee_status)

        monotonic_now = time.monotonic()
        if (
            not force
            and self._moex_fee_last_refresh_monotonic is not None
            and monotonic_now - self._moex_fee_last_refresh_monotonic
            < self._moex_fee_refresh_interval_sec
        ):
            return dict(self._moex_fee_status)
        self._moex_fee_last_refresh_monotonic = monotonic_now

        execution_profiles = self._paper_config.get("execution_profiles", {})
        configured_symbols = (
            set(str(value or "").strip().upper() for value in execution_profiles)
            if isinstance(execution_profiles, Mapping) else set()
        )
        registered_symbols = {
            spec.symbol.strip().upper()
            for spec in self.registry.all_specs()
            if spec.exchange.strip().upper() in self._allowed_mics
        }
        targets = sorted(
            symbol for symbol in configured_symbols & registered_symbols
            if symbol.count("@") == 1
            and symbol.split("@", 1)[1] == "RTSX"
            and symbol.split("@", 1)[1] in self._allowed_mics
        )
        if not targets:
            self._apply_moex_fee_schedules_to_paper()
            self._moex_fee_status = {
                **self._moex_fee_status,
                "status": "NO_SELECTED_CONTRACTS",
                "requested_symbols": [],
                "fresh_symbols": [],
                "missing_symbols": [],
                "errors": {},
                "last_refresh_at": datetime.now(timezone.utc).isoformat(),
            }
            return dict(self._moex_fee_status)

        security_id_aliases = self._moex_fee_source_config.get(
            "security_id_aliases", {}
        )
        if not isinstance(security_id_aliases, Mapping):
            security_id_aliases = {}
        now = datetime.now(timezone.utc)
        try:
            result = await asyncio.to_thread(
                provider.refresh,
                targets,
                now=now,
                security_id_aliases=security_id_aliases,
            )
            if not isinstance(result, Mapping):
                raise TypeError("MOEX_FEE_PROVIDER_RESULT_INVALID")
        except Exception as exc:
            self._apply_moex_fee_schedules_to_paper()
            cached_symbols = set(self._moex_dynamic_fee_schedules)
            available = cached_symbols | set(self._configured_paper_fees)
            self._moex_fee_status = {
                **self._moex_fee_status,
                "status": "CACHED" if set(targets).issubset(available) else "UNAVAILABLE",
                "provider_status": "UNAVAILABLE",
                "requested_symbols": targets,
                "available_symbols": sorted(available),
                "fresh_symbols": [],
                "missing_symbols": sorted(set(targets) - available),
                "errors": {"provider": f"MOEX_FEE_REFRESH_FAILED:{type(exc).__name__}"},
                "last_refresh_at": now.isoformat(),
                "fetched_at": None,
            }
            logger.warning(
                "[FUTURES FEES] MOEX ISS refresh failed targets=%s error=%s.",
                ",".join(targets), type(exc).__name__,
            )
            return dict(self._moex_fee_status)

        raw_schedules = result.get("schedules", {})
        raw_errors = result.get("errors", {})
        errors = dict(raw_errors) if isinstance(raw_errors, Mapping) else {}
        fresh_fees: dict[str, dict[str, Any]] = {}
        if isinstance(raw_schedules, Mapping):
            for raw_symbol, schedule in raw_schedules.items():
                symbol = str(raw_symbol or "").strip().upper()
                if symbol not in targets:
                    errors[symbol or "UNKNOWN"] = "MOEX_FEE_UNREQUESTED_SYMBOL"
                    continue
                try:
                    to_mapping = getattr(schedule, "to_paper_fee_mapping", None)
                    mapping = (
                        to_mapping() if callable(to_mapping)
                        else dict(schedule) if isinstance(schedule, Mapping)
                        else None
                    )
                    if not isinstance(mapping, Mapping):
                        raise FuturesPaperPolicyError("MOEX_FEE_SCHEDULE_SHAPE_INVALID")
                    normalized = dict(mapping)
                    FuturesPaperFeeSchedule.from_mapping(symbol, normalized)
                    fresh_fees[symbol] = normalized
                except Exception as exc:
                    errors[symbol] = f"MOEX_FEE_SCHEDULE_REJECTED:{type(exc).__name__}"

        self._moex_dynamic_fee_schedules.update(fresh_fees)
        self._apply_moex_fee_schedules_to_paper()
        available = set(self._moex_dynamic_fee_schedules) | set(self._configured_paper_fees)
        missing = sorted(set(targets) - available)
        provider_status = str(result.get("status") or "UNAVAILABLE").upper()
        if not missing:
            state = "AVAILABLE" if provider_status == "AVAILABLE" else "CACHED"
        elif available:
            state = "PARTIAL"
        else:
            state = "UNAVAILABLE"
        self._moex_fee_status = {
            "status": state,
            "provider_status": provider_status,
            "source": str(result.get("source") or "MOEX_ISS_FORTS_SECURITIES"),
            "source_url": str(result.get("source_url") or self._moex_fee_status.get("source_url")),
            "requested_symbols": targets,
            "available_symbols": sorted(available),
            "fresh_symbols": sorted(fresh_fees),
            "missing_symbols": missing,
            "cached_only_symbols": sorted(
                (set(self._moex_dynamic_fee_schedules) - set(fresh_fees))
                & set(targets)
            ),
            "errors": errors,
            "fetched_at": result.get("fetched_at"),
            "last_refresh_at": now.isoformat(),
            "refresh_interval_sec": self._moex_fee_refresh_interval_sec,
            "freshness_basis": (
                "LIVE_ISS_RESPONSE + DATAVERSION.SEQNUM + EXACT_TRADE_SESSION_DATE"
            ),
            "scalper_discount_applied": False,
            "fee_model": (
                "BUYSELLFEE_STANDARD_TAKER; MAKER_NON_ADDRESSED_ZERO; "
                "SCALPER_DISCOUNT_NOT_APPLIED"
            ),
            "metadata_fields": [
                "BUYSELLFEE", "SCALPERFEE", "NEGOTIATEDFEE",
                "EXERCISEFEE", "IMTIME (margin timestamp only)", "dataversion.trade_session_date",
                "dataversion.seqnum",
            ],
        }
        logger.info(
            "[FUTURES FEES] MOEX ISS status=%s provider_status=%s requested=%d "
            "available=%d fresh=%d missing=%d scalper_discount_applied=false.",
            state, provider_status, len(targets), len(available),
            len(fresh_fees), len(missing),
        )
        return dict(self._moex_fee_status)

    @_serialize_finam_control_plane
    async def refresh_contracts(self) -> dict[str, Any]:
        if self._closed:
            raise RuntimeError("FUTURES_RUNTIME_CLOSED")
        if self.paper_worker.status()["running"]:
            raise RuntimeError("Stop Futures PAPER before refreshing contract metadata")
        if not self._connected or self.broker is None:
            raise RuntimeError("Finam must be authenticated before contract discovery")
        if self.market_manager and self.market_manager.status().get("status") in {"RUNNING", "STARTING", "RECONNECTING"}:
            raise RuntimeError("Stop Futures market data before refreshing contract metadata")
        if self.research is not None:
            self.research.reset_market_state()
        # A refresh invalidates the previous snapshot immediately. If Finam
        # fails midway, stale contract metadata must never remain PAPER-eligible.
        self.registry.replace(
            [],
            catalog_complete=False,
            discovery_diagnostics={
                "status": "REFRESH_IN_PROGRESS",
                "catalog_complete": False,
                "reasons": ["FINAM_CONTRACT_DISCOVERY_IN_PROGRESS"],
            },
        )
        logger.info(
            "[FUTURES AUTO] contract discovery started; allowed_mics=%s.",
            ",".join(sorted(self._allowed_mics)),
        )
        priority_symbols: set[str] = set()
        configured_research_symbols = self._market_data_config.get(
            "research_symbols", self._market_data_config.get("diagnostic_symbols", ())
        )
        if isinstance(configured_research_symbols, (list, tuple, set)):
            priority_symbols.update(
                str(value or "").strip().upper()
                for value in configured_research_symbols
                if str(value or "").strip()
            )
        for profile_key in ("execution_profiles", "exit_profiles"):
            profiles = self._paper_config.get(profile_key, {})
            if isinstance(profiles, Mapping):
                priority_symbols.update(
                    str(value or "").strip().upper() for value in profiles
                    if str(value or "").strip()
                )
        priority_symbols = {
            symbol for symbol in priority_symbols
            if symbol.count("@") == 1
            and not any(character.isspace() for character in symbol)
            and symbol.split("@", 1)[1] in self._allowed_mics
        }
        # Finam discovery still validates the full catalog, but the selected
        # strategy contracts enter the metadata request queue first.
        setattr(self.broker, "_futures_priority_symbols", tuple(sorted(priority_symbols)))
        logger.info(
            "[FUTURES DISCOVERY] priority symbols configured=%d symbols=%s.",
            len(priority_symbols), ",".join(sorted(priority_symbols)) or "<none>",
        )
        async def on_priority_specs_ready(
            priority_specs: list[Any], priority_discovery: Mapping[str, Any] | None = None,
        ) -> None:
            """Start selected-symbol collection while the rest of the catalog is enriched."""
            partial_specs = [
                spec for spec in priority_specs
                if str(getattr(spec, "exchange", "") or "").strip().upper() in self._allowed_mics
            ]
            partial_discovery = (
                dict(priority_discovery)
                if isinstance(priority_discovery, Mapping) else {}
            )
            partial_discovery.update({
                "status": "PRIORITY_METADATA_READY",
                "catalog_complete": False,
                "full_catalog_enrichment_pending": True,
            })
            self.registry.replace(
                partial_specs,
                catalog_complete=False,
                discovery_diagnostics=partial_discovery,
            )
            unit_profile_status = self._apply_discovered_finam_unit_profiles(partial_specs)
            symbols = tuple(sorted(
                set(self.subscription_symbols())
                | set(self.diagnostic_subscription_symbols())
            ))
            if not symbols:
                market_data_status = {
                    "status": "SKIPPED",
                    "reason": "NO_SELECTED_CONTRACT_WITH_VALIDATED_UNIT_PROFILE",
                    "symbols": [],
                }
                partial_discovery["priority_market_data"] = market_data_status
                if isinstance(priority_discovery, dict):
                    priority_discovery.update(partial_discovery)
                self.registry.replace(
                    partial_specs,
                    catalog_complete=False,
                    discovery_diagnostics=partial_discovery,
                )
                logger.info(
                    "[FUTURES DISCOVERY] priority metadata ready but no selected contracts "
                    "have validated feed-unit profiles; full catalog enrichment continues."
                )
                return

            self._set_automatic_data_state(
                "STARTING_PRIORITY_MARKET_DATA",
                (
                    f"Спецификации выбранных контрактов готовы ({len(symbols)}); "
                    "запускаем их поток, пока продолжается обогащение полного каталога Finam."
                ),
            )
            try:
                # refresh_contracts already owns _finam_control_lock; calling the
                # decorated public method here would deadlock on the same lock.
                feed = await self._start_market_data_unlocked()
                feed_status = str(feed.get("status") or "UNKNOWN").upper()
                market_data_status = {
                    "status": (
                        "STARTED" if feed_status in {"RUNNING", "STARTING", "RECONNECTING"}
                        else "START_FAILED"
                    ),
                    "feed_status": feed_status,
                    "symbols": list(symbols),
                    "started_at": datetime.now(timezone.utc).isoformat(),
                    "catalog_enrichment_pending": True,
                    "unit_profiles": {
                        "valid_profile_count": unit_profile_status.get("valid_profile_count", 0),
                        "verified_profile_count": unit_profile_status.get("verified_profile_count", 0),
                        "provisional_research_only_profile_count": (
                            unit_profile_status.get("provisional_research_only_profile_count", 0)
                        ),
                    },
                }
                partial_discovery["priority_market_data"] = market_data_status
                if isinstance(priority_discovery, dict):
                    priority_discovery.update(partial_discovery)
                    partial_discovery = dict(priority_discovery)
                self.registry.replace(
                    partial_specs,
                    catalog_complete=False,
                    discovery_diagnostics=partial_discovery,
                )
                if market_data_status["status"] == "STARTED":
                    self.research_journal.record_runtime_event(
                        "INFO", "FINAM_PRIORITY_MARKET_DATA_STARTED",
                        {
                            "symbols": list(symbols),
                            "feed_status": feed_status,
                            "full_catalog_enrichment_pending": True,
                        },
                    )
                    self._set_automatic_data_state(
                        "COLLECTING_PRIORITY_MARKET_DATA",
                        (
                            f"Поток стакана и сделок по {len(symbols)} приоритетным контрактам "
                            "работает; полный каталог Finam ещё загружается. PAPER остаётся "
                            "заблокирован до завершения полного каталога и всех проверок."
                        ),
                    )
                else:
                    logger.warning(
                        "[FUTURES DISCOVERY] priority market feed did not start (status=%s); "
                        "full catalog enrichment continues.",
                        feed_status,
                    )
            except Exception as exc:
                market_data_status = {
                    "status": "START_FAILED",
                    "error_kind": type(exc).__name__,
                    "symbols": list(symbols),
                    "catalog_enrichment_pending": True,
                }
                partial_discovery["priority_market_data"] = market_data_status
                if isinstance(priority_discovery, dict):
                    priority_discovery.update(partial_discovery)
                    partial_discovery = dict(priority_discovery)
                self.registry.replace(
                    partial_specs,
                    catalog_complete=False,
                    discovery_diagnostics=partial_discovery,
                )
                self.research_journal.record_runtime_event(
                    "WARNING", "FINAM_PRIORITY_MARKET_DATA_START_FAILED",
                    {"symbols": list(symbols), "error_type": type(exc).__name__},
                )
                logger.warning(
                    "[FUTURES DISCOVERY] priority market feed start failed (%s); "
                    "full catalog enrichment continues.",
                    type(exc).__name__,
                )

        callback_attribute = "_futures_priority_specs_callback"
        had_previous_callback = hasattr(self.broker, callback_attribute)
        previous_callback = getattr(self.broker, callback_attribute, None)
        callback_installed = False
        try:
            setattr(self.broker, callback_attribute, on_priority_specs_ready)
            callback_installed = True
        except (AttributeError, TypeError):
            logger.info(
                "[FUTURES DISCOVERY] broker does not support priority-feed callback; "
                "market collection will start after full metadata discovery."
            )

        try:
            specs = await self.broker.get_futures_contract_specs()
        except Exception as exc:
            failure = {
                "status": "REFRESH_FAILED",
                "catalog_complete": False,
                "error_kind": type(exc).__name__,
                "reasons": ["FINAM_CONTRACT_DISCOVERY_FAILED"],
            }
            self.registry.replace(
                [],
                catalog_complete=False,
                discovery_diagnostics=failure,
            )
            # A priority-only feed may have been started before the remaining
            # catalog failed. Stop it before leaving the incomplete registry
            # published; otherwise the next discovery attempt would collide
            # with a still-running market manager.
            priority_feed = self.market_manager
            if priority_feed is not None:
                try:
                    stopped_feed = await priority_feed.stop()
                except Exception as stop_exc:
                    failure["priority_feed_cleanup_error_kind"] = type(stop_exc).__name__
                    self.research_journal.record_runtime_event(
                        "ERROR", "FINAM_PRIORITY_FEED_CLEANUP_FAILED",
                        {"error_type": type(stop_exc).__name__},
                    )
                    logger.exception(
                        "[FUTURES DISCOVERY] unable to stop priority feed after "
                        "catalog failure (%s).",
                        type(stop_exc).__name__,
                    )
                else:
                    stop_status = str(stopped_feed.get("status") or "").upper()
                    failure["priority_feed_cleanup_status"] = stop_status
                    if stop_status == "STOPPED":
                        self.market_manager = None
                        self._active_market_symbols = frozenset()
                        if self.research is not None:
                            self.research.reset_market_state()
                    else:
                        logger.error(
                            "[FUTURES DISCOVERY] priority feed cleanup returned "
                            "unexpected status=%s; feed manager remains tracked.",
                            stop_status or "UNKNOWN",
                        )
            # Registry snapshots are detached; republish diagnostics after
            # cleanup so the final stop outcome is visible to the operator.
            self.registry.replace(
                [],
                catalog_complete=False,
                discovery_diagnostics=failure,
            )
            logger.warning(
                "Finam futures contract discovery failed; previous metadata invalidated (%s).",
                type(exc).__name__,
            )
            raise
        finally:
            if callback_installed:
                if had_previous_callback:
                    setattr(self.broker, callback_attribute, previous_callback)
                else:
                    try:
                        delattr(self.broker, callback_attribute)
                    except AttributeError:
                        pass

        discovery = getattr(self.broker, "_futures_contract_discovery_diagnostics", None)
        discovery = dict(discovery) if isinstance(discovery, Mapping) else {}
        # A real Finam adapter always publishes diagnostics. Missing diagnostics
        # are retained as a compatibility path for injected test/custom brokers.
        catalog_complete = (
            bool(discovery.get("catalog_complete"))
            if discovery else True
        )
        pagination = discovery.get("catalog_pagination", {})
        if isinstance(pagination, Mapping) and (
            pagination.get("pagination_truncated") is True
            or pagination.get("complete") is False
        ):
            catalog_complete = False
        filtered = [spec for spec in specs if spec.exchange.upper() in self._allowed_mics]
        logger.info(
            "[FUTURES AUTO] contract discovery returned specs=%d allowed_mic_specs=%d "
            "catalog_complete=%s discovery_status=%s.",
            len(specs), len(filtered), catalog_complete,
            str(discovery.get("status") or "UNKNOWN"),
        )
        count = self.registry.replace(
            filtered,
            catalog_complete=catalog_complete,
            discovery_diagnostics=discovery,
        )

        # Market-data unit conversion is shared by the early priority phase
        # and the final full catalog. Only exact selected RTSX contracts qualify.
        finam_unit_profiles = self._apply_discovered_finam_unit_profiles(filtered)

        # Read only MOEX exchange-fee metadata for the exact selected contracts.
        # Finam remains the sole market-data source and broker fee stays separate.
        moex_fee_status = await self._refresh_moex_fee_schedules(force=True)
        return {
            "discovered": len(specs), "registered": count,
            "catalog_complete": catalog_complete,
            "discovery": discovery,
            "allowed_mics": sorted(self._allowed_mics),
            "configured_fee_symbols": sorted(self._paper_config.get("fees", {})),
            "moex_fee_schedules": moex_fee_status,
            "provisional_market_data_unit_symbols": sorted(self._provisional_unit_symbols),
            "finam_unit_profiles": finam_unit_profiles,
            "invalid_unit_mappings": list(self._invalid_unit_mappings),
            "registry": self._contract_summary(),
        }

    def _record_blocked_account_discovery(self, reason: str) -> dict[str, Any]:
        """Persist a sanitized failed account-discovery attempt without reading account data."""
        if self.paper_state is None:
            raise RuntimeError("Futures PAPER state database is not configured")
        attempted_at = datetime.now(timezone.utc)
        audit_id = self.paper_state.record_reconciliation(
            source="FINAM_ACCOUNT_DISCOVERY",
            trusted=False,
            consistent=False,
            reasons=(reason,),
            observed_at=None,
            attempted_at=attempted_at,
        )
        payload = {
            "status": "BLOCKED",
            "trusted": False,
            "consistent": False,
            "source": "FINAM_ACCOUNT_DISCOVERY",
            "account_scope": "BLOCKED",
            "observed_at": None,
            "audit_id": audit_id,
            "snapshot_complete": False,
            "snapshot_reasons": [reason],
            "reasons": [reason],
            "positions_count": None,
            "orders_count": None,
            "read_only": True,
            "state_repair_performed": False,
            "order_actions_performed": False,
            "restored_from_history": False,
            "freshness": "NO_ACCOUNT_SNAPSHOT",
        }
        self._last_account_reconciliation = payload
        return payload

    @_serialize_finam_control_plane
    async def reconcile_account(self) -> dict[str, Any]:
        """Read-only Finam account comparison; never repairs state or routes orders."""
        if not self._connected or self.broker is None:
            raise RuntimeError("Finam authentication is required before account reconciliation")
        if self.paper_state is None:
            raise RuntimeError("Futures PAPER state database is not configured")
        discover = getattr(self.broker, "discover_accounts", None)
        if not callable(discover):
            return self._record_blocked_account_discovery(
                "FINAM_ACCOUNT_DISCOVERY_UNAVAILABLE"
            )
        try:
            discovered_account_id = await discover()
        except Exception as exc:
            # Do not expose broker exception messages or response payloads:
            # they may contain account/session details. Persist only the type.
            return self._record_blocked_account_discovery(
                f"FINAM_ACCOUNT_DISCOVERY_FAILED:{type(exc).__name__}"
            )
        if isinstance(discovered_account_id, bool) or not isinstance(
            discovered_account_id, (str, int)
        ):
            return self._record_blocked_account_discovery(
                "FINAM_ACCOUNT_ID_AMBIGUOUS_OR_INVALID"
            )
        account_id = str(discovered_account_id).strip()
        if not account_id:
            return self._record_blocked_account_discovery(
                "FINAM_ACCOUNT_ID_EMPTY"
            )
        snapshot = await fetch_finam_account_snapshot(
            client=self.broker,
            account_id=account_id,
            allowed_mics=tuple(sorted(self._allowed_mics)),
        )
        now = datetime.now(timezone.utc)
        result = reconcile_futures_account(
            store=self.paper_state, snapshot=snapshot, now=now,
            max_snapshot_age_seconds=10.0,
            expected_account_id=account_id,
        )
        audit_id = self.paper_state.record_reconciliation(
            source=snapshot.source, trusted=result.trusted,
            consistent=result.consistent, reasons=result.reasons,
            observed_at=result.observed_at, attempted_at=now,
        )
        payload = {
            "status": "CONSISTENT" if result.consistent and result.trusted else "BLOCKED",
            "trusted": result.trusted,
            "consistent": result.consistent,
            "source": snapshot.source,
            "account_scope": (
                "MATCHED" if snapshot.complete is True
                and snapshot.account_id == account_id
                and not any(reason.startswith((
                    "ACCOUNT_ID_",
                    "FINAM_ACCOUNT_SCOPE_",
                    "FINAM_SESSION_CHANGED_",
                    "SNAPSHOT_ACCOUNT_ID_",
                    "SNAPSHOT_ACCOUNT_",
                )) for reason in result.reasons)
                else "BLOCKED"
            ),
            "observed_at": result.observed_at.isoformat() if result.observed_at else None,
            "audit_id": audit_id,
            "snapshot_complete": snapshot.complete is True,
            "snapshot_reasons": list(snapshot.reasons),
            "reasons": list(result.reasons),
            "positions_count": len(snapshot.positions),
            "orders_count": len(snapshot.orders),
            "allowed_mics": sorted(self._allowed_mics),
            "excluded_non_futures_position_count": snapshot.excluded_position_count,
            "excluded_non_futures_order_count": snapshot.excluded_order_count,
            "excluded_non_futures_mics": list(snapshot.excluded_mics),
            "read_only": True,
            "state_repair_performed": False,
            "order_actions_performed": False,
        }
        self._last_account_reconciliation = payload
        return payload

    def subscription_symbols(self) -> tuple[str, ...]:
        """Match exact catalog identifiers with explicit units; reject ambiguous roots."""
        candidates: list[str] = []
        for spec in self.registry.all_specs():
            if spec.exchange.upper() not in self._allowed_mics:
                continue
            root = spec.symbol.split("@", 1)[0].upper()
            unit_spec = self.units.get(root)
            if not isinstance(unit_spec, Mapping):
                continue
            if str(unit_spec.get("finam_symbol") or "").strip().upper() != spec.symbol.upper():
                continue
            candidates.append(spec.symbol.upper())
        roots: dict[str, list[str]] = {}
        for symbol in candidates:
            roots.setdefault(symbol.split("@", 1)[0], []).append(symbol)
        ambiguous = {root for root, values in roots.items() if len(values) > 1}
        return tuple(sorted(x for x in candidates if x.split("@", 1)[0] not in ambiguous))

    def _invalidate_rejected_order_book(self, event: Mapping[str, Any], reason: str) -> None:
        """Invalidate a parser delta chain when a book event is rejected downstream."""
        if str(event.get("event_type") or "").strip().upper() != "ORDER_BOOK":
            return
        if reason == "REJECTED_RESEARCH_VALIDATION" and str(
            event.get("book_reason") or ""
        ).upper() in {"CROSSED_BBO", "EMPTY_SNAPSHOT", "MISSING_BBO_SIDE"}:
            return

        symbol = str(event.get("symbol") or "").strip().upper()
        invalidator = getattr(self.broker, "invalidate_order_book_stream_state", None)
        if not callable(invalidator):
            self._exchange_time_validation["last_invalidation_reason"] = (
                "ORDER_BOOK_INVALIDATION_API_UNAVAILABLE"
            )
            self.research_journal.record_runtime_event(
                "ERROR", "ORDER_BOOK_INVALIDATION_API_UNAVAILABLE",
                {"symbol": symbol, "rejection_reason": reason},
            )
            if self.paper_worker.status()["running"] or self.paper_control.status()["armed"]:
                self.stop_paper(automatic_pause=False)
            return
        try:
            invalidated = invalidator(symbol, reason=reason)
        except Exception as exc:
            invalidated = False
            failure = f"ORDER_BOOK_INVALIDATION_FAILED:{type(exc).__name__}"
        else:
            failure = "ORDER_BOOK_INVALIDATION_REJECTED_SYMBOL"
        if not invalidated:
            self._exchange_time_validation["last_invalidation_reason"] = failure
            self.research_journal.record_runtime_event(
                "ERROR", failure, {"symbol": symbol, "rejection_reason": reason},
            )
            if self.paper_worker.status()["running"] or self.paper_control.status()["armed"]:
                self.stop_paper(automatic_pause=False)
            return

        self._exchange_time_validation["order_book_delta_chain_invalidations"] += 1
        self._exchange_time_validation["last_invalidated_symbol"] = symbol
        self._exchange_time_validation["last_invalidation_reason"] = reason
        self.research_journal.record_runtime_event(
            "WARNING", "ORDER_BOOK_DELTA_CHAIN_INVALIDATED",
            {"symbol": symbol, "rejection_reason": reason},
        )

    def _on_market_event(self, event: dict[str, Any]) -> bool:
        """Validate one transport event and persist its outcome asynchronously."""
        self._feed_validation["received"] += 1
        processing_started = time.perf_counter()

        event_age_sec: float | None = None
        socket_ingress_age_sec: float | None = None

        def finish(outcome: str) -> bool:
            if isinstance(event, Mapping):
                journal_event = dict(event)
                journal_event["_processing_latency_ms"] = (time.perf_counter() - processing_started) * 1000.0
                if event_age_sec is not None:
                    journal_event["_exchange_event_age_sec"] = event_age_sec
                if socket_ingress_age_sec is not None:
                    journal_event["_provider_event_age_at_socket_ingress_sec"] = socket_ingress_age_sec
                if outcome != "ACCEPTED":
                    rejection_reason = (
                        journal_event.get("_research_rejection_reason")
                        or journal_event.get("_feed_rejection_reason")
                        or outcome
                    )
                    journal_event["_diagnostic_rejection_reason"] = str(
                        rejection_reason
                    )[:160]
                self.research_journal.record_market_event(journal_event, outcome)
            else:
                self.research_journal.record_runtime_event(
                    "WARNING", "MALFORMED_MARKET_EVENT", {"event_type": type(event).__name__}
                )
            return outcome == "ACCEPTED"

        if not isinstance(event, dict):
            self._feed_validation["malformed"] += 1
            return finish("REJECTED_MALFORMED")
        kind = str(event.get("event_type") or "").strip().upper()
        symbol = str(event.get("symbol") or event.get("ticker") or event.get("security_code") or "").strip().upper()
        try:
            received = float(event.get("received_monotonic") or 0.0)
        except (TypeError, ValueError, OverflowError):
            received = 0.0
        if kind not in {"ORDER_BOOK", "INSTRUMENT_TRADE", "INSTRUMENT_TRADES"} or not symbol or "@" not in symbol or received <= 0 or not isfinite(received):
            event["_feed_rejection_reason"] = "MALFORMED_MARKET_ENVELOPE"
            self._feed_validation["malformed"] += 1
            return finish("REJECTED_INVALID_ENVELOPE")
        if self._active_market_symbols and symbol not in self._active_market_symbols:
            event["_feed_rejection_reason"] = "UNEXPECTED_MARKET_SYMBOL"
            self._feed_validation["unexpected_symbol"] += 1
            return finish("REJECTED_UNEXPECTED_SYMBOL")

        if self._validate_exchange_timestamps:
            timestamp_value = (
                (event.get("order_book_timestamp") or event.get("timestamp"))
                if kind == "ORDER_BOOK" else event.get("timestamp")
            )
            if timestamp_value in (None, ""):
                event["_feed_rejection_reason"] = "MISSING_EXCHANGE_TIMESTAMP"
                self._exchange_time_validation["rejected_missing_or_invalid"] += 1
                self._exchange_time_validation["last_rejection"] = "MISSING_EXCHANGE_TIMESTAMP"
                self._invalidate_rejected_order_book(event, "REJECTED_MISSING_EXCHANGE_TIMESTAMP")
                return finish("REJECTED_MISSING_EXCHANGE_TIMESTAMP")
            try:
                event_at = _event_datetime(timestamp_value)
                event_age_sec = (datetime.now(timezone.utc) - event_at).total_seconds()
            except (TypeError, ValueError, ArithmeticError, OverflowError):
                event["_feed_rejection_reason"] = "INVALID_EXCHANGE_TIMESTAMP"
                self._exchange_time_validation["rejected_missing_or_invalid"] += 1
                self._exchange_time_validation["last_rejection"] = "INVALID_EXCHANGE_TIMESTAMP"
                self._invalidate_rejected_order_book(event, "REJECTED_INVALID_EXCHANGE_TIMESTAMP")
                return finish("REJECTED_INVALID_EXCHANGE_TIMESTAMP")

            received_at_value = event.get("received_at_utc")
            if received_at_value not in (None, ""):
                try:
                    received_at = _event_datetime(received_at_value)
                    socket_ingress_age_sec = (received_at - event_at).total_seconds()
                except (TypeError, ValueError, ArithmeticError, OverflowError):
                    socket_ingress_age_sec = None

            self._exchange_time_validation["checked"] += 1
            self._exchange_time_validation["last_event_age_sec"] = round(event_age_sec, 3)
            age_kind = "order_book" if kind == "ORDER_BOOK" else "trades"
            if socket_ingress_age_sec is None or not isfinite(socket_ingress_age_sec):
                self._exchange_time_validation["socket_ingress_age_buckets"][age_kind]["INVALID"] += 1
            else:
                ingress_age = round(socket_ingress_age_sec, 3)
                self._exchange_time_validation["socket_ingress_age_sec"][age_kind] = ingress_age
                self._exchange_time_validation["socket_ingress_age_samples"][age_kind] += 1
                prior_ingress_max = self._exchange_time_validation["max_socket_ingress_age_sec"][age_kind]
                self._exchange_time_validation["max_socket_ingress_age_sec"][age_kind] = round(
                    max(float(prior_ingress_max or 0.0), ingress_age), 3
                )
                ingress_bucket = (
                    "PROVIDER_TIMESTAMP_AHEAD_OF_INGRESS" if ingress_age < 0 else
                    "0_TO_1_SEC" if ingress_age <= 1 else
                    "1_TO_3_SEC" if ingress_age <= 3 else
                    "3_TO_10_SEC" if ingress_age <= 10 else
                    "10_TO_30_SEC" if ingress_age <= 30 else
                    "OVER_30_SEC"
                )
                self._exchange_time_validation["socket_ingress_age_buckets"][age_kind][ingress_bucket] += 1
            self._exchange_time_validation["last_event_type"] = kind
            self._exchange_time_validation["last_symbol"] = symbol
            self._exchange_time_validation["last_rejection"] = None
            if event_age_sec < -self._max_exchange_future_skew_sec:
                age_bucket = "FUTURE_BEYOND_TOLERANCE"
            elif event_age_sec < 0:
                age_bucket = "FUTURE_WITHIN_TOLERANCE"
            elif event_age_sec <= 1:
                age_bucket = "0_TO_1_SEC"
            elif event_age_sec <= 3:
                age_bucket = "1_TO_3_SEC"
            elif event_age_sec <= 10:
                age_bucket = "3_TO_10_SEC"
            elif event_age_sec <= 30:
                age_bucket = "10_TO_30_SEC"
            else:
                age_bucket = "OVER_30_SEC"
            self._exchange_time_validation["event_age_buckets"][age_kind][age_bucket] += 1
            if event_age_sec >= 0:
                previous_max = self._exchange_time_validation["max_event_age_sec"][age_kind]
                self._exchange_time_validation["max_event_age_sec"][age_kind] = round(
                    max(float(previous_max or 0.0), event_age_sec), 3
                )
            if event_age_sec < -self._max_exchange_future_skew_sec:
                event["_feed_rejection_reason"] = "FUTURE_EXCHANGE_TIMESTAMP"
                self._exchange_time_validation["rejected_future"] += 1
                self._exchange_time_validation["last_rejection"] = "FUTURE_EXCHANGE_TIMESTAMP"
                self._invalidate_rejected_order_book(event, "REJECTED_FUTURE_EXCHANGE_TIMESTAMP")
                return finish("REJECTED_FUTURE_EXCHANGE_TIMESTAMP")
            max_exchange_age = (
                self._max_exchange_book_age_sec
                if kind == "ORDER_BOOK" else self._max_exchange_trade_age_sec
            )
            if event_age_sec > max_exchange_age:
                event["_feed_rejection_reason"] = "STALE_EXCHANGE_TIMESTAMP"
                counter = (
                    "rejected_stale_order_book"
                    if kind == "ORDER_BOOK" else "rejected_stale_trades"
                )
                self._exchange_time_validation[counter] += 1
                self._exchange_time_validation["last_rejection"] = "STALE_EXCHANGE_TIMESTAMP"
                self._invalidate_rejected_order_book(event, "REJECTED_STALE_EXCHANGE_TIMESTAMP")
                return finish("REJECTED_STALE_EXCHANGE_TIMESTAMP")

        # Research validates IDs and event ordering but does not mutate the raw event.
        # Keep raw samples for malformed/order-flow-rejected observations so they remain
        # diagnosable, but do not count a duplicate provider trade as a new independent
        # calibration observation.
        research_event = event
        if kind == "INSTRUMENT_TRADES":
            research_event = {**event, "event_type": "INSTRUMENT_TRADE"}
        observation = None
        if self.research is None:
            self._research_pipeline_metrics["events_without_engine"] += 1
            self._research_pipeline_metrics["last_event_outcome"] = "RESEARCH_ENGINE_UNAVAILABLE"
            self._research_pipeline_metrics["last_unavailable_reason"] = (
                "RESEARCH_UNIT_PROFILES_REJECTED"
                if self._invalid_unit_mappings
                else "RESEARCH_UNIT_PROFILES_UNAVAILABLE"
                if not self.units
                else "RESEARCH_ENGINE_NOT_INITIALIZED"
            )
        else:
            self._research_pipeline_metrics["ingest_attempted"] += 1
            observation = self.research.ingest(research_event)
            if not self.research.last_ingest_accepted:
                rejection_reason = getattr(
                    self.research, "last_ingest_rejection_reason", None
                )
                rejection_reason = str(rejection_reason or "UNSPECIFIED_RESEARCH_REJECTION")[:160]
                self._research_pipeline_metrics["ingest_rejected"] += 1
                self._research_pipeline_metrics["last_event_outcome"] = "RESEARCH_INGEST_REJECTED"
                self._increment_research_pipeline_bucket(
                    "ingest_rejection_reasons", rejection_reason
                )
                if rejection_reason != "DUPLICATE_TRADE_ID":
                    self.volume_diagnostics.record(event)
                event["_research_rejection_reason"] = rejection_reason
                if rejection_reason == "DUPLICATE_TRADE_ID":
                    self._feed_validation["duplicate_trade_id"] += 1
                elif rejection_reason.startswith("MALFORMED_EVENT:"):
                    self._feed_validation["malformed"] += 1
                self._feed_validation["research_rejected"] += 1
                self._feed_validation["last_research_rejection_reason"] = rejection_reason
                reason_counts = self._feed_validation["research_rejection_reasons"]
                reason_bucket = rejection_reason
                if reason_bucket not in reason_counts and len(reason_counts) >= 64:
                    reason_bucket = "OTHER_RESEARCH_REJECTIONS"
                reason_counts[reason_bucket] = int(reason_counts.get(reason_bucket, 0) or 0) + 1
                # The parser has already reconstructed and validated its own
                # provider delta chain. A downstream Research rejection only
                # invalidates shadow state; resetting the upstream chain here
                # creates needless unsubscribe/resubscribe loops and stalls books.
                return finish("REJECTED_RESEARCH_VALIDATION")
            if observation is None:
                self._research_pipeline_metrics["accepted_without_observation"] += 1
                self._research_pipeline_metrics["last_event_outcome"] = (
                    "RESEARCH_ACCEPTED_WITHOUT_OBSERVATION"
                )
                no_observation_reason = (
                    getattr(self.research, "last_ingest_rejection_reason", None)
                    or "NO_ORDER_FLOW_SNAPSHOT"
                )
                self._research_pipeline_metrics["last_no_observation_reason"] = str(
                    no_observation_reason
                )[:128]
            else:
                self._research_pipeline_metrics["observations_emitted"] += 1
                self._research_pipeline_metrics["last_event_outcome"] = "OBSERVATION_EMITTED"
                self._research_pipeline_metrics["last_observation_at"] = (
                    datetime.now(timezone.utc).isoformat()
                )
                self._research_pipeline_metrics["last_observation_symbol"] = str(
                    observation.symbol
                ).upper()[:128]
                self._research_pipeline_metrics["last_observation_status"] = str(
                    observation.status
                )[:64]
                self._research_pipeline_metrics["last_observation_reason"] = str(
                    observation.reason
                )[:128]
                self._increment_research_pipeline_bucket(
                    "observation_status_counts", observation.status
                )
                self._increment_research_pipeline_bucket(
                    "observation_reason_counts", observation.reason
                )
        self.volume_diagnostics.record(event)
        self._feed_validation["accepted"] += 1
        if observation is not None:
            self.diagnostics.record(observation)
            decision_recorded = self.research_journal.record_strategy_decision(observation)
            if decision_recorded:
                self._research_pipeline_metrics["decision_records_accepted"] += 1
            else:
                self._research_pipeline_metrics["decision_records_rejected"] += 1
            if self.paper_worker.status()["running"]:
                result = self.paper_worker.process_observation(observation)
                # The strategy_decisions stream already records/aggregates every
                # observation. Do not duplicate every feed update as a large PAPER
                # event containing a full worker/position-manager status snapshot.
                # Persist only an actionable non-empty PAPER pipeline result; the
                # immutable account-state ledger remains the source of order/fill detail.
                if result is not None:
                    if isinstance(result, Mapping):
                        paper_result = {
                            "status": result.get("status"),
                            "reasons": list(result.get("reasons", ()) or ()),
                        }
                    else:
                        paper_result = {
                            "status": getattr(result, "status", None),
                            "reasons": list(getattr(result, "reasons", ()) or ()),
                        }
                    self.research_journal.record_paper_event("PAPER_SIGNAL_RESULT", {
                        "symbol": symbol,
                        "observation_status": observation.status,
                        "paper_result": paper_result,
                    })
                self._refresh_paper_ledger_audit()
        return finish("ACCEPTED")

    def diagnostic_subscription_symbols(self) -> tuple[str, ...]:
        """Return configured symbols or a bounded, verified read-only market-data universe."""
        configured = self._market_data_config.get("diagnostic_symbols", ())
        if isinstance(configured, (list, tuple)) and configured:
            catalog = {
                spec.symbol.upper(): spec
                for spec in self.registry.all_specs()
                if spec.exchange.upper() in self._allowed_mics
            }
            accepted = []
            for raw in configured:
                symbol = str(raw or "").strip().upper()
                if symbol.count("@") != 1 or any(ch.isspace() for ch in symbol):
                    continue
                root, mic = symbol.split("@", 1)
                if not root or mic not in self._allowed_mics or symbol not in catalog:
                    continue
                if catalog[symbol].exchange.upper() != mic:
                    continue
                accepted.append(symbol)
            return tuple(sorted(set(accepted)))

        if not self._automatic_subscribe_enabled:
            return ()

        today = datetime.now(timezone.utc).date()

        def underlying_root(symbol: str) -> str:
            ticker = symbol.split('@', 1)[0].upper()
            if '-' in ticker:
                prefix, suffix = ticker.rsplit('-', 1)
                compact = suffix.replace('.', '')
                if prefix and compact.isdigit() and len(compact) in {3, 4}:
                    return prefix
            month_codes = 'FGHJKMNQUVXZ'
            for index in range(len(ticker) - 2, 0, -1):
                suffix = ticker[index:]
                if (
                    ticker[index] in month_codes
                    and suffix[1:].isdigit()
                    and len(suffix[1:]) in {1, 2}
                ):
                    return ticker[:index]
            return ticker

        nearest_by_root: dict[str, tuple[date, str]] = {}
        for spec in self.registry.all_specs():
            symbol = str(spec.symbol or '').strip().upper()
            if (
                spec.exchange.upper() not in self._allowed_mics
                or symbol.count('@') != 1
                or not spec.is_tradable
                or spec.metadata_conflicts
                or spec.price_tick <= 0
            ):
                continue
            expiry = spec.last_trade_date or spec.expiration_date
            if expiry is not None and expiry < today:
                continue
            root = underlying_root(symbol)
            previous = nearest_by_root.get(root)
            if previous is None or ((expiry or date.max), symbol) < previous:
                nearest_by_root[root] = (expiry or date.max, symbol)

        candidates = sorted(nearest_by_root.values(), key=lambda item: (item[0], item[1]))
        return tuple(symbol for _, symbol in candidates[:self._automatic_max_symbols])

    def _set_automatic_paper_state(
        self, status: str, message: str, reasons: tuple[str, ...] | list[str] = (),
    ) -> None:
        normalized_status = str(status)
        normalized_reasons = list(dict.fromkeys(
            str(item) for item in reasons if str(item)
        ))
        previous = getattr(self, "_paper_auto_start_state", {})
        reason_details = build_readiness_reason_details(normalized_reasons)
        confirmation_reasons = tuple(sorted(
            detail["code"] for detail in reason_details
            if detail.get("category") == "CONFIRMATION_REQUIRED"
        ))
        # Keep the live UI state current, but persist only material transitions.
        # Freshness/session reasons can toggle repeatedly during reconnects; they
        # remain visible in status while the diagnostic journal records the
        # first transition and any change to a permanent confirmation blocker.
        fingerprint = (
            normalized_status,
            confirmation_reasons,
            self._automatic_paper_start_enabled,
        )
        previous_fingerprint = getattr(self, "_paper_auto_start_event_fingerprint", None)
        event_changed = previous_fingerprint != fingerprint
        reasons_changed = previous.get("reasons") != normalized_reasons
        suppressed_updates = int(previous.get("transient_reason_changes_suppressed", 0) or 0)
        if reasons_changed and not event_changed:
            suppressed_updates += 1
        self._paper_auto_start_event_fingerprint = fingerprint
        self._paper_auto_start_state = {
            "enabled": self._automatic_paper_start_enabled,
            "status": normalized_status, "message": str(message),
            "reasons": normalized_reasons,
            "reason_details": reason_details,
            "transient_reason_changes_suppressed": suppressed_updates,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }
        if event_changed:
            level = (
                "WARNING"
                if normalized_status in {
                    "READINESS_ERROR", "BLOCKED_CONFIGURATION", "START_BLOCKED"
                }
                else "INFO"
            )
            self.research_journal.record_runtime_event(
                level, "PAPER_AUTO_START_STATE_CHANGED",
                {
                    "enabled": self._automatic_paper_start_enabled,
                    "status": normalized_status,
                    "reasons": normalized_reasons[:30],
                    "reason_details": reason_details[:30],
                    "transient_reason_changes_suppressed": suppressed_updates,
                },
            )

    def _maybe_auto_start_paper(self) -> dict[str, Any]:
        """Arm local PAPER only after the feed, contract policy, and strategy warm-up are ready."""
        if not self._automatic_paper_start_enabled:
            self._set_automatic_paper_state("DISABLED", "Автоматический запуск PAPER отключён настройкой.")
            return dict(self._paper_auto_start_state)
        if self._paper_auto_paused:
            self._set_automatic_paper_state(
                "PAUSED_BY_OPERATOR", "Автозапуск PAPER приостановлен оператором до перезапуска приложения."
            )
            return dict(self._paper_auto_start_state)
        if self.paper_worker.status().get("running"):
            self._set_automatic_paper_state("RUNNING", "PAPER работает в локальном симуляторе.")
            return dict(self._paper_auto_start_state)

        try:
            readiness = self._paper_readiness()
        except Exception as exc:
            self._set_automatic_paper_state(
                "READINESS_ERROR", "Не удалось безопасно проверить готовность PAPER.",
                [f"PAPER_READINESS_ERROR:{type(exc).__name__}"],
            )
            return dict(self._paper_auto_start_state)

        if readiness.get("enabled") is not True:
            reasons = list(readiness.get("reasons") or [])
            self._set_automatic_paper_state(
                "WAITING_FOR_CONFIGURATION" if readiness.get("status") == "DISABLED" else "BLOCKED_CONFIGURATION",
                "PAPER ожидает включения и полной проверки параметров стратегии, комиссий и исполнения.",
                reasons or ["FUTURES_PAPER_CONFIGURATION_REQUIRED"],
            )
            return dict(self._paper_auto_start_state)

        if (
            readiness.get("status") != "READY_FOR_EXPLICIT_START"
            or readiness.get("market_data_ready") is not True
        ):
            self._set_automatic_paper_state(
                "WAITING_FOR_MARKET_READINESS",
                "Сбор продолжается: ждём свежие данные, подтверждённые контракты и торговые календари.",
                list(readiness.get("reasons") or []) + list(readiness.get("market_data_reasons") or []),
            )
            return dict(self._paper_auto_start_state)

        if self.research is None:
            self._set_automatic_paper_state(
                "WAITING_FOR_RESEARCH_CONFIGURATION",
                "Стратегия не активирована: отсутствует проверенная конфигурация потока заявок.",
                ["FUTURES_ORDER_FLOW_UNITS_EMPTY"],
            )
            return dict(self._paper_auto_start_state)

        selected = {
            str(row.get("symbol") or "").strip().upper()
            for row in readiness.get("contracts", [])
            if isinstance(row, Mapping)
            and row.get("ready") is True
            and row.get("selected_for_paper") is True
        }
        diagnostics = self.research.diagnostics()
        bar_counts = diagnostics.get("closed_bar_counts", {}) if isinstance(diagnostics, Mapping) else {}
        min_bars = int(getattr(getattr(self.research, "structure_policy", None), "min_bars", 8))
        warmed = sorted(
            symbol for symbol in selected
            if isinstance(bar_counts, Mapping) and int(bar_counts.get(symbol, 0) or 0) >= min_bars
        )
        if len(warmed) < self._automatic_paper_min_strategy_contracts:
            self._set_automatic_paper_state(
                "COLLECTING_STRATEGY_HISTORY",
                f"Рынок доступен. Накопление истории стратегии: {len(warmed)}/"
                f"{self._automatic_paper_min_strategy_contracts} контракт(ов) с {min_bars} закрытыми барами.",
                ["STRATEGY_WARMUP_INCOMPLETE"],
            )
            return dict(self._paper_auto_start_state)

        self._set_automatic_paper_state(
            "STARTING", "Все проверки пройдены; запускается локальный PAPER-симулятор.",
        )
        try:
            result = self.start_paper(automatic=True)
        except (RuntimeError, ValueError) as exc:
            self._set_automatic_paper_state(
                "START_BLOCKED", "Автоматический запуск остановлен защитной проверкой.",
                [f"PAPER_AUTO_START_BLOCKED:{str(exc)[:160]}"],
            )
            return dict(self._paper_auto_start_state)
        if result.get("worker_started") is True:
            self._set_automatic_paper_state(
                "RUNNING", "PAPER автоматически запущен после накопления достаточной истории.",
            )
        else:
            self._set_automatic_paper_state(
                "START_BLOCKED", "PAPER не подтвердил запуск; торговля не начата.",
                ["PAPER_WORKER_START_NOT_CONFIRMED"],
            )
        return dict(self._paper_auto_start_state)

    @_serialize_finam_control_plane
    async def start_market_data(self) -> dict[str, Any]:
        return await self._start_market_data_unlocked()

    async def _start_market_data_unlocked(self) -> dict[str, Any]:
        """Start the feed when the caller already owns the Finam control-plane lock."""
        if self._closed:
            raise RuntimeError("FUTURES_RUNTIME_CLOSED")
        if not self._connected or self.broker is None:
            raise RuntimeError("Finam authentication is required")
        if self.market_manager and self.market_manager.status()["status"] in {"RUNNING", "STARTING", "RECONNECTING"}:
            return self.market_manager.status()
        symbols = tuple(sorted(set(self.subscription_symbols()) | set(self.diagnostic_subscription_symbols())))
        if not symbols:
            raise RuntimeError(
                "No eligible contracts: refresh metadata and configure exact Research units "
                "or explicit FUTURES_MARKET_DATA.diagnostic_symbols"
            )
        # A new stream must build a new provider snapshot; never reuse an old book.
        if self.research is not None:
            self.research.reset_market_state()
        self._active_market_symbols = frozenset(str(x).strip().upper() for x in symbols)
        self.market_manager = FuturesMarketDataManager(
            self.broker, self._on_market_event,
            on_disconnect=self._on_market_data_disconnect,
            max_book_age_sec=self._max_book_age_sec,
            max_trade_age_sec=self._max_trade_age_sec,
            queue_capacity=self._market_data_queue_capacity,
            max_queue_depth_for_ready=self._max_queue_depth_for_ready,
            queue_put_timeout_sec=self._market_data_config.get(
                "queue_put_timeout_sec", 1.0
            ),
        )
        result = await self.market_manager.start(symbols)
        self.research_journal.record_runtime_event("INFO", "MARKET_DATA_START_REQUESTED", {
            "symbols": list(symbols), "status": result.get("status"),
        })
        return result

    def _on_market_data_disconnect(self) -> None:
        self.research_journal.record_runtime_event("WARNING", "MARKET_DATA_DISCONNECTED", {
            "paper_was_running": self.paper_worker.status().get("running", False),
        })
        # Without a fresh feed, PAPER cannot protect open positions. Disarm immediately;
        # auto-start may re-arm only after feed recovery and a fresh strategy warm-up.
        if self.paper_worker.status()["running"] or self.paper_control.status()["armed"]:
            self.stop_paper(automatic_pause=False)
        if self.research is not None:
            self.research.reset_market_state()

    @_serialize_finam_control_plane
    async def stop_market_data(self) -> dict[str, Any]:
        if self.paper_worker.status()["running"] or self.paper_control.status()["armed"]:
            self.stop_paper(automatic_pause=True)
        if self.market_manager is None:
            return {"status": "NOT_STARTED", "symbols": [], "counts": {}, "queue_depth": 0}
        return await self.market_manager.stop()

    def _refresh_paper_ledger_audit(self) -> None:
        if self.paper_state is None:
            return
        checked_at = datetime.now(timezone.utc).isoformat()
        try:
            report = self.paper_state.audit_ledger(require_execution_reports=True, require_fee_breakdown=True)
            self._paper_ledger_audit = {
                "available": True, "consistent": report.consistent,
                "issues": list(report.issues), "checked_at": checked_at,
            }
        except Exception as exc:
            self._paper_ledger_audit = {
                "available": False, "consistent": False,
                "issues": [f"PAPER_LEDGER_AUDIT_ERROR:{type(exc).__name__}"],
                "checked_at": checked_at,
            }

    def start_paper(self, *, automatic: bool = False) -> dict[str, Any]:
        with self._paper_lifecycle_lock:
            if not automatic:
                self._paper_auto_paused = False
            return self._start_paper_locked(automatic=automatic)

    def _start_paper_locked(self, *, automatic: bool = False) -> dict[str, Any]:
        """Start the isolated local PAPER worker after all readiness and recovery checks."""
        if self._closed:
            raise RuntimeError("FUTURES_RUNTIME_CLOSED")
        if self.paper_worker.status()["running"]:
            return self._paper_status()
        readiness = self._paper_readiness()
        if (
            readiness.get("status") != "READY_FOR_EXPLICIT_START"
            or readiness.get("market_data_ready") is not True
        ):
            raise RuntimeError("FUTURES_PAPER_READINESS_BLOCKED")
        if automatic and (not self._automatic_paper_start_enabled or self._paper_auto_paused):
            raise RuntimeError("PAPER_AUTOMATIC_START_DISABLED_OR_PAUSED")
        market_status = self.market_manager.status() if self.market_manager else {}
        if (
            not self._connected or self.broker is None
            or market_status.get("status") != "RUNNING"
            or market_status.get("connected") is not True
        ):
            raise RuntimeError("FUTURES_PAPER_MARKET_FEED_NOT_RUNNING")
        if self.research is None or self.paper_state is None:
            raise RuntimeError("FUTURES_PAPER_RUNTIME_COMPONENTS_MISSING")

        # Audit the durable ledger before recovery can replay even one fill.
        # Recovery is a write path; corrupted aggregates must never be mutated
        # while attempting to make the ledger look healthy.
        self._refresh_paper_ledger_audit()
        if not self._paper_ledger_audit.get("consistent", False):
            raise RuntimeError("PAPER_LEDGER_INCONSISTENT_BEFORE_RECOVERY")

        try:
            policy = FuturesPaperRiskConfig.from_mapping(self._paper_config)
        except FuturesPaperPolicyError as exc:
            raise RuntimeError("FUTURES_PAPER_POLICY_INVALID") from exc
        contracts = {
            spec.symbol.strip().upper(): spec
            for spec in self.registry.all_specs()
            if spec.exchange.strip().upper() in self._allowed_mics
        }
        execution_profiles = self._paper_config.get("execution_profiles", {})
        exit_profiles = self._paper_config.get("exit_profiles", {})
        if not isinstance(execution_profiles, Mapping) or not isinstance(exit_profiles, Mapping):
            raise RuntimeError("FUTURES_PAPER_EXECUTION_OR_EXIT_PROFILES_INVALID")
        ready_symbols = {
            str(row.get("symbol") or "").strip().upper()
            for row in readiness.get("contracts", [])
            if isinstance(row, Mapping) and row.get("ready") is True
        }
        if not ready_symbols or not ready_symbols.issubset(contracts):
            raise RuntimeError("FUTURES_PAPER_READY_CONTRACT_METADATA_MISSING")

        if automatic:
            readiness = dict(readiness)
            readiness["operator_start_required"] = False
            readiness["start_mode"] = "AUTOMATIC_AFTER_DATA_READY"
        pipeline = FuturesPaperPipeline(store=self.paper_state)
        bridge = FuturesResearchPaperBridge(pipeline)
        execution = FuturesPaperExecutionService(self.paper_state)

        # Recover every pending local order before arming the worker. A missing
        # report/spec is a hard stop; no new simulator run may replace it.
        for order in self.paper_state.list_orders():
            if order.status in self.paper_state.TERMINAL_ORDER_STATUSES:
                continue
            spec = contracts.get(order.symbol.strip().upper())
            if spec is None:
                raise RuntimeError("PAPER_PENDING_ORDER_CONTRACT_MISSING")
            try:
                execution.recover_report(spec=spec, order_id=order.order_id)
            except Exception as exc:
                raise RuntimeError(
                    f"PAPER_PENDING_ORDER_RECOVERY_BLOCKED:{type(exc).__name__}"
                ) from exc
        self._refresh_paper_ledger_audit()
        if not self._paper_ledger_audit.get("consistent", False):
            raise RuntimeError("PAPER_LEDGER_INCONSISTENT_AFTER_RECOVERY")

        paper_runtime = FuturesPaperRuntime(
            research=self.research,
            registry=self.registry,
            bridge=bridge,
            max_book_age_sec=self._max_book_age_sec,
            paper_policy_config=self._paper_config,
            session_calendars=self._session_calendars,
        )
        exit_manager = FuturesPaperExitManager(
            store=self.paper_state,
            research=self.research,
            contracts=contracts,
            paper_policy=policy,
            exit_profiles=exit_profiles,
            session_calendar=FuturesSessionCalendar(self._session_calendars),
            max_book_age_sec=self._max_book_age_sec,
            execution_profiles=execution_profiles,
        )

        for position in self.paper_state.list_positions():
            if position.symbol.strip().upper() not in contracts:
                raise RuntimeError("PAPER_OPEN_POSITION_CONTRACT_MISSING")
            if position.symbol.strip().upper() not in exit_manager.profiles:
                raise RuntimeError("PAPER_OPEN_POSITION_EXIT_PROFILE_MISSING")
            try:
                position_session = self._session_calendar.resolve(
                    position.symbol, datetime.now(timezone.utc)
                )
                policy.fee_for(
                    position.symbol,
                    as_of_date=position_session.get("exchange_date"),
                )
            except FuturesPaperPolicyError as exc:
                raise RuntimeError("PAPER_OPEN_POSITION_FEE_SCHEDULE_MISSING") from exc

        def process_candidate(observation):
            symbol = str(observation.symbol or "").strip().upper()
            spec = contracts.get(symbol)
            profile = execution_profiles.get(symbol)
            if spec is None or not isinstance(profile, Mapping):
                return {"status": "BLOCKED", "reasons": ["PAPER_EXECUTION_PROFILE_MISSING"]}
            now = datetime.now(timezone.utc)
            session = self._session_calendar.resolve(symbol, now)
            exchange_date = session.get("exchange_date")
            fee = policy.fee_for(symbol, as_of_date=exchange_date)
            now_monotonic = time.monotonic()
            books = {}
            for contract_symbol in contracts:
                book = self.research.latest_book(contract_symbol)
                if book is not None:
                    books[contract_symbol] = book
            exit_fees = {}
            for position in self.paper_state.list_positions():
                position_session = self._session_calendar.resolve(position.symbol, now)
                exit_fees[position.symbol] = policy.fee_for(
                    position.symbol,
                    as_of_date=position_session.get("exchange_date"),
                ).exit_per_contract
            exit_fees[symbol] = fee.exit_per_contract
            return paper_runtime.process_observation(
                observation,
                signal_time=getattr(observation, "signal_time", None) or now,
                calendar_now=now,
                quantity=spec.minimum_quantity,
                stop_distance_ticks=profile["stop_distance_ticks"],
                fee_round_trip_per_contract=fee.round_trip_per_contract,
                slippage_ticks_per_side=profile["slippage_ticks_per_side"],
                execution_fee_per_contract=fee.execution_per_contract,
                books=books,
                contracts=contracts,
                exit_fee_per_contract=exit_fees,
                starting_equity=policy.starting_equity,
                session_start=None,
                session_end=None,
                today=None,
                session_open=None,
                now_monotonic=now_monotonic,
                adverse_selection_ticks=profile["adverse_selection_ticks"],
                latency_ms=profile["latency_ms"],
                observed_latency_ms=(
                    getattr(observation, "execution_latency_ms", None)
                    if getattr(observation, "execution_latency_ms", None) is not None
                    else Decimal("0")
                ),
            )

        def manage_open_positions(observation):
            positions = self.paper_state.list_positions()
            positions_by_symbol = {position.symbol: position for position in positions}
            # A fully committed exit can leave no open position while its
            # sidecar outcome is still pending (crash after ledger commit,
            # before outcome persistence). Include those symbols in recovery;
            # otherwise the pending intent is never visited after restart.
            exit_states = exit_manager.states.list_states()
            pending_symbols = set()
            for symbol, state in exit_states.items():
                if not isinstance(state, Mapping):
                    continue
                if "pending_exit" in state and state.get("pending_exit") is not None:
                    if not isinstance(state.get("pending_exit"), Mapping):
                        return {
                            "status": "BLOCKED",
                            "reasons": ["EXIT_RECOVERY_INTENT_INVALID"],
                        }
                    pending_symbols.add(str(symbol).strip().upper())
            managed_symbols = sorted(set(positions_by_symbol) | pending_symbols)
            if not managed_symbols:
                return {"status": "NO_OPEN_POSITION"}
            now = datetime.now(timezone.utc)
            now_monotonic = time.monotonic()
            blocked = []
            for symbol in managed_symbols:
                result = exit_manager.process_symbol(
                    symbol,
                    now=now,
                    now_monotonic=now_monotonic,
                    observation=(
                        observation
                        if str(observation.symbol).strip().upper() == symbol
                        else None
                    ),
                )
                status = str(result.get("status") or "UNKNOWN")
                if status in {
                    "EXIT_FILLED", "EXIT_PARTIAL_OR_PENDING",
                    "EXIT_RECOVERED", "EXIT_RECOVERED_PARTIAL",
                }:
                    return result
                if status not in {"MANAGED", "NO_OPEN_POSITION"}:
                    blocked.append({
                        "symbol": symbol,
                        "reason": str(result.get("reason") or status),
                    })
            if blocked:
                return {"status": "BLOCKED", "reasons": [item["reason"] for item in blocked]}
            self._refresh_paper_ledger_audit()
            return {"status": "MANAGED"}

        manage_open_positions.status = exit_manager.status
        armed = self.paper_control.arm(
            readiness, changed_at=datetime.now(timezone.utc).isoformat()
        )
        try:
            self.paper_worker.start(
                armed=armed.get("armed") is True,
                readiness=readiness,
                processor=process_candidate,
                position_manager=manage_open_positions,
                execution_latency_ms_by_symbol={
                    symbol: profile["latency_ms"]
                    for symbol, profile in execution_profiles.items()
                    if isinstance(profile, Mapping)
                },
                started_at=datetime.now(timezone.utc).isoformat(),
            )
        except Exception:
            self.paper_control.disarm(changed_at=datetime.now(timezone.utc).isoformat())
            raise

        self._paper_runtime = paper_runtime
        self._paper_exit_manager = exit_manager
        self._set_automatic_paper_state(
            "RUNNING",
            "PAPER автоматически запущен." if automatic else "PAPER запущен оператором.",
        )
        self.research_journal.record_paper_event("PAPER_STARTED", {
            "readiness": readiness,
            "automatic_start": bool(automatic),
            "execution_mode": "LOCAL_PAPER_SIMULATOR_ONLY",
            "execution_routed": False,
        })
        return self._paper_status()

    def stop_paper(self, *, automatic_pause: bool = True) -> dict[str, Any]:
        with self._paper_lifecycle_lock:
            if automatic_pause:
                self._paper_auto_paused = True
            self.paper_worker.stop(stopped_at=datetime.now(timezone.utc).isoformat())
            self.paper_control.disarm(changed_at=datetime.now(timezone.utc).isoformat())
            self._paper_runtime = None
            self._paper_exit_manager = None
            if automatic_pause:
                self._set_automatic_paper_state(
                    "PAUSED_BY_OPERATOR",
                    "PAPER остановлен оператором; автоматический перезапуск отключён до рестарта приложения.",
                )
            self.research_journal.record_paper_event("PAPER_STOPPED", {
                "worker": self.paper_worker.status(),
                "execution_routed": False,
            })
            return self._paper_status()


    def pause_paper_entries(self) -> dict[str, Any]:
        """Pause new entries while preserving open-position exit management."""
        with self._paper_lifecycle_lock:
            if self.paper_worker.status().get("running") is not True:
                raise RuntimeError("PAPER_WORKER_NOT_RUNNING")
            paused = self.paper_worker.pause_entries()
            self._paper_auto_paused = True
            self.paper_control.disarm(changed_at=datetime.now(timezone.utc).isoformat())
            self._set_automatic_paper_state(
                "PAUSED_BY_OPERATOR",
                "Новые входы приостановлены; сопровождение открытых позиций продолжает работать.",
                ["PAPER_NEW_ENTRIES_PAUSED_BY_OPERATOR"],
            )
            self.research_journal.record_paper_event("PAPER_ENTRIES_PAUSED", {
                "worker": paused,
                "position_management_active": True,
                "execution_routed": False,
            })
            return self._paper_status()

    def resume_paper_automation(self) -> dict[str, Any]:
        """Resume PAPER only after the same readiness, ledger and warm-up gates pass."""
        with self._paper_lifecycle_lock:
            worker_state = self.paper_worker.status()
            if worker_state.get("running") is True:
                if worker_state.get("entries_enabled") is True:
                    return self._paper_status()
                readiness = self._paper_readiness()
                if (
                    readiness.get("status") != "READY_FOR_EXPLICIT_START"
                    or readiness.get("market_data_ready") is not True
                ):
                    raise RuntimeError("FUTURES_PAPER_READINESS_BLOCKED")
                if self.research is None:
                    raise RuntimeError("FUTURES_PAPER_RESEARCH_NOT_AVAILABLE")
                selected = {
                    str(row.get("symbol") or "").strip().upper()
                    for row in readiness.get("contracts", [])
                    if isinstance(row, Mapping)
                    and row.get("ready") is True
                    and row.get("selected_for_paper") is True
                }
                diagnostics = self.research.diagnostics()
                bar_counts = (
                    diagnostics.get("closed_bar_counts", {})
                    if isinstance(diagnostics, Mapping) else {}
                )
                min_bars = int(getattr(
                    getattr(self.research, "structure_policy", None),
                    "min_bars", 8,
                ))
                warmed = {
                    symbol for symbol in selected
                    if isinstance(bar_counts, Mapping)
                    and int(bar_counts.get(symbol, 0) or 0) >= min_bars
                }
                if len(warmed) < self._automatic_paper_min_strategy_contracts:
                    raise RuntimeError("PAPER_STRATEGY_WARMUP_INCOMPLETE")
                self._refresh_paper_ledger_audit()
                if not self._paper_ledger_audit.get("consistent", False):
                    raise RuntimeError("PAPER_LEDGER_INCONSISTENT_BEFORE_RESUME")
                self.paper_control.arm(
                    readiness,
                    changed_at=datetime.now(timezone.utc).isoformat(),
                )
                try:
                    resumed = self.paper_worker.resume_entries()
                except Exception:
                    self.paper_control.disarm(
                        changed_at=datetime.now(timezone.utc).isoformat()
                    )
                    self._paper_auto_paused = True
                    raise
                self._paper_auto_paused = False
                self.research_journal.record_paper_event("PAPER_ENTRIES_RESUMED", {
                    "worker": resumed,
                    "execution_routed": False,
                })
                self._maybe_auto_start_paper()
                return self._paper_status()

            self._paper_auto_paused = False
            # This path deliberately uses the same market-readiness and strategy
            # warm-up checks as the background loop; it never starts the worker
            # directly or bypasses the existing automatic PAPER checks.
            self._maybe_auto_start_paper()
            return self._paper_status()

    def _paper_portfolio_status(self) -> dict[str, Any]:
        """Expose headline balance/PnL only from fully completed trade cycles."""
        if self.paper_state is None:
            return {
                "currency": "RUB", "starting_balance": None, "balance": None,
                "closed_trade_pnl": "0", "completed_trade_count": 0,
                "open_positions": [], "completed_trades": [],
                "balance_basis": "COMPLETED_TRADES_ONLY",
                "open_pnl_included": False,
            }
        starting_balance = None
        try:
            raw_starting = Decimal(str(self._paper_config.get("starting_equity")))
            if raw_starting.is_finite() and raw_starting > 0:
                starting_balance = raw_starting
        except (ArithmeticError, TypeError, ValueError):
            starting_balance = None
        closed = self.paper_state.completed_trade_totals()
        closed_pnl = closed["realized_pnl"]
        balance = starting_balance + closed_pnl if starting_balance is not None else None
        positions = [
            {
                "symbol": position.symbol, "side": position.side,
                "quantity": position.quantity,
                "average_entry_price": str(position.average_entry_price),
                "margin_reserved": str(position.margin_reserved),
                "updated_at": position.updated_at,
            }
            for position in self.paper_state.list_positions()
        ]
        completed = list(self.paper_state.list_completed_trades(limit=100))
        return {
            "currency": "RUB",
            "starting_balance": str(starting_balance) if starting_balance is not None else None,
            "balance": str(balance) if balance is not None else None,
            "closed_trade_pnl": str(closed_pnl),
            "completed_trade_count": int(closed["count"]),
            "open_positions": positions,
            "completed_trades": completed,
            "balance_basis": "STARTING_BALANCE_PLUS_FULLY_COMPLETED_TRADES",
            "open_pnl_included": False,
        }

    def _paper_status(self) -> dict[str, Any]:
        worker = self.paper_worker.status()
        operator = self.paper_control.status()
        status = "RUNNING" if worker.get("running") else "DISARMED"
        readiness = self._paper_readiness()
        try:
            paper_policy = FuturesPaperRiskConfig.from_mapping(self._paper_config)
        except FuturesPaperPolicyError:
            paper_policy = None
        broker_commission = {
            "mode": (
                "TURNOVER_RATE" if paper_policy is not None
                and paper_policy.broker_commission_rate > 0 else "NOT_CONFIGURED"
            ),
            "rate": (
                str(paper_policy.broker_commission_rate)
                if paper_policy is not None else "0"
            ),
            "currency": "RUB",
            "source": (
                paper_policy.broker_commission_source if paper_policy is not None else ""
            ),
            "verified": bool(
                paper_policy is not None
                and paper_policy.broker_commission_rate > 0
                and paper_policy.broker_commission_verified
            ),
        }
        selected_fee_rows = [
            row for row in readiness.get("contracts", [])
            if isinstance(row, Mapping) and row.get("selected_for_paper") is True
        ]
        exchange_fee_schedules = {
            "configured_symbols": sorted(
                paper_policy.fees if paper_policy is not None else ()
            ),
            "required_symbols": sorted(
                str(row.get("symbol") or "").strip().upper()
                for row in selected_fee_rows if row.get("symbol")
            ),
            "missing_symbols": sorted(
                str(row.get("symbol") or "").strip().upper()
                for row in selected_fee_rows
                if row.get("symbol") and row.get("verified_fees") is not True
            ),
            "schedule_details": [
                {
                    "symbol": str(row.get("symbol") or "").strip().upper(),
                    **dict(row.get("fee_schedule") or {}),
                }
                for row in selected_fee_rows
            ],
            "required_fee_scope": [
                "FINAM_CLIENT_ACTUAL", "MOEX_EXCHANGE_PASSTHROUGH",
            ],
            "moex_fee_source": dict(self._moex_fee_status),
            "moex_tariffs_used_only_as_exchange_component": True,
            "public_moex_ncc_participant_tariffs_accepted_as_client_fees": False,
        }
        readiness["commission_diagnostics"] = {
            "broker_commission": broker_commission,
            "exchange_fee_schedules": exchange_fee_schedules,
            "note": (
                "Finam turnover commission and MOEX exchange per-contract fees "
                "are separate charges. MOEX ISS BUYSELLFEE is used for conservative "
                "taker fills; maker non-addressed fills use zero exchange fee. "
                "SCALPERFEE discount is not applied."
            ),
        }
        return {
            "status": status,
            "armed": bool(operator.get("armed")),
            "worker_started": bool(worker.get("running")),
            "execution_started": bool(worker.get("running")),
            "execution_routed": False,
            "order_submission_enabled": False,
            "execution_mode": "LOCAL_PAPER_SIMULATOR_ONLY",
            "auto_start": dict(self._paper_auto_start_state),
            "portfolio": self._paper_portfolio_status(),
            "operator_control": operator,
            "worker": worker,
            "recent_orders": [
                {
                    "order_id": order.order_id,
                    "symbol": order.symbol,
                    "side": order.side,
                    "quantity": order.quantity,
                    "filled_quantity": order.filled_quantity,
                    "status": order.status,
                    "created_at": order.created_at,
                    "updated_at": order.updated_at,
                }
                for order in (
                    self.paper_state.list_recent_orders(limit=25)
                    if self.paper_state is not None else ()
                )
            ],
            "position_management": (
                self._paper_exit_manager.status()
                if self._paper_exit_manager is not None else None
            ),
            "readiness": readiness,
            "ledger_audit": dict(self._paper_ledger_audit),
            "account_reconciliation": self._last_account_reconciliation,
            "reconciliation_history": (
                list(self.paper_state.reconciliation_history(limit=10))
                if self.paper_state else []
            ),
            "soak_test": self._paper_soak_monitor.status(),
        }

    def _paper_soak_activity(self) -> dict[str, Any]:
        if self.paper_state is None:
            return {}
        totals = self.paper_state.portfolio_totals()
        orders = self.paper_state.list_orders()
        positions = self.paper_state.list_positions()
        worker_counts = self.paper_worker.status().get("counts", {})
        exit_status = (
            self._paper_exit_manager.status()
            if self._paper_exit_manager is not None else {}
        )
        exit_counts = exit_status.get("counts", {}) if isinstance(exit_status, Mapping) else {}
        return {
            "orders_total": len(orders),
            "orders_filled": sum(order.status == "FILLED" for order in orders),
            "orders_partial_or_cancelled": sum(
                order.status in {"CANCELLED", "PARTIAL"} for order in orders
            ),
            "entry_fills": int(worker_counts.get("paper_filled", 0)),
            "exit_fills": int(exit_counts.get("exit_fills", 0)),
            "open_positions": len(positions),
            "realized_pnl": str(totals["realized_pnl"]),
            "fees_total": str(totals["fees_total"]),
            "margin_reserved": str(totals["margin_reserved"]),
            "execution_routed": False,
        }

    @staticmethod
    def _soak_journal_counter(status: Mapping[str, Any], key: str) -> int | None:
        counts = status.get("counts")
        value = counts.get(key, 0) if isinstance(counts, Mapping) else None
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            return None
        return value

    def _paper_soak_journal_failure(self, status: Mapping[str, Any]) -> str | None:
        baseline = self._paper_soak_journal_baseline
        if baseline is None:
            return "SOAK_DIAGNOSTIC_JOURNAL_NOT_STARTED"
        if status.get("running") is not True:
            return "SOAK_DIAGNOSTIC_JOURNAL_NOT_RUNNING"
        for key in ("queue_dropped", "write_errors", "written"):
            current = self._soak_journal_counter(status, key)
            if current is None or current < baseline[key]:
                return f"SOAK_DIAGNOSTIC_JOURNAL_COUNTER_INVALID:{key}"
            if key in {"queue_dropped", "write_errors"} and current > baseline[key]:
                return f"SOAK_DIAGNOSTIC_JOURNAL_{key.upper()}_INCREASED"
        return None

    def _sample_paper_soak(self) -> dict[str, Any]:
        monitor_status = self._paper_soak_monitor.status()
        if monitor_status["status"] != "RUNNING":
            return monitor_status
        now_monotonic = time.monotonic()
        observed_at = datetime.now(timezone.utc)
        if now_monotonic - self._paper_soak_last_audit_monotonic >= 60:
            self._refresh_paper_ledger_audit()
            self._paper_soak_last_audit_monotonic = now_monotonic
        try:
            journal_status = self.research_journal.status()
            journal_failure = self._paper_soak_journal_failure(journal_status)
            if journal_failure:
                return self._paper_soak_monitor.fail(
                    journal_failure, finished_at=observed_at
                )

            market_status = self.market_manager.status() if self.market_manager else {}
            paper_status = self._paper_status()
            readiness = self._paper_readiness()
            paper_activity = self._paper_soak_activity()
            selected_symbols = set(monitor_status.get("symbols") or ())
            readiness_rows = [
                dict(row) for row in readiness.get("contracts", [])
                if isinstance(row, Mapping)
                and str(row.get("symbol") or "").strip().upper() in selected_symbols
            ]
            worker = paper_status.get("worker", {})
            sample_number = int(monitor_status.get("sample_count", 0)) + 1
            sample_payload = {
                "sample_number": sample_number,
                "observed_at": observed_at.isoformat(),
                "run_started_at": monitor_status.get("started_at"),
                "elapsed_sec": monitor_status.get("elapsed_sec", 0.0),
                "symbols": sorted(selected_symbols),
                "contract_readiness": {
                    "status": readiness.get("status"),
                    "market_data_ready": readiness.get("market_data_ready"),
                    "ready_contract_count": readiness.get("ready_contract_count"),
                    "contracts": readiness_rows,
                },
                "market_data": {
                    "status": market_status.get("status"),
                    "connected": market_status.get("connected"),
                    "queue_depth": market_status.get("queue_depth"),
                    "queue_diagnostics": market_status.get("queue_diagnostics", {}),
                    "counts": market_status.get("counts", {}),
                    "symbol_health": {
                        symbol: market_status.get("symbol_health", {}).get(symbol, {})
                        for symbol in sorted(selected_symbols)
                    } if isinstance(market_status.get("symbol_health"), Mapping) else {},
                    "delivery_integrity": market_status.get("delivery_integrity", {}),
                },
                "paper": {
                    "status": paper_status.get("status"),
                    "worker_started": paper_status.get("worker_started"),
                    "execution_routed": paper_status.get("execution_routed"),
                    "worker": {
                        "counts": worker.get("counts", {}),
                        "running": worker.get("running"),
                    } if isinstance(worker, Mapping) else {},
                    "activity": paper_activity,
                },
                "ledger_audit": dict(self._paper_ledger_audit),
                "journal_before_sample": {
                    "queue_depth": journal_status.get("queue_depth"),
                    "counts": journal_status.get("counts", {}),
                    "last_error": journal_status.get("last_error"),
                },
            }
            if not self.research_journal.record_system_metrics(
                "FUTURES_PAPER_SOAK_SAMPLE", sample_payload
            ):
                return self._paper_soak_monitor.fail(
                    "SOAK_DIAGNOSTIC_JOURNAL_ENQUEUE_FAILED", finished_at=observed_at
                )
            journal_after = self.research_journal.status()
            journal_failure = self._paper_soak_journal_failure(journal_after)
            if journal_failure:
                return self._paper_soak_monitor.fail(
                    journal_failure, finished_at=observed_at
                )

            result = self._paper_soak_monitor.observe(
                market_status=market_status,
                paper_status=paper_status,
                ledger_audit=self._paper_ledger_audit,
                contract_readiness=readiness,
                paper_activity=paper_activity,
                now=now_monotonic,
                observed_at=observed_at,
            )
            return result
        except Exception as exc:
            logger.exception("Futures PAPER soak sample failed (%s)", type(exc).__name__)
            return self._paper_soak_monitor.fail(
                f"SOAK_SAMPLE_EXCEPTION:{type(exc).__name__}",
                finished_at=datetime.now(timezone.utc),
            )

    async def _verify_paper_soak_journal(self) -> dict[str, Any]:
        """Drain and verify every accepted soak sample before a run can remain PASSED."""
        baseline = self._paper_soak_journal_baseline
        if baseline is None:
            reason = "SOAK_DIAGNOSTIC_JOURNAL_NOT_STARTED"
            status = self._paper_soak_monitor.status()
            if status["status"] == "PASSED":
                return self._paper_soak_monitor.invalidate_pass(
                    reason, finished_at=datetime.now(timezone.utc)
                )
            return self._paper_soak_monitor.fail(
                reason, finished_at=datetime.now(timezone.utc)
            )
        try:
            await asyncio.wait_for(
                asyncio.to_thread(self.research_journal.queue.join), timeout=10.0
            )
            journal_status = self.research_journal.status()
            reason = self._paper_soak_journal_failure(journal_status)
            written = self._soak_journal_counter(journal_status, "written")
            expected = baseline["written"] + int(
                self._paper_soak_monitor.status().get("sample_count", 0)
            )
            if reason is None and (written is None or written < expected):
                reason = "SOAK_DIAGNOSTIC_JOURNAL_SAMPLES_NOT_DURABLE"
        except asyncio.TimeoutError:
            reason = "SOAK_DIAGNOSTIC_JOURNAL_FLUSH_TIMEOUT"
        except Exception as exc:
            logger.exception("Futures PAPER soak journal verification failed (%s)", type(exc).__name__)
            reason = f"SOAK_DIAGNOSTIC_JOURNAL_VERIFY_ERROR:{type(exc).__name__}"

        if reason:
            current = self._paper_soak_monitor.status()
            if current["status"] == "PASSED":
                return self._paper_soak_monitor.invalidate_pass(
                    reason, finished_at=datetime.now(timezone.utc)
                )
            return self._paper_soak_monitor.fail(
                reason, finished_at=datetime.now(timezone.utc)
            )
        return self._paper_soak_monitor.status()

    async def _run_paper_soak(self) -> None:
        try:
            while self._paper_soak_monitor.status()["status"] == "RUNNING":
                await asyncio.sleep(self._paper_soak_monitor.sample_interval_sec)
                self._sample_paper_soak()
            await self._verify_paper_soak_journal()
        except asyncio.CancelledError:
            raise
        finally:
            if self._paper_soak_task is asyncio.current_task():
                self._paper_soak_task = None

    async def start_paper_soak(self) -> dict[str, Any]:
        if self._closed:
            raise RuntimeError("FUTURES_RUNTIME_CLOSED")
        if not self.paper_worker.status().get("running"):
            raise RuntimeError("PAPER_SOAK_REQUIRES_RUNNING_PAPER_WORKER")
        if self.market_manager is None:
            raise RuntimeError("PAPER_SOAK_MARKET_DATA_NOT_RUNNING")
        market_status = self.market_manager.status()
        if market_status.get("status") != "RUNNING" or market_status.get("connected") is not True:
            raise RuntimeError("PAPER_SOAK_MARKET_DATA_NOT_RUNNING")
        readiness = self._paper_readiness()
        symbols = [
            str(row.get("symbol") or "").strip().upper()
            for row in readiness.get("contracts", [])
            if isinstance(row, Mapping)
            and row.get("ready") is True
            and row.get("selected_for_paper") is True
        ]
        if len(symbols) < self._paper_soak_monitor.min_contracts:
            raise RuntimeError("PAPER_SOAK_MINIMUM_CONTRACTS_NOT_MET")
        self._refresh_paper_ledger_audit()
        if not self._paper_ledger_audit.get("consistent", False):
            raise RuntimeError("PAPER_SOAK_LEDGER_INCONSISTENT")
        journal_status = self.research_journal.status()
        if journal_status.get("running") is not True:
            raise RuntimeError("PAPER_SOAK_DIAGNOSTIC_JOURNAL_NOT_RUNNING")
        journal_counts = journal_status.get("counts", {})
        journal_baseline = {}
        for key in ("queue_dropped", "write_errors", "written"):
            value = journal_counts.get(key, 0) if isinstance(journal_counts, Mapping) else None
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise RuntimeError("PAPER_SOAK_DIAGNOSTIC_JOURNAL_COUNTERS_INVALID")
            if key in {"queue_dropped", "write_errors"} and value:
                raise RuntimeError("PAPER_SOAK_DIAGNOSTIC_JOURNAL_DEGRADED")
            journal_baseline[key] = value
        self._paper_soak_journal_baseline = journal_baseline
        self._paper_soak_monitor.start(
            symbols=symbols,
            now=time.monotonic(),
            started_at=datetime.now(timezone.utc),
        )
        self._paper_soak_last_audit_monotonic = time.monotonic()
        self._sample_paper_soak()
        if self._paper_soak_monitor.status()["status"] == "RUNNING":
            self._paper_soak_task = asyncio.create_task(self._run_paper_soak())
        else:
            await self._verify_paper_soak_journal()
        return self._paper_soak_monitor.status()

    async def stop_paper_soak(self) -> dict[str, Any]:
        task = self._paper_soak_task
        result = self._paper_soak_monitor.stop(finished_at=datetime.now(timezone.utc))
        if task is not None and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        self._paper_soak_task = None
        return await self._verify_paper_soak_journal()

    def _paper_readiness(self) -> dict[str, Any]:
        rows = []
        now = time.monotonic()
        calendar_now = datetime.now(timezone.utc)
        for spec in self.registry.all_specs():
            root = spec.symbol.split("@", 1)[0].upper()
            unit_spec = self.units.get(root)
            exact_mapping = (
                isinstance(unit_spec, Mapping)
                and str(unit_spec.get("finam_symbol") or "").strip().upper() == spec.symbol.upper()
            )
            book = self.research.latest_book(spec.symbol) if self.research and exact_mapping else None
            session = self._session_calendar.resolve(spec.symbol, calendar_now)
            exchange_date = None
            if session.get("exchange_date"):
                try:
                    exchange_date = date.fromisoformat(str(session["exchange_date"]))
                except ValueError:
                    session = {
                        **session, "status": "UNKNOWN",
                        "reason": "SESSION_EXCHANGE_DATE_INVALID",
                    }
            contract = self.registry.readiness_with_book(
                spec.symbol, book, now_monotonic=now,
                max_book_age_sec=self._max_book_age_sec,
                today=exchange_date,
            )
            row_reasons = list(contract.reasons)
            if session.get("status") == "UNKNOWN":
                row_reasons.append(str(session.get("reason") or "SESSION_CALENDAR_UNKNOWN"))
            book_units_verified = bool(
                exact_mapping
                and unit_spec.get("book_unit_status") == "VERIFIED"
                and unit_spec.get("quantity_unit") == "CONTRACTS"
                and is_verified_order_flow_unit_evidence(
                    unit_spec.get("book_lot_size_evidence")
                )
            )
            trade_units_verified = bool(
                exact_mapping
                and unit_spec.get("trade_unit_status") == "VERIFIED"
                and unit_spec.get("trade_quantity_unit") == "CONTRACTS"
                and is_verified_order_flow_unit_evidence(
                    unit_spec.get("trade_size_multiplier_evidence")
                )
            )
            if not exact_mapping:
                row_reasons.append("FINAM_ORDER_FLOW_UNIT_PROFILE_MISSING_OR_MISMATCHED")
            if not book_units_verified:
                row_reasons.append("FINAM_BOOK_QUANTITY_UNITS_UNVERIFIED")
            if not trade_units_verified:
                row_reasons.append("FINAM_TRADE_QUANTITY_UNVERIFIED")
            unit_profile = unit_spec if exact_mapping and isinstance(unit_spec, Mapping) else {}
            rows.append({
                "symbol": spec.symbol,
                "paper_selected": exact_mapping,
                "paper_readiness": contract.ready and session.get("status") != "UNKNOWN",
                "price_cost_verified": bool(
                    spec.has_verified_price_cost and spec.price_cost is not None and spec.price_cost > 0
                ),
                "market_data_units": {
                    "profile_present": exact_mapping,
                    "mapping_status": unit_profile.get("unit_mapping_status", "MISSING"),
                    "book_status": unit_profile.get("book_unit_status", "UNKNOWN"),
                    "trade_status": unit_profile.get("trade_unit_status", "UNKNOWN"),
                    "quantity_unit": unit_profile.get("quantity_unit"),
                    "trade_quantity_unit": unit_profile.get("trade_quantity_unit"),
                    "market_data_source_unit": unit_profile.get("market_data_source_unit"),
                    "book_multiplier": unit_profile.get("book_lot_size"),
                    "trade_multiplier": unit_profile.get("trade_size_multiplier"),
                    "book_evidence": unit_profile.get("book_lot_size_evidence"),
                    "trade_evidence": unit_profile.get("trade_size_multiplier_evidence"),
                    "evidence_source": unit_profile.get("unit_evidence_source") or unit_profile.get("source"),
                    "exchange_lot_size": (
                        str(spec.exchange_lot_size) if spec.exchange_lot_size is not None else None
                    ),
                    "exchange_lot_size_source": spec.exchange_lot_size_source,
                    "account_trade_lot_size": spec.quantity_step,
                    "account_trade_lot_size_source": spec.quantity_step_source,
                    "contract_size": str(spec.contract_size) if spec.contract_size is not None else None,
                    "contract_size_source": spec.contract_size_source,
                    "exchange_lot_size_used_as_market_data_multiplier": False,
                },
                "book_units_verified": book_units_verified,
                "trade_units_verified": trade_units_verified,
                "provisional_market_data_units": not (book_units_verified and trade_units_verified),
                "readiness_reasons": list(dict.fromkeys(row_reasons)),
                "exchange_date": exchange_date.isoformat() if exchange_date else None,
                "session_status": session.get("status"),
                "session_reason": session.get("reason"),
                "session_next_open_at": session.get("next_open_at"),
            })
        market_status = self.market_manager.status() if self.market_manager else {}
        symbol_health_available = isinstance(market_status.get("symbol_health"), Mapping)
        symbol_health = market_status.get("symbol_health") or {}
        market_reasons: list[str] = []
        if self.market_manager is None:
            market_reasons = ["MARKET_DATA_NOT_STARTED"]
        elif not market_status.get("connected"):
            market_reasons = ["MARKET_DATA_DISCONNECTED"]
        elif symbol_health_available:
            if market_status.get("queue_depth", 0) > self._max_queue_depth_for_ready:
                market_reasons = ["MARKET_DATA_QUEUE_BACKLOG"]
        else:
            # Backward-compatible fallback for injected managers and older
            # adapters that expose aggregate feed health only.
            market_reasons = list(market_status.get("readiness_reasons") or [])
            if "ready_for_paper" not in market_status and not market_reasons:
                market_reasons = ["MARKET_DATA_HEALTH_UNAVAILABLE"]
        selected_rows = [row for row in rows if row.get("paper_selected") is True]
        for row in rows:
            exact_symbol = str(row["symbol"]).strip().upper()
            health = symbol_health.get(exact_symbol) if symbol_health_available else None
            reasons = list(row["readiness_reasons"])
            if row.get("paper_selected") is not True:
                reasons.append("CONTRACT_NOT_SELECTED_FOR_PAPER")
                row["readiness_reasons"] = list(dict.fromkeys(reasons))
                row["paper_readiness"] = False
                row["market_data"] = health or {}
                continue
            if symbol_health_available:
                if health is None:
                    reasons.append("CONTRACT_MARKET_DATA_NOT_SUBSCRIBED")
                else:
                    reasons.extend(health.get("readiness_reasons") or [])
            reasons.extend(market_reasons)
            row["readiness_reasons"] = list(dict.fromkeys(reasons))
            row["paper_readiness"] = bool(row["paper_readiness"]) and not row["readiness_reasons"]
            row["market_data"] = health or {}
        readiness = build_futures_paper_readiness(
            self._paper_config, rows, self._session_calendars
        )
        selected_symbols = {
            str(row.get("symbol") or "").strip().upper()
            for row in selected_rows
        }
        for contract_row in readiness.get("contracts", []):
            contract_row["selected_for_paper"] = (
                str(contract_row.get("symbol") or "").strip().upper() in selected_symbols
            )

        # Aggregate feed health independently from the full PAPER contract
        # gate. This keeps the diagnostic meaningful even when PAPER policy
        # is disabled, while a stale secondary symbol cannot veto a healthy one.
        # Full contract readiness (fees, units, session, execution and exits)
        # remains enforced by build_futures_paper_readiness and auto-start.
        if symbol_health_available:
            feed_ready_symbols = {
                symbol for symbol in selected_symbols
                if bool(symbol_health.get(symbol, {}).get("ready_for_paper"))
            }
            market_ready = bool(feed_ready_symbols) and not market_reasons
        else:
            feed_ready_symbols = (
                selected_symbols if market_status.get("ready_for_paper") else set()
            )
            market_ready = bool(feed_ready_symbols) and not market_reasons

        # If at least one selected feed is healthy, only its feed diagnostics
        # contribute to the aggregate. Other contracts retain their own
        # per-symbol blockers and cannot veto the healthy contract.
        diagnostic_symbols = feed_ready_symbols if feed_ready_symbols else selected_symbols
        readiness["market_data_ready"] = market_ready
        readiness["market_data_reasons"] = list(dict.fromkeys(
            market_reasons + [
                reason for row in rows
                if str(row.get("symbol") or "").strip().upper() in diagnostic_symbols
                for reason in row["readiness_reasons"]
                if reason in {
                    "ORDER_BOOK_NOT_FRESH", "TRADES_NOT_FRESH",
                    "CONTRACT_MARKET_DATA_NOT_SUBSCRIBED",
                    "MARKET_DATA_DISCONNECTED", "MARKET_DATA_QUEUE_BACKLOG",
                    "MARKET_DATA_NOT_STARTED", "MARKET_DATA_HEALTH_UNAVAILABLE",
                }
            ]
        ))
        if not market_ready and "MARKET_DATA_NOT_READY" not in readiness["reasons"]:
            readiness["reasons"].append("MARKET_DATA_NOT_READY")
        if not self._paper_ledger_audit.get("consistent", False):
            ledger_reason = "PAPER_LEDGER_INCONSISTENT"
            if ledger_reason not in readiness["reasons"]:
                readiness["reasons"].append(ledger_reason)
            for contract in readiness.get("contracts", []):
                contract["ready"] = False
                if ledger_reason not in contract["reasons"]:
                    contract["reasons"].append(ledger_reason)
                contract["reason_details"] = build_readiness_reason_details(
                    contract["reasons"]
                )
            readiness["ready_contract_count"] = 0
            if readiness.get("enabled"):
                readiness["status"] = "BLOCKED"
        return readiness

    def _record_system_metrics(self) -> None:
        now = time.monotonic()
        if now - self._last_system_metrics_monotonic < self._system_metrics_interval_sec:
            return
        self._last_system_metrics_monotonic = now
        market = self.market_manager.status() if self.market_manager else {}
        market_counts = market.get("counts", {}) if isinstance(market, Mapping) else {}
        worker = self.paper_worker.status()
        journal = self.research_journal.status()
        journal_counts = journal.get("counts", {}) if isinstance(journal, Mapping) else {}
        try:
            readiness = self._paper_readiness()
            readiness_summary = {
                "status": readiness.get("status"),
                "enabled": readiness.get("enabled"),
                "ready_contract_count": readiness.get("ready_contract_count", 0),
                "total_contract_count": readiness.get("contract_count", 0),
                "reasons": list(readiness.get("reasons") or [])[:30],
                "market_data_ready": readiness.get("market_data_ready"),
                "market_data_reasons": list(
                    readiness.get("market_data_reasons") or []
                )[:30],
                "selected_contracts": [
                    {
                        "symbol": row.get("symbol"),
                        "ready": row.get("ready"),
                        "reasons": list(row.get("reasons") or [])[:20],
                    }
                    for row in readiness.get("contracts", [])
                    if isinstance(row, Mapping)
                    and row.get("selected_for_paper") is True
                ][:20],
            }
        except Exception as exc:
            readiness_summary = {
                "status": "READINESS_ERROR",
                "reasons": [type(exc).__name__],
                "market_data_ready": False,
            }
        auto_start_state = self._paper_auto_start_state
        automatic_data_state = self._automatic_data_state
        resources = self.resource_monitor.snapshot()
        resource_process = resources.get("process", {}) if isinstance(resources, Mapping) else {}
        resource_system = resources.get("system", {}) if isinstance(resources, Mapping) else {}
        resource_logger = logger.info if resources.get("available") else logger.warning
        resource_logger(
            "[FUTURES RESOURCES] status=%s available=%s errors=%s "
            "process_cpu_pct=%s process_rss_bytes=%s host_cpu_pct=%s "
            "host_memory_available_bytes=%s disk_free_bytes=%s.",
            resources.get("status", "UNKNOWN"),
            bool(resources.get("available")),
            resources.get("errors", []),
            resource_process.get("cpu_percent"),
            resource_process.get("memory_rss_bytes"),
            resource_system.get("cpu_percent"),
            resource_system.get("memory_available_bytes"),
            resource_system.get("disk_free_bytes"),
        )
        self.research_journal.record_system_metrics("FUTURES_RUNTIME", {
            "process_id": __import__("os").getpid(),
            "thread_count": threading.active_count(),
            "market": {
                "status": market.get("status"),
                "connected": bool(market.get("connected")),
                "queue_depth": market.get("queue_depth", 0),
                "counts": dict(market_counts),
                "queue_diagnostics": dict(market.get("queue_diagnostics", {}) or {}),
                "delivery_integrity": dict(market.get("delivery_integrity", {}) or {}),
                "feed_health": dict(market.get("feed_health", {}) or {}),
            },
            "feed_validation": dict(self._feed_validation),
            "research_pipeline": self._research_pipeline_status(),
            "automatic_data": {
                "status": automatic_data_state.get("status"),
                "last_error": automatic_data_state.get("last_error"),
                "last_catalog_refresh_at": automatic_data_state.get(
                    "last_catalog_refresh_at"
                ),
                "session_profiles_loaded": automatic_data_state.get(
                    "session_profiles_loaded", 0
                ),
                "session_profiles_blocked": automatic_data_state.get(
                    "session_profiles_blocked", 0
                ),
            },
            "paper_auto_start": {
                "enabled": auto_start_state.get("enabled"),
                "status": auto_start_state.get("status"),
                "reasons": list(auto_start_state.get("reasons") or [])[:30],
                "updated_at": auto_start_state.get("updated_at"),
            },
            "paper_readiness": readiness_summary,
            "paper": {
                "running": bool(worker.get("running")),
                "counts": dict(worker.get("counts", {})),
                "execution_routed": False,
            },
            "ledger": {
                "available": bool(self._paper_ledger_audit.get("available")),
                "consistent": bool(self._paper_ledger_audit.get("consistent")),
                "issue_count": len(self._paper_ledger_audit.get("issues", [])),
            },
            "journal": {
                "running": bool(journal.get("running")),
                "queue_depth": journal.get("queue_depth", 0),
                "written": journal_counts.get("written", 0),
                "queue_dropped": journal_counts.get("queue_dropped", 0),
                "write_errors": journal_counts.get("write_errors", 0),
                "last_error": journal.get("last_error"),
            },
            "resources": resources,
        })

    def status(self) -> dict[str, Any]:
        market_status = self.market_manager.status() if self.market_manager else {
            "status": "NOT_STARTED", "symbols": [], "counts": {}, "queue_depth": 0,
            "subscription_types": ["ORDER_BOOK", "INSTRUMENT_TRADES"],
        }
        automatic_task = self._automatic_data_task
        automatic_task_state = (
            "NOT_STARTED" if automatic_task is None
            else "RUNNING" if not automatic_task.done()
            else "CANCELLED" if automatic_task.cancelled()
            else "STOPPED"
        )
        automatic_task_error = None
        if (
            automatic_task is not None
            and automatic_task.done()
            and not automatic_task.cancelled()
        ):
            try:
                task_exception = automatic_task.exception()
            except Exception as exc:
                automatic_task_error = type(exc).__name__
            else:
                automatic_task_error = (
                    type(task_exception).__name__ if task_exception is not None else None
                )
        volume_observations = self.volume_diagnostics.diagnostics()
        contract_specs = {
            spec.symbol.upper(): spec for spec in self.registry.all_specs()
        }
        for volume_row in volume_observations.get("reconciliation", ()):
            if not isinstance(volume_row, dict):
                continue
            symbol = str(volume_row.get("symbol") or "").strip().upper()
            contract_spec = contract_specs.get(symbol)
            root = symbol.split("@", 1)[0] if symbol.count("@") == 1 else ""
            unit_spec = self.units.get(root, {}) if root else {}
            exact_unit_profile = (
                isinstance(unit_spec, Mapping)
                and str(unit_spec.get("finam_symbol") or "").strip().upper() == symbol
            )
            book_verified = bool(
                exact_unit_profile
                and unit_spec.get("book_unit_status") == "VERIFIED"
                and unit_spec.get("quantity_unit") == "CONTRACTS"
            )
            trade_verified = bool(
                exact_unit_profile
                and unit_spec.get("trade_unit_status") == "VERIFIED"
                and unit_spec.get("trade_quantity_unit") == "CONTRACTS"
            )
            profile_verified = book_verified and trade_verified
            volume_row["contract_metadata"] = {
                "exchange_lot_size": (
                    str(contract_spec.exchange_lot_size)
                    if contract_spec is not None and contract_spec.exchange_lot_size is not None
                    else None
                ),
                "exchange_lot_size_source": (
                    contract_spec.exchange_lot_size_source if contract_spec is not None else "unknown"
                ),
                "account_trade_lot_size": (
                    contract_spec.quantity_step if contract_spec is not None else None
                ),
                "account_trade_lot_size_source": (
                    contract_spec.quantity_step_source if contract_spec is not None else "unknown"
                ),
                "contract_size": (
                    str(contract_spec.contract_size)
                    if contract_spec is not None and contract_spec.contract_size is not None
                    else None
                ),
                "contract_size_source": (
                    contract_spec.contract_size_source if contract_spec is not None else "unknown"
                ),
                "market_data_quantity_unit_status": (
                    "VERIFIED" if profile_verified
                    else "PARTIAL" if book_verified or trade_verified
                    else "UNVERIFIED"
                ),
                "market_data_source_unit": (
                    unit_spec.get("market_data_source_unit")
                    if exact_unit_profile else None
                ),
                "unit_evidence_source": (
                    (unit_spec.get("unit_evidence_source") or unit_spec.get("source"))
                    if exact_unit_profile else None
                ),
                "book_unit_evidence": (
                    unit_spec.get("book_lot_size_evidence")
                    if exact_unit_profile else None
                ),
                "trade_unit_evidence": (
                    unit_spec.get("trade_size_multiplier_evidence")
                    if exact_unit_profile else None
                ),
                "book_size_multiplier_to_contracts": (
                    str(unit_spec.get("book_lot_size"))
                    if book_verified else None
                ),
                "trade_size_multiplier_to_contracts": (
                    str(unit_spec.get("trade_size_multiplier"))
                    if trade_verified else None
                ),
                "lot_to_contract_multiplier": (
                    1 if profile_verified
                    and unit_spec.get("book_lot_size") == 1
                    and unit_spec.get("trade_size_multiplier") == 1
                    else None
                ),
                "contract_size_usable_as_market_data_multiplier": False,
                "metadata_proves_market_data_units": False,
                "paper_unit_gate_passed": profile_verified,
                "paper_eligible": False,
            }
        volume_observations["unit_semantics"] = {
            "status": "DOCUMENTED_RTSX_FUTURES_LOT_UNITS",
            "order_book_size_fields": ["buy_size", "sell_size"],
            "instrument_trade_size_field": "Trade.size",
            "market_data_source_unit": "LOTS",
            "lot_to_contract_multiplier": 1,
            "market_data_fields_share_the_same_unit": True,
            "field_semantics_source": (
                "FINAM_TRADE_API_OFFICIAL_DOCUMENTATION_AND_RTSX_FUTURES_REFERENCE_IMPLEMENTATIONS"
            ),
            "protobuf_field_comments_explicitly_state_units": False,
            "equity_or_non_rtsx_conversion_inferred": False,
            "exchange_lot_metadata_proves_market_data_units": False,
            "contract_size_usable_as_market_data_multiplier": False,
            "automatic_unit_inference": False,
            "verified_profile_count": sum(
                1 for value in self.units.values()
                if isinstance(value, Mapping)
                and value.get("unit_mapping_status") == "VERIFIED"
            ),
            "paper_eligible": False,
            "remaining_paper_gates_are_independent": True,
        }
        # The diagnostic recorder keeps raw observations; normalized live feeds
        # enter Research only through the validated per-contract unit profiles.
        volume_observations["feeds_into_research_or_paper"] = False
        return {
            "application": "FUTURES_ONLY",
            "session": {
                "started_at": self._runtime_started_at.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
                "duration_seconds": round(max(0.0, time.monotonic() - self._runtime_started_monotonic), 3),
            },
            "resource_usage": self.resource_monitor.snapshot(),
            "finam": {
                "status": self._connection_status,
                "jwt_available": self._connected,
                "error": self._connection_error,
                "schedule_auth": (
                    dict(getattr(self.broker, "_asset_schedule_auth_metrics", {}))
                    if self.broker is not None
                    and isinstance(
                        getattr(self.broker, "_asset_schedule_auth_metrics", {}), Mapping
                    ) else {}
                ),
                "order_book_stream": {
                    "invalidation_count": getattr(
                        self.broker, "_order_book_stream_invalidation_count", 0
                    ) if self.broker is not None else 0,
                    "resync_count": getattr(
                        self.broker, "_order_book_stream_resync_count", 0
                    ) if self.broker is not None else 0,
                    "last_resync": getattr(
                        self.broker, "_order_book_stream_resync_last", None
                    ) if self.broker is not None else None,
                    "last_invalidation": getattr(
                        self.broker, "_order_book_stream_invalidation_last", None
                    ) if self.broker is not None else None,
                    "snapshot_required": sorted(getattr(
                        self.broker, "_order_book_snapshot_required", set()
                    )) if self.broker is not None else [],
                },
            },
            "contracts": self._contract_summary(),
            "contract_discovery_progress": (
                dict(getattr(self.broker, "_futures_contract_discovery_diagnostics", {}))
                if self.broker is not None and isinstance(
                    getattr(self.broker, "_futures_contract_discovery_diagnostics", {}), Mapping
                ) else {}
            ),
            "research": {
                "enabled": self.research is not None,
                "pipeline": self._research_pipeline_status(),
                "configured_symbols": sorted(self.units),
                "unit_mapping": {
                    "valid_symbols": sorted(self.units),
                    "provisional_symbols": sorted(self._provisional_unit_symbols),
                    "profiles": [
                        {
                            "symbol": str(unit_spec.get("finam_symbol") or ""),
                            "book_quantity_unit": unit_spec.get("quantity_unit", "UNKNOWN"),
                            "book_status": unit_spec.get("book_unit_status", "UNKNOWN"),
                            "book_evidence": unit_spec.get("book_lot_size_evidence", ""),
                            "trade_quantity_unit": unit_spec.get("trade_quantity_unit", "UNKNOWN"),
                            "trade_status": unit_spec.get("trade_unit_status", "UNKNOWN"),
                            "trade_evidence": unit_spec.get("trade_size_multiplier_evidence", ""),
                            "research_mode": (
                                "RELATIVE_ONLY"
                                if unit_spec.get("unit_mapping_status") != "VERIFIED"
                                else "VERIFIED_QUANTITIES"
                            ),
                            "paper_eligible": unit_spec.get("unit_mapping_status") == "VERIFIED",
                        }
                        for unit_spec in self.units.values()
                        if isinstance(unit_spec, Mapping)
                    ],
                    "invalid": list(self._invalid_unit_mappings),
                    "trade_size_unconfigured": sorted(
                        root for root, spec in self.units.items()
                        if spec.get("trade_size_multiplier") is None
                    ),
                },
                "diagnostics": self.research.diagnostics() if self.research else {},
                "candidate_diagnostics": self.diagnostics.diagnostics(),
                "feed_validation": dict(self._feed_validation),
                "exchange_time_validation": {
                    **self._exchange_time_validation,
                    "max_exchange_book_age_sec": self._max_exchange_book_age_sec,
                    "max_exchange_trade_age_sec": self._max_exchange_trade_age_sec,
                    "max_exchange_future_skew_sec": self._max_exchange_future_skew_sec,
                },
                "raw_volume_observations": volume_observations,
            },
            "paper": self._paper_status(),
            "market_data": market_status,
            "diagnostic_journal": self.research_journal.status(),
            "operational_logs": futures_log_status(),
            "automation": {
                **self._automatic_data_state,
                "task_state": automatic_task_state,
                "task_error": automatic_task_error,
                "selected_market_symbols": list(sorted(
                    set(self.subscription_symbols())
                    | set(self.diagnostic_subscription_symbols())
                )),
            },
        }

    async def close(self) -> None:
        # Coalesce concurrent shutdown requests. A failed feed stop remains
        # retryable; cleanup of broker credentials and diagnostics is unconditional.
        async with self._close_lock:
            if self._close_complete:
                return
            self._closed = True
            automatic_task = self._automatic_data_task
            if automatic_task is not None and not automatic_task.done():
                automatic_task.cancel()
                try:
                    await automatic_task
                except asyncio.CancelledError:
                    pass
            self._automatic_data_task = None
            if self._paper_soak_monitor.status()["status"] == "RUNNING":
                self._paper_soak_monitor.fail(
                    "SOAK_RUNTIME_SHUTDOWN", finished_at=datetime.now(timezone.utc)
                )
            soak_task = self._paper_soak_task
            if soak_task is not None and not soak_task.done():
                soak_task.cancel()
                try:
                    await soak_task
                except asyncio.CancelledError:
                    pass
            self._paper_soak_task = None
            self.stop_paper(automatic_pause=False)
            try:
                await self.stop_market_data()
            finally:
                self._connected = False
                self.broker = None
                self.volume_diagnostics.close()
                self.research_journal.record_runtime_event(
                    "INFO", "RUNTIME_SHUTDOWN", {"market_data_stopped": True}
                )
                self.research_journal.close(timeout_sec=15.0)
            self._close_complete = True
