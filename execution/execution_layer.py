from __future__ import annotations

import logging
import os
import inspect
from collections import deque
from collections.abc import Iterable, Mapping
from typing import Any, Protocol, TypedDict, cast
import math
import time
import numpy as np
from datetime import datetime, timezone, timedelta, time as datetime_time
from db_manager import DBManager
import asyncio
from uuid import uuid4

# Единый справочник лотности хранится в config.py.
from config import (
    ASSET_METADATA, FINAM_TRADE_LOT_SIZES, LOT_SIZES, Settings, PAPER_TRADING,
    resolve_paper_book_size_unit,
)
from strategy.signal_guard import validate_spread_to_atr
from strategy.market_context import validate_entry_economics
from strategy.paper_performance import (
    PAPER_CLOSED_TRADES_STORAGE_KEY,
    PAPER_CLOSED_TRADES_STORAGE_LIMIT,
    paper_performance_tracker,
)
from strategy.paper_entry_diagnostics import build_entry_execution_diagnostics
from strategy.paper_exit_diagnostics import build_exit_execution_diagnostics
from strategy.paper_exit_signals import evaluate_paper_exit_signal
from strategy.paper_mfe import build_paper_mfe_reconciliation
from strategy.paper_exit_adaptation import calculate_adaptive_trailing_gap
from strategy.paper_position_reconciliation import audit_open_paper_position

logger = logging.getLogger("Piluitus.ExecutionLayer")


class BrokerClientProtocol(Protocol):
    async def place_order(
        self, ticker: str, lots: int, side: str, price: float, client_id: str
    ) -> object: ...

    async def get_asset_schedule(self, ticker: str) -> dict[str, Any] | None: ...


class MinuteBarPatternProtocol(Protocol):
    def get_atr_snapshot(self, ticker: str, period: int = 14) -> dict[str, float]: ...


class ScreenerProtocol(Protocol):
    history: dict[str, dict[str, Any]]
    quotes: dict[str, dict[str, Any]]

    @property
    def minute_bar_patterns(self) -> MinuteBarPatternProtocol: ...


class BBOExitQuote(TypedDict):
    bid: float
    ask: float
    bid_size: float | None
    ask_size: float | None
    bid_levels: list[list[float]]
    ask_levels: list[list[float]]
    bid_age_sec: float
    ask_age_sec: float
    age_sec: float
    executable_price: float
    executable_side: str
    spread_pct: float
    max_age_sec: float
    order_book_valid: bool
    order_book_age_sec: float


TradeRecord = dict[str, Any]
_MOSCOW_TZ = timezone(timedelta(hours=3), name="MSK")


def _timestamp_age_seconds(value: object, *, now: datetime | None = None) -> float | None:
    """Age of a persisted ISO timestamp; safe across process/monotonic resets."""
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        stamp = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        if stamp.tzinfo is None:
            stamp = stamp.astimezone()
        current = now or datetime.now().astimezone()
        if current.tzinfo is None:
            current = current.astimezone()
        age = (current - stamp.astimezone(current.tzinfo)).total_seconds()
        return max(0.0, age) if math.isfinite(age) else None
    except (TypeError, ValueError, OverflowError, OSError):
        return None


PAPER_EXIT_TERMINAL_REASONS = frozenset({"STOP_LOSS", "TAKE_PROFIT", "SIGNAL_REVERSAL"})


def _parse_schedule_datetime(value: object, session_date) -> datetime | None:
    """Parse Finam REST Timestamp, ISO datetime or local HH:MM[:SS] safely."""
    parsed: datetime | None = None
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, Mapping):
        seconds_raw = value.get("seconds")
        nanos_raw = value.get("nanos", 0)
        if seconds_raw is not None:
            try:
                seconds = float(seconds_raw) + float(nanos_raw or 0.0) / 1_000_000_000.0
                if math.isfinite(seconds):
                    parsed = datetime.fromtimestamp(seconds, tz=timezone.utc)
            except (TypeError, ValueError, OverflowError, OSError):
                parsed = None
        if parsed is None and value.get("value") is not None:
            return _parse_schedule_datetime(value.get("value"), session_date)
    elif isinstance(value, (int, float)) and not isinstance(value, bool):
        try:
            seconds = float(value)
            if seconds >= 1e18:
                seconds /= 1_000_000_000.0
            elif seconds >= 1e15:
                seconds /= 1_000_000.0
            elif seconds >= 1e12:
                seconds /= 1_000.0
            if math.isfinite(seconds):
                parsed = datetime.fromtimestamp(seconds, tz=timezone.utc)
        except (TypeError, ValueError, OverflowError, OSError):
            parsed = None
    elif isinstance(value, str):
        raw = value.strip()
        if not raw:
            return None
        try:
            numeric = float(raw)
        except ValueError:
            numeric = math.nan
        if math.isfinite(numeric):
            return _parse_schedule_datetime(numeric, session_date)
        try:
            parsed = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError:
            try:
                clock = datetime_time.fromisoformat(raw)
                parsed = datetime.combine(session_date, clock)
            except ValueError:
                return None
    if parsed is None:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=_MOSCOW_TZ)
    try:
        return parsed.astimezone(_MOSCOW_TZ)
    except (ValueError, OverflowError):
        return None


def _finite_or_default(value: object, default: float = 0.0) -> float:
    """Convert only known scalar input types; reject arbitrary objects safely."""
    if not isinstance(value, (int, float, str)):
        return default
    try:
        number = float(value)
        return number if math.isfinite(number) else default
    except (TypeError, ValueError, OverflowError):
        return default


def _quote_side_freshness_seen(quote: Mapping[str, Any], side: str) -> float:
    """Return local ingress freshness while preserving explicit invalidation.

    Current screener records always carry the source-received timestamp. A
    present zero means that source was explicitly invalidated and must not
    fall back to an older event/level timestamp. Older dictionaries without
    that field retain the confirmed/legacy fallback.
    """
    normalized = str(side or "").strip().upper()
    if normalized not in {"BID", "ASK"}:
        return 0.0
    prefix = normalized.lower()
    source_key = f"last_{prefix}_source_received_seen"
    if source_key in quote:
        return _finite_or_default(quote.get(source_key), 0.0)
    confirmed = _finite_or_default(quote.get(f"last_{prefix}_confirmed_seen"), 0.0)
    if confirmed > 0.0:
        return confirmed
    return _finite_or_default(quote.get(f"last_{prefix}_seen"), 0.0)


def _decision_attribution_fields(ai_analysis: object) -> dict[str, object]:
    """Return bounded, typed decision identifiers to persist with an opened trade."""
    if not isinstance(ai_analysis, Mapping):
        return {
            "shadow_candidate_id": None,
            "llm_verdict_id": None,
            "llm_model_decision": "UNKNOWN",
            "llm_final_decision": "UNKNOWN",
            "llm_confidence_pct": None,
            "llm_final_confidence_pct": None,
            "llm_signal_status": "UNKNOWN",
            "llm_reason_code": "UNKNOWN",
            "llm_local_guard": None,
            "candidate_direction": "UNKNOWN",
            "llm_shadow_linked": False,
            "pre_llm_features": {},
            "post_llm_features": {},
            "post_llm_evidence_validation": "UNKNOWN",
            "post_llm_evidence_reason": None,
            "post_llm_refresh": {},
        }

    def bounded_text(key: str, default: str | None = None, limit: int = 160) -> str | None:
        raw = ai_analysis.get(key)
        if raw is None:
            return default
        value = str(raw).strip()
        return value[:limit] if value else default

    def bounded_snapshot(key: str, max_items: int = 96) -> dict[str, object]:
        raw = ai_analysis.get(key)
        if not isinstance(raw, Mapping):
            return {}
        snapshot: dict[str, object] = {}
        for raw_name, raw_value in list(raw.items())[:max_items]:
            name = str(raw_name).strip()[:48]
            if not name:
                continue
            if isinstance(raw_value, bool):
                snapshot[name] = raw_value
            elif isinstance(raw_value, str):
                snapshot[name] = raw_value[:160]
            elif isinstance(raw_value, (int, float)):
                number = _finite_or_default(raw_value, math.nan)
                if math.isfinite(number):
                    snapshot[name] = round(number, 8)
        return snapshot

    confidence_raw = ai_analysis.get("llm_confidence_pct")
    confidence = _finite_or_default(confidence_raw, math.nan)
    if not math.isfinite(confidence) or not 0.0 <= confidence <= 100.0:
        confidence_value: float | None = None
    else:
        confidence_value = round(confidence, 3)

    final_confidence_raw = ai_analysis.get("llm_final_confidence_pct")
    final_confidence = _finite_or_default(final_confidence_raw, math.nan)
    if not math.isfinite(final_confidence) or not 0.0 <= final_confidence <= 100.0:
        final_confidence_value: float | None = None
    else:
        final_confidence_value = round(final_confidence, 3)

    return {
        "shadow_candidate_id": bounded_text("shadow_candidate_id", limit=64),
        "llm_verdict_id": bounded_text("llm_verdict_id", limit=96),
        "llm_model_decision": bounded_text("llm_model_decision", "UNKNOWN", 32),
        "llm_final_decision": bounded_text("llm_final_decision", "UNKNOWN", 32),
        "llm_confidence_pct": confidence_value,
        "llm_final_confidence_pct": final_confidence_value,
        "llm_signal_status": bounded_text("llm_signal_status", "UNKNOWN", 32),
        "llm_reason_code": bounded_text("llm_reason_code", "UNKNOWN", 96),
        "llm_local_guard": bounded_text("llm_local_guard", limit=240),
        "candidate_direction": bounded_text("candidate_direction", "UNKNOWN", 16),
        "llm_shadow_linked": bool(ai_analysis.get("llm_shadow_linked", False)),
        "pre_llm_features": bounded_snapshot("pre_llm_features"),
        "post_llm_features": bounded_snapshot("post_llm_features"),
        "post_llm_evidence_validation": bounded_text("post_llm_evidence_validation", "UNKNOWN", 32),
        "post_llm_evidence_reason": bounded_text("post_llm_evidence_reason", limit=240),
        "post_llm_refresh": bounded_snapshot("post_llm_refresh", max_items=16),
        "market_regime": bounded_text("market_regime", "UNKNOWN", 32),
        "volatility_regime": bounded_text("volatility_regime", "UNKNOWN", 32),
        "liquidity_regime": bounded_text("liquidity_regime", "UNKNOWN", 32),
        "directional_regime": bounded_text("directional_regime", "UNKNOWN", 32),
    }


def _as_string_mapping(value: object) -> Mapping[str, object] | None:
    """Narrow untrusted dynamic data before any mapping operation."""
    if not isinstance(value, Mapping):
        return None
    return cast(Mapping[str, object], value)


def _extract_order_id(response: object) -> str:
    """Safely read an order identifier from an untyped broker response."""
    response_map = _as_string_mapping(response)
    if response_map is None:
        return ""
    raw_order_id = response_map.get("orderId") or response_map.get("order_id") or ""
    return str(raw_order_id).strip()


# Hard safety ceilings: legacy .env values such as 1.0/0.20 are clamped to these.
MAX_ALLOWED_GROSS_EXPOSURE_PCT = 0.15
MAX_ALLOWED_SINGLE_POSITION_PCT = 0.03


class BaseExecutionEngine:
    """
    Основной исполнительный движок проекта PILUITUS V3.0.
    Управляет логикой открытия и ведения позиций в LIVE и PAPER режимах.
    """
    def __init__(
        self,
        finam_broker_client: BrokerClientProtocol | None = None,
        screener: ScreenerProtocol | None = None,
        initial_capital: float | None = None,
        max_gross_exposure_pct: float | None = None,
        max_single_position_pct: float | None = None,
        stop_loss_cooldown_sec: float | None = None,
        max_open_stop_risk_pct: float | None = None,
    ):
        self.broker = finam_broker_client
        self.screener = screener
        self.paper_mode = bool(getattr(Settings, "PAPER_TRADING", PAPER_TRADING))

        try:
            requested_capital = float(
                initial_capital if initial_capital is not None else Settings.TRADE_DEPOSIT
            )
            if not math.isfinite(requested_capital) or requested_capital < 0.0:
                raise ValueError("initial_capital must be finite and non-negative")
            self.initial_capital = requested_capital
        except (TypeError, ValueError, OverflowError):
            # Invalid overrides must fall back to the one canonical configured
            # deposit, never to a larger hard-coded legacy balance.
            canonical_capital = _finite_or_default(
                getattr(Settings, "TRADE_DEPOSIT", 40000.0), 40000.0
            )
            self.initial_capital = max(0.0, canonical_capital)
        # Default committed capital is 10%; hard ceiling remains 15% of deposit.
        # Clamp explicitly configured legacy values (1.0 / 0.20) to ensure
        # stale .env settings cannot silently restore aggressive exposure.
        requested_gross_pct = (
            max_gross_exposure_pct
            if max_gross_exposure_pct is not None
            else os.getenv("PILUITUS_MAX_GROSS_EXPOSURE_PCT", "0.10")
        )
        self.max_gross_exposure_pct = self._bounded_pct(
            requested_gross_pct,
            default=0.10,
            maximum=MAX_ALLOWED_GROSS_EXPOSURE_PCT,
        )
        requested_single_pct = (
            max_single_position_pct
            if max_single_position_pct is not None
            else os.getenv("PILUITUS_MAX_SINGLE_POSITION_PCT", "0.03")
        )
        self.max_single_position_pct = self._bounded_pct(
            requested_single_pct,
            default=MAX_ALLOWED_SINGLE_POSITION_PCT,
            maximum=min(self.max_gross_exposure_pct, MAX_ALLOWED_SINGLE_POSITION_PCT),
        )
        requested_open_stop_risk_pct = (
            max_open_stop_risk_pct
            if max_open_stop_risk_pct is not None
            else os.getenv("PILUITUS_MAX_OPEN_STOP_RISK_PCT", "0.01")
        )
        self.max_open_stop_risk_pct = self._bounded_pct(
            requested_open_stop_risk_pct, default=0.01, maximum=0.05
        )
        try:
            cooldown = float(
                stop_loss_cooldown_sec if stop_loss_cooldown_sec is not None
                else os.getenv("PILUITUS_STOP_LOSS_COOLDOWN_SEC", "600")
            )
            # PAPER must retain a ten-minute same-side cooldown after a net loss,
            # even when an older local .env still requests the former 180s value.
            minimum_cooldown = 600.0 if self.paper_mode else 0.0
            self.stop_loss_cooldown_sec = (
                max(minimum_cooldown, cooldown)
                if math.isfinite(cooldown)
                else (600.0 if self.paper_mode else 180.0)
            )
        except (TypeError, ValueError):
            self.stop_loss_cooldown_sec = 600.0 if self.paper_mode else 180.0
        try:
            self.repeat_stop_window_sec = max(
                60.0, _finite_or_default(os.getenv("PILUITUS_REPEAT_SL_WINDOW_SEC", "1800"), 1800.0)
            )
            self.repeat_stop_limit = max(2, int(os.getenv("PILUITUS_REPEAT_SL_LIMIT", "2")))
            self.repeat_stop_cooldown_sec = max(
                60.0, _finite_or_default(os.getenv("PILUITUS_REPEAT_SL_COOLDOWN_SEC", "900"), 900.0)
            )
            # PAPER-only ticker circuit: after repeated net losses on the same
            # instrument, pause both BUY and SELL re-entries for one full window.
            self.paper_ticker_loss_window_sec = max(
                60.0, _finite_or_default(os.getenv("PILUITUS_PAPER_TICKER_LOSS_WINDOW_SEC", "1800"), 1800.0)
            )
            self.paper_ticker_loss_limit = max(
                2, int(_finite_or_default(os.getenv("PILUITUS_PAPER_TICKER_LOSS_LIMIT", "2"), 2.0))
            )
            self.paper_ticker_loss_cooldown_sec = max(
                60.0, _finite_or_default(os.getenv("PILUITUS_PAPER_TICKER_LOSS_COOLDOWN_SEC", "1800"), 1800.0)
            )
        except (TypeError, ValueError):
            self.repeat_stop_window_sec = 1800.0
            self.repeat_stop_limit = 2
            self.repeat_stop_cooldown_sec = 900.0
            self.paper_ticker_loss_window_sec = 1800.0
            self.paper_ticker_loss_limit = 2
            self.paper_ticker_loss_cooldown_sec = 1800.0
        try:
            self.shadow_be_enabled = os.getenv("PILUITUS_SHADOW_BE_ENABLED", "true").strip().lower() in {"1", "true", "yes", "on"}
            self.shadow_be_arm_r = min(
                3.0, max(0.25, _finite_or_default(os.getenv("PILUITUS_SHADOW_BE_ARM_R", "1.0"), 1.0))
            )
        except (TypeError, ValueError):
            self.shadow_be_enabled = True
            self.shadow_be_arm_r = 1.0
        try:
            self.paper_breakeven_enabled = bool(
                getattr(Settings, "PAPER_BREAKEVEN_ENABLED", True)
            )
            self.paper_breakeven_arm_r = min(
                3.0,
                max(
                    0.25,
                    _finite_or_default(
                        getattr(Settings, "PAPER_BREAKEVEN_ARM_R", 0.25), 0.25
                    ),
                ),
            )
            self.paper_breakeven_arm_buffer_r = min(
                0.50,
                max(
                    0.0,
                    _finite_or_default(
                        getattr(Settings, "PAPER_BREAKEVEN_ARM_BUFFER_R", 0.05), 0.05
                    ),
                ),
            )
        except (TypeError, ValueError, OverflowError):
            self.paper_breakeven_enabled = True
            self.paper_breakeven_arm_r = 0.25
            self.paper_breakeven_arm_buffer_r = 0.05
        try:
            self.paper_trailing_enabled = bool(
                getattr(Settings, "PAPER_TRAILING_ENABLED", True)
            )
            self.paper_trailing_arm_r = min(
                5.0, max(0.5, _finite_or_default(
                    getattr(Settings, "PAPER_TRAILING_ARM_R", 1.5), 1.5
                ))
            )
            self.paper_trailing_distance_r = min(
                2.0, max(0.25, _finite_or_default(
                    getattr(Settings, "PAPER_TRAILING_DISTANCE_R", 0.75), 0.75
                ))
            )
        except (TypeError, ValueError, OverflowError):
            self.paper_trailing_enabled = True
            self.paper_trailing_arm_r = 1.5
            self.paper_trailing_distance_r = 0.75

        # Fees are explicit configuration: never guess the user's Finam tariff.
        # Percentage is charged on each side (entry and exit). Slippage is an
        # additional adverse adjustment beyond the executable Bid/Ask price.
        self.paper_commission_pct = min(
            1.0, max(0.0, _finite_or_default(
                os.getenv("PILUITUS_PAPER_COMMISSION_PCT", str(getattr(Settings, "PAPER_COMMISSION_PCT", 0.0354))),
                0.0354,
            ))
        )
        self.paper_slippage_bps = min(
            100.0, max(0.0, _finite_or_default(os.getenv("PILUITUS_PAPER_SLIPPAGE_BPS", "0"), 0.0))
        )
        # Depth-based PAPER fills require an allowlisted evidence source.
        # Finam support confirmed buy_size/sell_size are integer exchange lots;
        # each level is converted to shares once using that instrument's lot_size.
        configured_book_unit = str(getattr(Settings, "PAPER_BOOK_SIZE_UNIT", "unknown")).strip().lower()
        self.paper_book_size_unit_evidence = str(
            getattr(Settings, "PAPER_BOOK_SIZE_UNIT_EVIDENCE", "") or ""
        ).strip().upper()
        self.paper_book_size_unit = resolve_paper_book_size_unit(
            configured_book_unit, self.paper_book_size_unit_evidence
        )
        self.paper_bbo_partial_exit_assumption_enabled = bool(getattr(
            Settings, "PAPER_ALLOW_BBO_PARTIAL_EXIT_ASSUMPTION", False
        ))
        self.paper_max_book_participation_pct = min(
            100.0,
            max(1.0, _finite_or_default(
                getattr(Settings, "PAPER_MAX_BOOK_PARTICIPATION_PCT", 100.0), 10.0
            )),
        )

        logger.info(
            "[PAPER DEPTH MODEL] book_size_unit=%s evidence=%s max_participation=%.1f%% "
            "depth_partial_exit=%s; bbo_partial_assumption_opt_in=%s",
            self.paper_book_size_unit,
            self.paper_book_size_unit_evidence or "NONE",
            self.paper_max_book_participation_pct,
            self.paper_book_size_unit in {"shares", "lots"},
            self.paper_bbo_partial_exit_assumption_enabled,
        )
        logger.info(
            "[PAPER PROFIT SCALE-OUT MODEL] model=%s; size_unit=%s; bbo_assumption_opt_in=%s.",
            (
                "DEPTH_LIMITED"
                if self.paper_book_size_unit in {"shares", "lots"}
                else (
                    "BBO_TOP_OF_BOOK_PARTIAL_ASSUMED"
                    if self.paper_bbo_partial_exit_assumption_enabled
                    else "DISABLED_UNCONFIRMED_DEPTH"
                )
            ),
            self.paper_book_size_unit,
            self.paper_bbo_partial_exit_assumption_enabled,
        )

        # ОЗУ-структуры PAPER-позиций.
        self.paper_positions: dict[str, TradeRecord] = {}
        self.closed_trades: list[TradeRecord] = []
        self._lock_closing: set[str] = set()
        self._opening_tickers: set[str] = set()
        self._reserved_notional: dict[str, float] = {}
        self._reserved_stop_risk: dict[str, float] = {}
        self._portfolio_lock = asyncio.Lock()
        # Cooldowns are side-specific: a short stop does not suppress a valid long setup.
        self._ticker_cooldowns: dict[tuple[str, str], float] = {}
        # Repeated capital/risk-limit rejections are briefly suppressed per ticker/side.
        self._capital_reject_cooldowns: dict[tuple[str, str], float] = {}
        self._recent_stop_losses: dict[tuple[str, str], deque[float]] = {}
        self._hydrated_stop_loss_keys: set[tuple[str, str]] = set()
        self._pending_monitor_prices: dict[str, tuple[float, str, object]] = {}
        self._monitor_worker_task: asyncio.Task | None = None
        self._last_bbo_exit_warning_at: dict[str, float] = {}
        try:
            self.paper_exit_status_log_interval_sec = min(
                900.0,
                max(
                    60.0,
                    _finite_or_default(
                        os.getenv("PILUITUS_PAPER_EXIT_STATUS_LOG_INTERVAL_SEC", "300"),
                        300.0,
                    ),
                ),
            )
        except (TypeError, ValueError, OverflowError):
            self.paper_exit_status_log_interval_sec = 300.0
        # Per-order/event throttling keeps repeated BBO gaps visible in metrics
        # without flooding the console with every stale/fresh transition.
        self._last_exit_status_log_at: dict[str, float] = {}
        # Old PAPER positions cannot be resumed safely after restart because the
        # simulator does not restore their monitor state. Keep them visible as
        # unresolved committed capital and fail closed until they are reviewed.
        self._unreconciled_paper_positions: dict[str, TradeRecord] = {}
        # Explicit service lock used during a PAPER-session maintenance/reset.
        # It is fail-closed and released only by the dedicated resume endpoint.
        self._maintenance_active = False
        self._maintenance_reason = ""
        self._last_portfolio_guard_log_at = 0.0
        self.session_started_at = datetime.now(timezone.utc)
        self.session_id = self.session_started_at.strftime("%Y%m%d-%H%M%S-%f")

        logger.info(
            "🛡️ [PORTFOLIO GUARD] capital=%.2f ₽ gross_cap=%.0f%% single_position_cap=%.0f%% "
            "open_stop_risk_cap=%.0f%% stop_cooldown=%.0fs repeat_SL=%d/%.0fs->%.0fs "
            "shadow_BE=%s@%.2fR paper_BE=%s@%.2fR",
            self.initial_capital,
            self.max_gross_exposure_pct * 100,
            self.max_single_position_pct * 100,
            self.max_open_stop_risk_pct * 100,
            self.stop_loss_cooldown_sec,
            self.repeat_stop_limit, self.repeat_stop_window_sec,
            self.repeat_stop_cooldown_sec, self.shadow_be_enabled, self.shadow_be_arm_r,
            self.paper_mode and self.paper_breakeven_enabled, self.paper_breakeven_arm_r,
        )
        if self.paper_mode:
            logger.info("🛡️ РЕЖИМ АГЕНТА: [PAPER TRADING] — Симуляция ордеров через Redis ОЗУ.")
            logger.info(
                "🧪 [PAPER EXECUTION MODEL] Вход BUY=Ask/SELL=Bid, выход long=Bid/short=Ask; "
                "спред учитывается через стороны BBO; depth_unit=%s, participation=%.1f%%.",
                self.paper_book_size_unit, self.paper_max_book_participation_pct,
            )
            if self.paper_book_size_unit in {"shares", "lots"}:
                logger.warning(
                    "🧩 [PAPER DEPTH MODEL] Частичное исполнение включено: unit=%s, "
                    "лимит участия в каждом уровне=%.1f%%; depth-fill применяется и на выходе.",
                    self.paper_book_size_unit, self.paper_max_book_participation_pct,
                )
            else:
                logger.warning(
                    "⚠️ [PAPER DEPTH MODEL DISABLED] effective unit=unknown; "
                    "не задана допустимая пара unit/evidence. Для входов и выходов действует "
                    "top-of-book fallback; проверьте PILUITUS_PAPER_BOOK_SIZE_UNIT и "
                    "PILUITUS_PAPER_BOOK_SIZE_UNIT_EVIDENCE."
                )
            if self.paper_commission_pct <= 0.0 or self.paper_slippage_bps <= 0.0:
                logger.warning(
                    "⚠️ [PAPER COST MODEL INCOMPLETE] комиссия=%.4f%% за сторону, доп.проскальзывание=%.2f bps. "
                    "При нулевом параметре PnL не является полностью net-of-costs; укажите подтверждённый тариф Finam "
                    "и обоснованную дополнительную модель проскальзывания в .env. Спред уже включён в Ask/Bid.",
                    self.paper_commission_pct, self.paper_slippage_bps,
                )
            else:
                logger.info(
                    "🧾 [PAPER COST MODEL] комиссия=%.4f%% за сторону, дополнительное проскальзывание=%.2f bps; "
                    "проверьте соответствие действующему тарифу Finam.",
                    self.paper_commission_pct, self.paper_slippage_bps,
                )
        else:
            logger.warning("🔥 РЕЖИМ АГЕНТА: [LIVE TRADING] — Работа на реальном счёте Finam!")

    def get_open_position_tickers(self) -> set[str]:
        """Return normalized symbols whose active positions require continuous BBO.

        This intentionally reports only positions currently managed in memory.
        Quarantined legacy PAPER positions are not resumed or monitored automatically.
        """
        positions = self.paper_positions
        tickers: set[str] = set()
        for key, position in positions.items():
            if not isinstance(position, dict):
                continue
            if str(position.get("status", "OPEN")).upper() not in {"OPEN", "ACTIVE"}:
                continue
            raw_ticker = position.get("ticker") or position.get("symbol") or key
            ticker = str(raw_ticker).strip().upper().split("@")[0]
            if ticker:
                tickers.add(ticker)
        return tickers

    @staticmethod
    def _bounded_pct(value: object, default: float, maximum: float = 1.0) -> float:
        pct = _finite_or_default(value, math.nan)
        if not math.isfinite(pct) or pct <= 0.0:
            return min(default, max(0.0, maximum))
        return min(pct, max(0.0, maximum))

    def _latest_price(
        self, ticker: str, trade: Mapping[str, object] | None = None
    ) -> float:
        """Use latest screener quote first, then the position's current/entry price."""
        ticker = str(ticker or "").strip().upper().split("@")[0]
        if self.screener is not None:
            data_obj: object = self.screener.history.get(ticker, {})
            data = _as_string_mapping(data_obj)
            if data is not None:
                count = int(_finite_or_default(data.get("count", 0), 0.0))
                prices_obj = data.get("prices")
                if isinstance(prices_obj, (list, tuple, np.ndarray)) and count > 0 and len(prices_obj) > 0:
                    index = min(count, len(prices_obj)) - 1
                    price = _finite_or_default(prices_obj[index], 0.0)
                    if price > 0.0:
                        return price

        trade_map = _as_string_mapping(trade) if trade is not None else None
        if trade_map is not None:
            for key in ("current_price", "entry_price", "price", "average_price"):
                price = _finite_or_default(trade_map.get(key, 0.0), 0.0)
                if price > 0.0:
                    return price
        return 0.0

    @staticmethod
    def _share_quantity(ticker: str, trade: Mapping[str, object]) -> int:
        """Position volume is stored in shares; fallback converts lots to shares."""
        volume = int(_finite_or_default(trade.get("volume", 0), 0.0))
        if volume > 0:
            return volume
        lots = int(_finite_or_default(trade.get("lots", 0), 0.0))
        confirmed_lot = FINAM_TRADE_LOT_SIZES.get(ticker, 0)
        lot_size = int(_finite_or_default(
            trade.get("lot_size", confirmed_lot), float(confirmed_lot or 0)
        ))
        return max(0, lots * lot_size) if lot_size > 0 else 0

    def _gross_exposure(self, positions: object) -> float:
        """Calculate acquisition-cost exposure; malformed OPEN rows fail closed."""
        if isinstance(positions, Mapping):
            iterable: Iterable[object] = positions.values()
        elif isinstance(positions, (list, tuple)):
            iterable = positions
        else:
            return math.inf

        total = 0.0
        for trade_obj in iterable:
            trade = _as_string_mapping(trade_obj)
            if trade is None or str(trade.get("status", "OPEN")).upper() != "OPEN":
                continue

            ticker = str(trade.get("ticker", "")).strip().upper().split("@")[0]
            if not ticker:
                logger.error(
                    "[PORTFOLIO GUARD] У открытой позиции отсутствует тикер; новые входы заблокированы."
                )
                return math.inf

            qty = self._share_quantity(ticker, trade)
            entry_price = 0.0
            for key in ("entry_price", "purchase_price", "average_entry_price", "average_price"):
                candidate = _finite_or_default(trade.get(key, 0.0), 0.0)
                if candidate > 0.0:
                    entry_price = candidate
                    break

            if qty > 0 and entry_price > 0.0:
                total += abs(qty * entry_price)
                continue

            saved_notional = _finite_or_default(trade.get("notional_entry_rub", 0.0), 0.0)
            if saved_notional > 0.0:
                total += saved_notional
                continue

            logger.critical(
                "[PORTFOLIO GUARD] Не удалось определить цену покупки/объём открытой позиции %s; "
                "новые входы заблокированы.",
                ticker,
            )
            return math.inf

        return round(total, 2)

    def _stop_risk_with_costs(
        self,
        entry_price: float,
        stop_price: float,
        quantity: int,
        side: str,
        *,
        entry_commission_rub: float | None = None,
    ) -> float:
        """Estimate loss at the stop including configured PAPER exit costs.

        The entry price is already the simulated fill price. Additional slippage
        is therefore applied only to the stop exit; commissions cover both sides.
        LIVE sizing keeps the existing gross stop-distance model because broker
        fees are not inferred from the PAPER tariff settings.
        """
        entry = _finite_or_default(entry_price, 0.0)
        stop = _finite_or_default(stop_price, 0.0)
        qty = max(0, int(quantity))
        direction = str(side or "").strip().upper()
        if entry <= 0.0 or stop <= 0.0 or qty <= 0 or direction not in {"BUY", "SELL"}:
            return math.inf

        exit_price = stop
        fee_pct = 0.0
        if self.paper_mode:
            slippage_bps = min(100.0, max(0.0, _finite_or_default(
                getattr(self, "paper_slippage_bps", 0.0), 0.0
            )))
            slippage_rate = slippage_bps / 10_000.0
            exit_price = stop * (1.0 - slippage_rate if direction == "BUY" else 1.0 + slippage_rate)
            fee_pct = min(1.0, max(0.0, _finite_or_default(
                getattr(self, "paper_commission_pct", 0.0), 0.0
            )))

        gross_loss = (
            (entry - exit_price) * qty
            if direction == "BUY"
            else (exit_price - entry) * qty
        )
        if not math.isfinite(gross_loss) or gross_loss < 0.0:
            return math.inf
        if not self.paper_mode:
            return gross_loss

        if entry_commission_rub is None:
            entry_fee = entry * qty * fee_pct / 100.0
        else:
            entry_fee = max(0.0, _finite_or_default(entry_commission_rub, 0.0))
        exit_fee = exit_price * qty * fee_pct / 100.0
        total = gross_loss + entry_fee + exit_fee
        return total if math.isfinite(total) else math.inf

    def _open_stop_risk(self, positions: object) -> float:
        """Sum downside from entry to stop for every OPEN position; fail closed on unknown data."""
        if isinstance(positions, Mapping):
            iterable: Iterable[object] = positions.values()
        elif isinstance(positions, (list, tuple)):
            iterable = positions
        else:
            return math.inf

        total = 0.0
        for trade_obj in iterable:
            trade = _as_string_mapping(trade_obj)
            if trade is None:
                return math.inf
            if str(trade.get("status", "OPEN")).upper() != "OPEN":
                continue
            ticker = str(trade.get("ticker", "")).strip().upper().split("@")[0]
            side = str(trade.get("side", "")).strip().upper()
            qty = self._share_quantity(ticker, trade)
            entry = _finite_or_default(trade.get("entry_price"), 0.0)
            stop = _finite_or_default(trade.get("stop_loss"), 0.0)
            if not ticker or side not in {"BUY", "SELL"} or qty <= 0 or entry <= 0 or stop <= 0:
                logger.error(
                    "[MONEY MANAGEMENT] Не удалось определить риск открытой позиции %s; "
                    "новые входы заблокированы.", ticker or "<unknown>"
                )
                return math.inf
            distance = entry - stop if side == "BUY" else stop - entry
            if not math.isfinite(distance) or distance <= 0:
                logger.error(
                    "[MONEY MANAGEMENT] Некорректное направление SL у %s (%s, entry=%.6f, SL=%.6f); "
                    "новые входы заблокированы.", ticker, side, entry, stop
                )
                return math.inf
            entry_fee_raw = trade.get("entry_commission_rub")
            entry_fee = (
                _finite_or_default(entry_fee_raw, 0.0)
                if entry_fee_raw is not None else None
            )
            position_risk = self._stop_risk_with_costs(
                entry, stop, qty, side, entry_commission_rub=entry_fee
            )
            if not math.isfinite(position_risk):
                logger.error(
                    "[MONEY MANAGEMENT] Не удалось оценить риск позиции %s с учётом издержек; "
                    "новые входы заблокированы.", ticker
                )
                return math.inf
            total += position_risk
        return round(total, 2)

    async def _reserve_order_size(
        self, ticker: str, requested_lots: int, price: float, db: DBManager, *,
        side: str, stop_loss: float
    ) -> tuple[int, str]:
        """Atomically reserve notional exposure and aggregate downside-to-stop budget."""
        async with self._portfolio_lock:
            if self._maintenance_active:
                return 0, self._maintenance_reason or "PAPER-торговля приостановлена для обслуживания сессии."
            now = time.monotonic()
            cooldown_key = (str(ticker).strip().upper().split("@")[0], str(side).strip().upper())
            if self.paper_mode:
                ticker_circuit_key = (cooldown_key[0], "ANY")
                ticker_circuit_until = self._ticker_cooldowns.get(ticker_circuit_key, 0.0)
                if ticker_circuit_until > now:
                    return 0, (
                        f"PAPER ticker loss circuit для {cooldown_key[0]} ещё "
                        f"{ticker_circuit_until - now:.0f} сек.; BUY и SELL временно приостановлены."
                    )
                self._ticker_cooldowns.pop(ticker_circuit_key, None)
            capital_cooldowns = getattr(self, "_capital_reject_cooldowns", None)
            if not isinstance(capital_cooldowns, dict):
                capital_cooldowns = {}
                self._capital_reject_cooldowns = capital_cooldowns
            cooldown_until = self._ticker_cooldowns.get(cooldown_key, 0.0)
            if cooldown_until > now:
                remaining = cooldown_until - now
                return 0, f"STOP_LOSS cooldown для {cooldown_key[1]} ещё {remaining:.0f} сек."
            self._ticker_cooldowns.pop(cooldown_key, None)

            if self.paper_mode:
                capital_retry_until = capital_cooldowns.get(cooldown_key, 0.0)
                if capital_retry_until > now:
                    return 0, (
                        f"PAPER capital retry cooldown для {cooldown_key[1]} ещё "
                        f"{capital_retry_until - now:.0f} сек.; повторная проверка будет позже."
                    )
                capital_cooldowns.pop(cooldown_key, None)

            if ticker in self._opening_tickers:
                return 0, "По тикеру уже создаётся позиция."

            if self.paper_mode:
                if self._unreconciled_paper_positions:
                    return 0, (
                        f"Есть {len(self._unreconciled_paper_positions)} старых PAPER-позиций в STALE_REVIEW; "
                        "сначала сверьте/очистите их журнал. Новые входы заблокированы."
                    )
                positions = self.paper_positions
            else:
                try:
                    positions = await db.get_active_positions()
                except Exception as exc:
                    logger.error("Не удалось проверить существующую экспозицию для LIVE-ордера %s: %s", ticker, exc)
                    return 0, "Не удалось проверить текущую экспозицию; ордер заблокирован."

            active_values = list(positions.values()) if isinstance(positions, dict) else []
            for item in active_values:
                if not isinstance(item, dict) or str(item.get("status", "OPEN")).upper() != "OPEN":
                    continue
                existing_ticker = str(item.get("ticker", "")).strip().upper().split("@")[0]
                if existing_ticker == ticker:
                    return 0, "По тикеру уже есть открытая позиция."

            open_notional = self._gross_exposure(positions)
            if not math.isfinite(open_notional):
                return 0, "Не удалось достоверно определить себестоимость всех открытых позиций; новый ордер заблокирован."
            open_stop_risk = self._open_stop_risk(positions)
            if not math.isfinite(open_stop_risk):
                return 0, "Не удалось достоверно определить суммарный риск открытых стопов; новый ордер заблокирован."

            normalized_ticker = str(ticker or "").strip().upper().split("@", 1)[0]
            raw_lot_size = FINAM_TRADE_LOT_SIZES.get(normalized_ticker)
            try:
                lot_size = int(raw_lot_size)
            except (TypeError, ValueError, OverflowError):
                lot_size = 0
            if lot_size <= 0:
                return 0, (
                    f"{'биржевой lot_size' if self.paper_mode else 'Finam account trade_lot_size'} для {normalized_ticker} не подтверждён; "
                    "резервирование нового ордера заблокировано."
                )
            notional_per_lot = price * lot_size
            if notional_per_lot <= 0 or not math.isfinite(notional_per_lot):
                return 0, "Некорректная стоимость лота."
            stop_distance = price - stop_loss if side == "BUY" else stop_loss - price
            if not math.isfinite(stop_distance) or stop_distance <= 0:
                return 0, "Некорректный стоп-уровень: риск нового ордера не рассчитан."
            risk_per_lot = self._stop_risk_with_costs(
                price, stop_loss, lot_size, side
            )
            if not math.isfinite(risk_per_lot) or risk_per_lot <= 0.0:
                return 0, "Не удалось достоверно рассчитать риск лота с учётом издержек."

            already_reserved = sum(self._reserved_notional.values())
            already_reserved_risk = sum(self._reserved_stop_risk.values())
            gross_cap = self.initial_capital * self.max_gross_exposure_pct
            single_cap = self.initial_capital * self.max_single_position_pct
            stop_risk_cap = self.initial_capital * self.max_open_stop_risk_pct
            headroom = max(0.0, min(gross_cap - open_notional - already_reserved, single_cap))
            risk_headroom = max(0.0, stop_risk_cap - open_stop_risk - already_reserved_risk)
            affordable_lots = int(math.floor((headroom + 1e-9) / notional_per_lot))
            risk_lots = int(math.floor((risk_headroom + 1e-9) / risk_per_lot))
            approved_lots = min(int(requested_lots), affordable_lots, risk_lots)
            if approved_lots <= 0:
                if self.paper_mode:
                    try:
                        retry_cooldown_sec = float(
                            os.getenv("PILUITUS_PAPER_CAPITAL_REJECT_COOLDOWN_SEC", "10")
                        )
                    except (TypeError, ValueError, OverflowError):
                        retry_cooldown_sec = 10.0
                    if not math.isfinite(retry_cooldown_sec):
                        retry_cooldown_sec = 10.0
                    retry_cooldown_sec = min(120.0, max(0.0, retry_cooldown_sec))
                    if retry_cooldown_sec > 0.0:
                        capital_cooldowns[cooldown_key] = now + retry_cooldown_sec
                return 0, (
                    f"Лимиты портфеля: капитал доступен {headroom:.2f} ₽ "
                    f"(экспозиция {open_notional:.2f}/{gross_cap:.2f} ₽), "
                    f"риск до стопов доступен {risk_headroom:.2f} ₽ "
                    f"(открытый риск {open_stop_risk:.2f}/{stop_risk_cap:.2f} ₽), "
                    f"лот {notional_per_lot:.2f} ₽, риск лота {risk_per_lot:.2f} ₽."
                )

            notional_reserved = approved_lots * notional_per_lot
            risk_reserved = approved_lots * risk_per_lot
            self._opening_tickers.add(ticker)
            self._reserved_notional[ticker] = notional_reserved
            self._reserved_stop_risk[ticker] = risk_reserved
            return approved_lots, (
                f"notional={notional_reserved:.2f} ₽; gross_before={open_notional:.2f} ₽; "
                f"gross_cap={gross_cap:.2f} ₽; single_cap={single_cap:.2f} ₽; "
                f"open_stop_risk={open_stop_risk:.2f}/{stop_risk_cap:.2f} ₽; "
                f"new_stop_risk={risk_reserved:.2f} ₽"
            )

    # ------------------------------------------------------------------
    # 2️⃣  ATR‑стоп (Синхронизирован с динамическим кэшем LOT_SIZES)
    # ------------------------------------------------------------------
    def calculate_atr_stop(
        self,
        ticker: str,
        current_price: float,
        side: str,
        *,
        atr_value: float | None = None,
        atr_periods: int | None = None,
        bid: float = 0.0,
        ask: float = 0.0,
    ) -> tuple[float, float]:
        """Build SL/TP from measured M1 true-range ATR, spread and a safety floor.

        ATR is read from completed one-minute OHLC bars (not a short tick-price
        window). We require a small warm-up sample, use up to ATR(14), preserve the
        configured minimum noise buffer, and cap the maximum stop width.
        """
        side = str(side).upper()
        try:
            price = float(current_price)
        except (TypeError, ValueError):
            return 0.0, 0.0
        if not math.isfinite(price) or price <= 0.0 or side not in {"BUY", "SELL"}:
            return 0.0, 0.0

        period = 14
        try:
            min_periods = max(2, int(os.getenv("PILUITUS_ATR_MIN_PERIODS", "5")))
        except (TypeError, ValueError):
            min_periods = 5
        min_periods = min(min_periods, period)

        atr = 0.0
        periods = 0
        try:
            if atr_value is not None:
                atr = float(atr_value)
                periods = int(atr_periods or 0)
            elif self.screener is not None:
                snapshot = self.screener.minute_bar_patterns.get_atr_snapshot(
                    ticker, period=period
                )
                atr = _finite_or_default(snapshot.get("atr", 0.0), 0.0)
                periods = int(_finite_or_default(snapshot.get("periods", 0.0), 0.0))
        except (TypeError, ValueError, AttributeError, OverflowError):
            atr, periods = 0.0, 0

        if not math.isfinite(atr) or atr <= 0.0 or periods < min_periods:
            return 0.0, 0.0

        try:
            atr_multiplier = float(os.getenv("ATR_MULTIPLIER", "1.5"))
            if not math.isfinite(atr_multiplier) or atr_multiplier <= 0.0:
                atr_multiplier = 1.5
        except (TypeError, ValueError):
            atr_multiplier = 1.5
        atr_multiplier = min(max(atr_multiplier, 0.5), 5.0)

        try:
            min_stop_pct = float(os.getenv("PILUITUS_MIN_STOP_PCT", "0.0025"))
            if not math.isfinite(min_stop_pct) or min_stop_pct <= 0.0:
                min_stop_pct = 0.0025
        except (TypeError, ValueError):
            min_stop_pct = 0.0025
        min_stop_pct = min(min_stop_pct, 0.015)

        spread_distance = 0.0
        try:
            bid_value = float(bid)
            ask_value = float(ask)
            if (
                math.isfinite(bid_value) and math.isfinite(ask_value)
                and bid_value > 0.0 and ask_value >= bid_value
            ):
                spread_distance = (ask_value - bid_value) * 2.0
        except (TypeError, ValueError):
            spread_distance = 0.0

        minimum_distance = price * min_stop_pct
        maximum_distance = price * 0.015
        stop_distance = min(
            max(atr * atr_multiplier, spread_distance, minimum_distance),
            maximum_distance,
        )
        try:
            reward_r = float(os.getenv("PILUITUS_TAKE_PROFIT_R_MULTIPLE", "2.0"))
            if not math.isfinite(reward_r) or reward_r <= 0.0:
                reward_r = 2.0
        except (TypeError, ValueError):
            reward_r = 2.0
        reward_r = min(max(reward_r, 1.0), 5.0)
        target_distance = stop_distance * reward_r

        if side == "BUY":
            sl = price - stop_distance
            tp = price + target_distance
        else:
            sl = price + stop_distance
            tp = price - target_distance

        # Round protective levels to the actual Finam price tick. Directional
        # rounding never moves a stop closer to the entry price.
        metadata = ASSET_METADATA.get(str(ticker or "").strip().upper(), {})
        tick = _finite_or_default(metadata.get("price_tick"), 0.0) if isinstance(metadata, Mapping) else 0.0
        decimals = int(_finite_or_default(metadata.get("decimals"), 4)) if isinstance(metadata, Mapping) else 4
        if tick > 0.0 and math.isfinite(tick):
            if side == "BUY":
                sl = math.floor((sl / tick) + 1e-10) * tick
                tp = math.ceil((tp / tick) - 1e-10) * tick
            else:
                sl = math.ceil((sl / tick) - 1e-10) * tick
                tp = math.floor((tp / tick) + 1e-10) * tick
            return round(sl, max(0, min(8, decimals))), round(tp, max(0, min(8, decimals)))
        return round(sl, 4), round(tp, 4)

    def _latest_fresh_exit_quote(self, ticker: str, position_side: str) -> BBOExitQuote | None:
        """Return the fresh executable side needed to close this position.

        A long position exits by selling at Bid; a short position exits by buying
        at Ask. Requiring the *opposite* side to be fresh can unnecessarily defer
        a valid stop/target check, so freshness is evaluated independently for
        the executable side only.
        """
        if self.screener is None:
            return None
        try:
            quote = self.screener.quotes.get(ticker)
            if not isinstance(quote, Mapping):
                return None
            side = str(position_side or "").strip().upper()
            if side not in {"BUY", "SELL"}:
                return None
            bid = _finite_or_default(quote.get("bid", 0.0), 0.0)
            ask = _finite_or_default(quote.get("ask", 0.0), 0.0)
            bid_seen = _quote_side_freshness_seen(quote, "BID")
            ask_seen = _quote_side_freshness_seen(quote, "ASK")
            now = time.monotonic()
            bid_age = now - bid_seen if bid_seen > 0.0 else math.inf
            ask_age = now - ask_seen if ask_seen > 0.0 else math.inf
            # A crossed book is not a valid executable market. Do not open/close
            # a simulated position against an internally inconsistent BBO.
            if bid > 0.0 and ask > 0.0 and ask < bid:
                return None
            # The screener TTL is the single source of truth for candidate
            # validation and PAPER execution; do not let two env settings drift.
            configured_age = getattr(self.screener, "bbo_max_age_sec", None)
            if configured_age is None:
                configured_age = os.getenv(
                    "PILUITUS_BBO_MAX_AGE_SEC",
                    os.getenv("PILUITUS_BBO_EXIT_MAX_AGE_SEC", "2.0"),
                )
            max_age = _finite_or_default(configured_age, 2.0)
            if not math.isfinite(max_age) or max_age <= 0.0:
                max_age = 2.0
            max_age = min(5.0, max(0.25, max_age))

            executable_price = bid if side == "BUY" else ask
            executable_age = bid_age if side == "BUY" else ask_age
            if (
                not math.isfinite(executable_price) or executable_price <= 0.0
                or executable_age < 0.0 or executable_age > max_age
            ):
                return None

            two_sided_valid = (
                math.isfinite(bid) and math.isfinite(ask)
                and bid > 0.0 and ask >= bid
                and bid_age >= 0.0 and ask_age >= 0.0
                and bid_age <= max_age and ask_age <= max_age
            )
            book_seen = _finite_or_default(quote.get("last_order_book_seen", 0.0), 0.0)
            book_age = now - book_seen if book_seen > 0.0 else math.inf
            book_valid = bool(quote.get("order_book_valid", False))
            mid = (bid + ask) / 2.0 if two_sided_valid else 0.0
            spread_pct = ((ask - bid) / mid * 100.0) if mid > 0.0 else 0.0
            bid_levels_obj = quote.get("bid_levels", [])
            ask_levels_obj = quote.get("ask_levels", [])
            bid_levels = bid_levels_obj if isinstance(bid_levels_obj, list) else []
            ask_levels = ask_levels_obj if isinstance(ask_levels_obj, list) else []
            raw_bid_size = quote.get("bid_size")
            raw_ask_size = quote.get("ask_size")
            bid_size = _finite_or_default(raw_bid_size, math.nan)
            ask_size = _finite_or_default(raw_ask_size, math.nan)
            return {
                "bid": bid,
                "ask": ask,
                "bid_size": bid_size if math.isfinite(bid_size) and bid_size >= 0.0 else None,
                "ask_size": ask_size if math.isfinite(ask_size) and ask_size >= 0.0 else None,
                "bid_levels": cast(list[list[float]], bid_levels),
                "ask_levels": cast(list[list[float]], ask_levels),
                "bid_age_sec": bid_age,
                "ask_age_sec": ask_age,
                "age_sec": executable_age,
                "executable_price": executable_price,
                "executable_side": "BID" if side == "BUY" else "ASK",
                "spread_pct": spread_pct,
                "max_age_sec": max_age,
                "order_book_valid": book_valid,
                "order_book_age_sec": book_age,
            }
        except (TypeError, ValueError, AttributeError, OverflowError):
            return None

    def _latest_fresh_entry_quote(self, ticker: str, entry_side: str) -> BBOExitQuote | None:
        """Require a fresh two-sided BBO and select Ask for BUY / Bid for SELL."""
        side = str(entry_side or "").strip().upper()
        if side not in {"BUY", "SELL"}:
            return None
        # Existing exit helper already applies the same per-side max-age policy.
        bid_quote = self._latest_fresh_exit_quote(ticker, "BUY")
        ask_quote = self._latest_fresh_exit_quote(ticker, "SELL")
        if bid_quote is None or ask_quote is None:
            return None
        if (
            float(bid_quote["bid_age_sec"]) > float(bid_quote["max_age_sec"])
            or float(ask_quote["ask_age_sec"]) > float(ask_quote["max_age_sec"])
        ):
            return None
        chosen = ask_quote if side == "BUY" else bid_quote
        max_spread_pct = _finite_or_default(
            os.getenv("PILUITUS_MAX_ENTRY_SPREAD_PCT", "0.50"), 0.50
        )
        if not math.isfinite(max_spread_pct) or max_spread_pct <= 0.0:
            max_spread_pct = 0.50
        if (
            not math.isfinite(float(chosen.get("spread_pct", math.inf)))
            or float(chosen.get("spread_pct", math.inf)) > max_spread_pct
        ):
            return None
        return {
            **chosen,
            "executable_price": float(chosen["ask"] if side == "BUY" else chosen["bid"]),
            "executable_side": "ASK" if side == "BUY" else "BID",
            "age_sec": float(chosen["ask_age_sec"] if side == "BUY" else chosen["bid_age_sec"]),
        }

    @staticmethod
    def _entry_cutoff_minutes() -> float:
        value = _finite_or_default(os.getenv("PILUITUS_ENTRY_CUTOFF_MINUTES", "5"), 5.0)
        return min(30.0, max(0.0, value))

    @staticmethod
    def _entry_hard_cutoff_msk(now: datetime) -> datetime | None:
        """Return the configured hard cutoff for new entries on this Moscow date."""
        raw = str(os.getenv("PILUITUS_ENTRY_HARD_CUTOFF_MSK", getattr(
            Settings, "ENTRY_HARD_CUTOFF_MSK", "22:00"
        )) or "22:00").strip()
        try:
            clock = datetime_time.fromisoformat(raw)
        except (TypeError, ValueError):
            logger.error(
                "[ENTRY HARD CUTOFF CONFIG] invalid PILUITUS_ENTRY_HARD_CUTOFF_MSK=%r; "
                "using safe default 22:00 MSK", raw
            )
            clock = datetime_time(22, 0)
        return datetime.combine(now.date(), clock, tzinfo=_MOSCOW_TZ)

    async def _market_session_status(self, ticker: str) -> dict[str, Any]:
        """Read the current instrument-specific Finam schedule in Moscow time."""
        getter = getattr(self.broker, "get_asset_schedule", None)
        if not callable(getter):
            return {"known": False, "is_open": False, "entry_allowed": False, "reason": "schedule_api_unavailable"}
        try:
            result = getter(ticker)
            payload = await result if inspect.isawaitable(result) else result
        except Exception as exc:
            return {
                "known": False, "is_open": False, "entry_allowed": False,
                "reason": f"schedule_request_failed:{type(exc).__name__}",
            }
        if not isinstance(payload, Mapping) or not isinstance(payload.get("sessions"), list):
            return {"known": False, "is_open": False, "entry_allowed": False, "reason": "schedule_missing_or_invalid"}

        now = datetime.now(_MOSCOW_TZ)
        parsed_windows: list[tuple[datetime, datetime, str]] = []
        for raw_session in payload.get("sessions", []):
            if not isinstance(raw_session, Mapping):
                continue
            interval_obj = raw_session.get("interval")
            if not isinstance(interval_obj, Mapping):
                continue
            start = _parse_schedule_datetime(interval_obj.get("start_time"), now.date())
            end = _parse_schedule_datetime(interval_obj.get("end_time"), now.date())
            if start is None or end is None or end <= start:
                continue
            if start.date() <= now.date() <= end.date():
                parsed_windows.append((start, end, str(raw_session.get("type") or "unknown")))

        if payload.get("sessions") and not parsed_windows:
            return {
                "known": False, "is_open": False, "entry_allowed": False,
                "reason": "schedule_intervals_unparseable_or_not_for_today",
            }
        if not parsed_windows:
            return {
                "known": True, "is_open": False, "entry_allowed": False,
                "reason": "no_sessions_today", "session_type": "",
            }

        active = [(start, end, kind) for start, end, kind in parsed_windows if start <= now < end]
        if active:
            start, provider_end, kind = min(active, key=lambda item: item[1])
            hard_cutoff = self._entry_hard_cutoff_msk(now)
            effective_end = min(provider_end, hard_cutoff) if hard_cutoff is not None else provider_end
            seconds_to_close = max(0.0, (effective_end - now).total_seconds())
            cutoff_minutes = self._entry_cutoff_minutes()
            allowed = seconds_to_close > cutoff_minutes * 60.0
            hard_cutoff_reached = hard_cutoff is not None and now >= hard_cutoff
            reason = (
                "hard_entry_cutoff_reached" if hard_cutoff_reached
                else "active_session" if allowed
                else "entry_cutoff_reached"
            )
            return {
                "known": True, "is_open": True, "entry_allowed": allowed,
                "reason": reason, "session_type": kind,
                "session_start": start.isoformat(),
                "session_end": provider_end.isoformat(),
                "entry_hard_cutoff": hard_cutoff.isoformat() if hard_cutoff else None,
                "seconds_to_close": seconds_to_close,
                "cutoff_minutes": cutoff_minutes,
            }

        future = [(start, end, kind) for start, end, kind in parsed_windows if start > now]
        next_start = min(future, key=lambda item: item[0])[0] if future else None
        return {
            "known": True, "is_open": False, "entry_allowed": False,
            "reason": "between_or_outside_sessions",
            "next_session_start": next_start.isoformat() if next_start else None,
            "session_type": "",
        }

    async def _check_entry_session(self, ticker: str) -> tuple[bool, str, dict[str, Any]]:
        """Fail closed unless Finam confirms an active instrument session away from close."""
        state = await self._market_session_status(ticker)
        if not state.get("known"):
            return False, f"расписание Finam недоступно/не распознано ({state.get('reason', 'unknown')})", state
        if not state.get("is_open"):
            next_start = state.get("next_session_start")
            suffix = f"; следующая сессия={next_start}" if next_start else ""
            return False, f"торги по инструменту сейчас закрыты ({state.get('reason')}){suffix}", state
        if not state.get("entry_allowed"):
            seconds = _finite_or_default(state.get("seconds_to_close"), 0.0)
            cutoff = self._entry_cutoff_minutes()
            return False, f"до закрытия сессии {seconds / 60.0:.2f} мин; защитный интервал={cutoff:.1f} мин", state
        seconds = _finite_or_default(state.get("seconds_to_close"), 0.0)
        return True, f"сессия={state.get('session_type')}; до закрытия {seconds / 60.0:.1f} мин", state

    def _paper_entry_bbo_diagnostic(self, ticker: str) -> str:
        """Describe why the current two-sided BBO is not executable."""
        if self.screener is None:
            return "screener=отсутствует"
        try:
            quote = self.screener.quotes.get(ticker)
            if not isinstance(quote, Mapping):
                return "quote=отсутствует"
            now = time.monotonic()
            bid = _finite_or_default(quote.get("bid"), 0.0)
            ask = _finite_or_default(quote.get("ask"), 0.0)
            bid_seen = _quote_side_freshness_seen(quote, "BID")
            ask_seen = _quote_side_freshness_seen(quote, "ASK")
            bid_age = now - bid_seen if bid_seen > 0.0 else math.inf
            ask_age = now - ask_seen if ask_seen > 0.0 else math.inf
            max_age = _finite_or_default(getattr(self.screener, "bbo_max_age_sec", 2.0), 2.0)
            if not math.isfinite(max_age) or max_age <= 0.0:
                max_age = 2.0
            max_age = min(5.0, max(0.25, max_age))
            valid = bool(quote.get("order_book_valid", False))
            reason = str(quote.get("order_book_last_reason", "UNKNOWN") or "UNKNOWN")
            bid_label = f"{bid_age:.3f}s" if math.isfinite(bid_age) else "нет"
            ask_label = f"{ask_age:.3f}s" if math.isfinite(ask_age) else "нет"
            mid = (bid + ask) / 2.0 if bid > 0.0 and ask >= bid else 0.0
            spread_pct = ((ask - bid) / mid * 100.0) if mid > 0.0 else math.inf
            spread_limit = _finite_or_default(
                os.getenv("PILUITUS_MAX_ENTRY_SPREAD_PCT", "0.50"), 0.50
            )
            return (
                f"bid={bid:.6f} age={bid_label}; ask={ask:.6f} age={ask_label}; "
                f"spread={spread_pct:.3f}%/limit={spread_limit:.3f}%; "
                f"limit={max_age:.3f}s; book_valid={valid}; book_reason={reason}"
            )
        except Exception as exc:
            return f"diagnostic_error={type(exc).__name__}: {exc}"

    @staticmethod
    def _lot_multiplier_for(ticker: str) -> int:
        """Return the confirmed account-specific share multiplier; 0 means unavailable."""
        symbol = str(ticker).strip().upper().split("@")[0]
        try:
            return max(int(FINAM_TRADE_LOT_SIZES.get(symbol, 0) or 0), 0)
        except (TypeError, ValueError, OverflowError):
            return 0

    @staticmethod
    def _lot_size_for_trade(ticker: str, trade: Mapping[str, object]) -> int:
        """Use a persisted position lot snapshot or confirmed Finam metadata; never guess."""
        raw = trade.get("lot_size")
        if raw in (None, ""):
            raw = FINAM_TRADE_LOT_SIZES.get(str(ticker).strip().upper().split("@")[0], 0)
        value = _finite_or_default(raw, 0.0)
        if value <= 0.0 or not float(value).is_integer():
            return 0
        return int(value)

    @staticmethod
    def _calculate_paper_pnl(
        entry_price: float, exit_price: float, share_qty: int, side: str,
        commission_pct_per_side: float, entry_commission: float = 0.0,
    ) -> tuple[float, float, float, float]:
        """Return gross PnL, exit fee, total fees and net PnL after both sides."""
        values = (entry_price, exit_price, commission_pct_per_side, entry_commission)
        if side not in {"BUY", "SELL"} or share_qty <= 0:
            raise ValueError("Для PAPER PnL нужны BUY/SELL и положительное количество акций.")
        if not all(math.isfinite(float(value)) for value in values):
            raise ValueError("Параметры PAPER PnL должны быть конечными числами.")
        if entry_price <= 0.0 or exit_price <= 0.0 or commission_pct_per_side < 0.0 or entry_commission < 0.0:
            raise ValueError("Цена должна быть положительной, комиссия — неотрицательной.")
        sign = 1 if side == "BUY" else -1
        gross_pnl = (exit_price - entry_price) * share_qty * sign
        exit_commission = exit_price * share_qty * commission_pct_per_side / 100.0
        total_commission = entry_commission + exit_commission
        return gross_pnl, exit_commission, total_commission, gross_pnl - total_commission

    def _apply_paper_slippage(self, price: float, transaction_side: str) -> float:
        """Apply optional adverse slippage after selecting the executable BBO side."""
        if not self.paper_mode or self.paper_slippage_bps <= 0.0:
            return price
        factor = self.paper_slippage_bps / 10_000.0
        adjusted = price * (1.0 + factor if transaction_side == "BUY" else 1.0 - factor)
        return adjusted if math.isfinite(adjusted) and adjusted > 0.0 else price

    @staticmethod
    def _calculate_shadow_be_raw_trigger_price(
        entry_price: float,
        side: str,
        share_qty: int,
        entry_commission: float,
        commission_pct_per_side: float,
        slippage_bps: float,
    ) -> float:
        """Raw executable BBO threshold whose simulated fill is net break-even."""
        if entry_price <= 0.0 or share_qty <= 0 or side not in {"BUY", "SELL"}:
            return 0.0
        fee_rate = max(0.0, commission_pct_per_side) / 100.0
        slip_rate = max(0.0, slippage_bps) / 10_000.0
        entry_fee_per_share = max(0.0, entry_commission) / share_qty
        if side == "BUY":
            if fee_rate >= 1.0 or slip_rate >= 1.0:
                return 0.0
            required_fill = (entry_price + entry_fee_per_share) / (1.0 - fee_rate)
            raw_bbo = required_fill / (1.0 - slip_rate)
        else:
            required_fill = (entry_price - entry_fee_per_share) / (1.0 + fee_rate)
            raw_bbo = required_fill / (1.0 + slip_rate)
        return raw_bbo if math.isfinite(raw_bbo) and raw_bbo > 0.0 else 0.0

    def _paper_breakeven_arm_threshold_r(
        self,
        ticker: str,
        trade: TradeRecord,
        initial_stop_distance: float,
        share_qty: int | None = None,
    ) -> dict[str, float]:
        """Arm net break-even only after its cost-adjusted stop is reachable.

        The minimum trigger is earlier than the former 1R default for short
        horizon PAPER scalps. A high-cost fill raises the trigger to the actual
        fee/slippage break-even distance plus a small R buffer.
        """
        entry = _finite_or_default(trade.get("entry_price"), 0.0)
        risk_distance = _finite_or_default(initial_stop_distance, 0.0)
        side = str(trade.get("side") or "").strip().upper()
        quantity = int(share_qty or _finite_or_default(trade.get("volume"), 0.0))
        if quantity <= 0:
            quantity = int(_finite_or_default(trade.get("lots"), 0.0)) * max(
                1, int(_finite_or_default(trade.get("lot_size"), 1.0))
            )

        minimum_arm_r = min(
            3.0,
            max(
                0.25,
                _finite_or_default(
                    trade.get("paper_breakeven_arm_r", getattr(self, "paper_breakeven_arm_r", 0.25)),
                    0.25,
                ),
            ),
        )
        buffer_r = min(
            0.50,
            max(
                0.0,
                _finite_or_default(
                    trade.get(
                        "paper_breakeven_arm_buffer_r",
                        getattr(self, "paper_breakeven_arm_buffer_r", 0.05),
                    ),
                    0.05,
                ),
            ),
        )
        cost_break_even_r = 0.0
        if entry > 0.0 and risk_distance > 0.0 and quantity > 0 and side in {"BUY", "SELL"}:
            raw_stop = self._calculate_shadow_be_raw_trigger_price(
                entry,
                side,
                quantity,
                _finite_or_default(trade.get("entry_commission_rub"), 0.0),
                _finite_or_default(
                    trade.get("commission_pct_per_side"),
                    getattr(self, "paper_commission_pct", 0.0354),
                ),
                _finite_or_default(getattr(self, "paper_slippage_bps", 0.0), 0.0),
            )
            rounded_stop = self._round_paper_breakeven_stop(ticker, side, raw_stop)
            if rounded_stop > 0.0:
                cost_break_even_r = abs(rounded_stop - entry) / risk_distance

        effective_arm_r = min(
            3.0,
            max(minimum_arm_r, cost_break_even_r + buffer_r),
        )
        return {
            "arm_r": round(effective_arm_r, 6),
            "minimum_arm_r": round(minimum_arm_r, 6),
            "cost_break_even_r": round(cost_break_even_r, 6),
            "buffer_r": round(buffer_r, 6),
        }

    @staticmethod
    def _round_paper_breakeven_stop(ticker: str, side: str, raw_price: float) -> float:
        """Round a net-BE stop conservatively to the instrument's Finam price tick."""
        price = _finite_or_default(raw_price, 0.0)
        direction = str(side or "").strip().upper()
        if price <= 0.0 or direction not in {"BUY", "SELL"}:
            return 0.0
        metadata_obj = ASSET_METADATA.get(str(ticker or "").strip().upper(), {})
        metadata = metadata_obj if isinstance(metadata_obj, Mapping) else {}
        tick = _finite_or_default(metadata.get("price_tick"), 0.0)
        decimals = int(_finite_or_default(metadata.get("decimals"), 6.0))
        decimals = max(0, min(8, decimals))
        if math.isfinite(tick) and tick > 0.0:
            units = price / tick
            ticks = (
                math.ceil(units - 1e-10)
                if direction == "BUY"
                else math.floor(units + 1e-10)
            )
            rounded = ticks * tick
        else:
            rounded = round(price, decimals)
        return round(rounded, decimals) if math.isfinite(rounded) and rounded > 0.0 else 0.0

    def _arm_paper_breakeven_stop(
        self,
        ticker: str,
        trade: TradeRecord,
        executable_exit_price: float,
    ) -> float | None:
        """Tighten only a PAPER stop to estimated net break-even after the R threshold."""
        if (
            not bool(getattr(self, "paper_breakeven_enabled", False))
            or bool(trade.get("paper_breakeven_armed"))
            or str(trade.get("pending_exit_reason") or "").upper() in PAPER_EXIT_TERMINAL_REASONS
        ):
            return None
        side = str(trade.get("side") or "").strip().upper()
        entry = _finite_or_default(trade.get("entry_price"), 0.0)
        current_stop = _finite_or_default(trade.get("stop_loss"), 0.0)
        target = _finite_or_default(trade.get("take_profit"), 0.0)
        market_price = _finite_or_default(executable_exit_price, 0.0)
        quantity = int(_finite_or_default(trade.get("volume"), 0.0))
        if quantity <= 0:
            quantity = int(_finite_or_default(trade.get("lots"), 0.0)) * max(
                1, int(_finite_or_default(trade.get("lot_size"), 1.0))
            )
        if (
            side not in {"BUY", "SELL"} or entry <= 0.0 or current_stop <= 0.0
            or target <= 0.0 or market_price <= 0.0 or quantity <= 0
        ):
            return None
        raw_stop = self._calculate_shadow_be_raw_trigger_price(
            entry,
            side,
            quantity,
            _finite_or_default(trade.get("entry_commission_rub"), 0.0),
            _finite_or_default(
                trade.get("commission_pct_per_side"),
                getattr(self, "paper_commission_pct", 0.0354),
            ),
            _finite_or_default(getattr(self, "paper_slippage_bps", 0.0), 0.0),
        )
        candidate = self._round_paper_breakeven_stop(ticker, side, raw_stop)
        if candidate <= 0.0:
            return None
        if side == "BUY":
            if not (candidate > current_stop and entry < candidate < min(market_price, target)):
                return None
        else:
            if not (candidate < current_stop and max(market_price, target) < candidate < entry):
                return None

        initial_stop = _finite_or_default(
            trade.get("initial_stop_loss"), current_stop
        )
        trade.update({
            "initial_stop_loss": initial_stop,
            "stop_loss": candidate,
            "paper_breakeven_armed": True,
            "paper_breakeven_stop_price": candidate,
            "paper_breakeven_raw_stop_price": raw_stop,
            "paper_breakeven_armed_timestamp": datetime.now().astimezone().isoformat(
                timespec="milliseconds"
            ),
            "stop_loss_stage": "BREAKEVEN",
        })
        return candidate

    def _update_paper_trailing_stop(
        self,
        ticker: str,
        trade: TradeRecord,
        executable_exit_price: float,
        market_context: Mapping[str, Any] | None = None,
    ) -> float | None:
        """Tighten PAPER SL behind the best confirmed executable BBO after the arm threshold.

        The stop follows the best Bid for BUY positions or best Ask for SELL
        positions. It is never loosened and is only persisted by the caller before
        the new level is treated as active. A crossed trailing level is still
        installed so the regular trigger path can close on this same fresh quote.
        """
        if (
            not bool(getattr(self, "paper_trailing_enabled", False))
            or str(trade.get("pending_exit_reason") or "").upper() in PAPER_EXIT_TERMINAL_REASONS
        ):
            return None

        side = str(trade.get("side") or "").strip().upper()
        entry = _finite_or_default(trade.get("entry_price"), 0.0)
        current_stop = _finite_or_default(trade.get("stop_loss"), 0.0)
        initial_stop = _finite_or_default(trade.get("initial_stop_loss"), current_stop)
        target = _finite_or_default(trade.get("take_profit"), 0.0)
        market_price = _finite_or_default(executable_exit_price, 0.0)
        initial_distance = abs(entry - initial_stop)
        high_water = _finite_or_default(
            trade.get("paper_trailing_high_water_price"), entry
        )
        if (
            side not in {"BUY", "SELL"} or entry <= 0.0 or current_stop <= 0.0
            or initial_stop <= 0.0 or target <= 0.0 or market_price <= 0.0
            or initial_distance <= 0.0 or high_water <= 0.0
        ):
            return None

        arm_r = min(5.0, max(0.5, _finite_or_default(
            trade.get("paper_trailing_arm_r", getattr(self, "paper_trailing_arm_r", 1.5)),
            1.5,
        )))
        distance_r = min(2.0, max(0.25, _finite_or_default(
            trade.get("paper_trailing_distance_r", getattr(self, "paper_trailing_distance_r", 0.75)),
            0.75,
        )))
        high_water_r = ((high_water - entry) / initial_distance) * (
            1.0 if side == "BUY" else -1.0
        )

        context = market_context if isinstance(market_context, Mapping) else {}
        adaptive = calculate_adaptive_trailing_gap(
            initial_risk_distance=initial_distance,
            base_gap_r=distance_r,
            entry_atr=context.get("entry_atr", trade.get("atr_at_entry")),
            current_atr=context.get("current_atr", trade.get("atr_at_entry")),
            entry_spread=context.get("entry_spread", max(
                0.0,
                _finite_or_default(trade.get("entry_ask"), 0.0)
                - _finite_or_default(trade.get("entry_bid"), 0.0),
            )),
            current_spread=context.get("current_spread"),
            entry_exit_top_size_raw=context.get(
                "entry_exit_top_size_raw", trade.get("entry_exit_top_size_raw")
            ),
            current_exit_top_size_raw=context.get("current_exit_top_size_raw"),
        )
        gap_distance = _finite_or_default(
            adaptive.get("gap_distance"), initial_distance * distance_r
        )

        if high_water_r < arm_r:
            # Adaptive initial SL: reduce risk only when measured volatility or
            # same-side displayed liquidity contracts. Spread expansion can
            # increase the modelled buffer, but it can never widen a live stop.
            initial_adaptive = calculate_adaptive_trailing_gap(
                initial_risk_distance=initial_distance,
                base_gap_r=1.0,
                entry_atr=context.get("entry_atr", trade.get("atr_at_entry")),
                current_atr=context.get("current_atr", trade.get("atr_at_entry")),
                entry_spread=context.get("entry_spread"),
                current_spread=context.get("current_spread"),
                entry_exit_top_size_raw=context.get(
                    "entry_exit_top_size_raw", trade.get("entry_exit_top_size_raw")
                ),
                current_exit_top_size_raw=context.get("current_exit_top_size_raw"),
            )
            adaptive_initial_distance = min(
                initial_distance,
                _finite_or_default(initial_adaptive.get("gap_distance"), initial_distance),
            )
            initial_raw_stop = (
                entry - adaptive_initial_distance
                if side == "BUY"
                else entry + adaptive_initial_distance
            )
            initial_candidate = self._round_paper_breakeven_stop(
                ticker, side, initial_raw_stop
            )
            can_tighten = (
                initial_candidate > current_stop and initial_candidate < market_price
                if side == "BUY"
                else initial_candidate < current_stop and initial_candidate > market_price
            )
            if can_tighten:
                trade.update({
                    "stop_loss": initial_candidate,
                    "paper_adaptive_initial_stop_distance": round(adaptive_initial_distance, 8),
                    "paper_adaptive_initial_adaptation": {
                        key: value for key, value in initial_adaptive.items()
                        if key != "available"
                    },
                    "paper_adaptive_initial_stop_updated_at": datetime.now().astimezone().isoformat(
                        timespec="milliseconds"
                    ),
                    "stop_loss_stage": "ADAPTIVE_INITIAL",
                })
                return initial_candidate
            return None

        raw_stop = (
            high_water - gap_distance
            if side == "BUY"
            else high_water + gap_distance
        )
        candidate = self._round_paper_breakeven_stop(ticker, side, raw_stop)
        if candidate <= 0.0:
            return None
        if side == "BUY":
            if not (candidate > current_stop and candidate > entry and candidate < target):
                return None
        else:
            if not (candidate < current_stop and candidate < entry and candidate > target):
                return None

        trade.update({
            "stop_loss": candidate,
            "paper_trailing_armed": True,
            "paper_trailing_stop_price": candidate,
            "paper_trailing_high_water_price": high_water,
            "paper_trailing_arm_r": arm_r,
            "paper_trailing_distance_r": distance_r,
            "paper_trailing_armed_timestamp": (
                trade.get("paper_trailing_armed_timestamp")
                or datetime.now().astimezone().isoformat(timespec="milliseconds")
            ),
            "paper_trailing_updated_timestamp": datetime.now().astimezone().isoformat(
                timespec="milliseconds"
            ),
            "paper_trailing_favorable_r_at_update": round(high_water_r, 4),
            "paper_trailing_adaptive_gap_distance": round(gap_distance, 8),
            "paper_trailing_adaptation": {
                key: value for key, value in adaptive.items()
                if key != "available"
            },
            "stop_loss_stage": "TRAILING",
        })
        return candidate

    async def _hydrate_stop_loss_cooldown(
        self,
        db: DBManager,
        ticker: str,
        side: str,
        *,
        now_monotonic: float | None = None,
        now_wall: datetime | None = None,
    ) -> tuple[int, float]:
        """Restore same-session stop history from the persisted closed-trade journal.

        In-memory cooldowns alone disappear on process restart. Hydration is
        fail-closed: if the journal cannot be read, the caller must not open a
        PAPER position while the recent-stop state is unknown.
        """
        symbol = str(ticker or "").strip().upper().split("@")[0]
        direction = str(side or "").strip().upper()
        if not symbol or direction not in {"BUY", "SELL", "ANY"}:
            raise ValueError("Некорректный тикер/направление для восстановления loss cooldown.")
        if direction == "ANY" and not self.paper_mode:
            raise ValueError("Ticker-wide loss circuit is PAPER-only.")
        key = (symbol, direction)
        repeat_window = (
            max(60.0, _finite_or_default(getattr(self, "paper_ticker_loss_window_sec", 1800.0), 1800.0))
            if direction == "ANY" else self.repeat_stop_window_sec
        )
        repeat_limit = (
            max(2, int(_finite_or_default(getattr(self, "paper_ticker_loss_limit", 2), 2.0)))
            if direction == "ANY" else self.repeat_stop_limit
        )
        repeated_cooldown_sec = (
            max(60.0, _finite_or_default(getattr(self, "paper_ticker_loss_cooldown_sec", 1800.0), 1800.0))
            if direction == "ANY" else self.repeat_stop_cooldown_sec
        )
        if key in self._hydrated_stop_loss_keys:
            remaining = max(0.0, self._ticker_cooldowns.get(key, 0.0) - (
                time.monotonic() if now_monotonic is None else float(now_monotonic)
            ))
            return len(self._recent_stop_losses.get(key, ())), remaining

        getter = getattr(db, "get_all_daily_trades", None)
        if not callable(getter):
            raise RuntimeError("DBManager не предоставляет полный журнал для восстановления STOP_LOSS cooldown.")
        rows = await getter()
        if not isinstance(rows, Mapping):
            raise RuntimeError("Полный журнал сделок имеет некорректный формат; STOP_LOSS cooldown не восстановлен.")

        moscow_tz = timezone(timedelta(hours=3), name="MSK")
        session_now = (now_wall or datetime.now(moscow_tz)).astimezone(moscow_tz).replace(tzinfo=None)
        now_mono = time.monotonic() if now_monotonic is None else float(now_monotonic)
        recent_ages: list[float] = []
        expected_mode = "PAPER" if self.paper_mode else "LIVE"
        for order_id, trade in rows.items():
            if not isinstance(trade, Mapping):
                continue
            if str(trade.get("status", "")).strip().upper() != "CLOSED":
                continue
            mode = str(trade.get("mode", "")).strip().upper()
            if mode and mode != expected_mode:
                continue
            trade_ticker = str(trade.get("ticker") or "").strip().upper().split("@")[0]
            trade_side = str(trade.get("side") or "").strip().upper()
            reason = str(trade.get("exit_reason") or trade.get("close_reason") or "").strip().upper()
            if trade_ticker != symbol or (direction != "ANY" and trade_side != direction):
                continue
            is_adverse_exit = reason == "STOP_LOSS"
            if reason == "SIGNAL_REVERSAL":
                raw_net = trade.get("pnl", trade.get("net_pnl"))
                try:
                    reversal_net = float(raw_net)
                except (TypeError, ValueError, OverflowError):
                    reversal_net = math.nan
                if not math.isfinite(reversal_net):
                    raise RuntimeError(
                        f"SIGNAL_REVERSAL {order_id} по {symbol}/{direction} не содержит "
                        "достоверный net PnL; повторный вход заблокирован до проверки журнала."
                    )
                is_adverse_exit = reversal_net < 0.0
            if not is_adverse_exit:
                continue

            raw_timestamp = (
                trade.get("exit_timestamp") or trade.get("closed_at")
                or trade.get("timestamp") or trade.get("exit_time")
            )
            if not raw_timestamp:
                raise RuntimeError(
                    f"Убыточное закрытие {order_id} по {symbol}/{direction} не содержит времени; "
                    "повторный вход заблокирован до проверки журнала."
                )
            try:
                parsed = datetime.fromisoformat(str(raw_timestamp).replace("Z", "+00:00"))
                if parsed.tzinfo is not None:
                    parsed = parsed.astimezone(moscow_tz).replace(tzinfo=None)
                # Match RiskManager: a stop from the previous Moscow trading
                # date does not carry its cooldown into the next session.
                if parsed.date() != session_now.date():
                    continue
                age = (session_now - parsed).total_seconds()
            except (TypeError, ValueError, OverflowError) as exc:
                raise RuntimeError(
                    f"Некорректное время убыточного закрытия {order_id} по {symbol}/{direction}; "
                    "повторный вход заблокирован до проверки журнала."
                ) from exc
            if age < -2.0:
                raise RuntimeError(
                    f"Время убыточного закрытия {order_id} по {symbol}/{direction} находится в будущем; "
                    "повторный вход заблокирован."
                )
            if 0.0 <= age <= repeat_window:
                recent_ages.append(max(0.0, age))

        # Merge in-memory stop events with the journal. A close can register its
        # cooldown just before its Redis write completes; replacing local history
        # with an immediately-read journal snapshot would otherwise erase it.
        history_times: list[float] = []
        for raw_monotonic in self._recent_stop_losses.get(key, ()):
            try:
                stamp = float(raw_monotonic)
            except (TypeError, ValueError, OverflowError):
                continue
            if math.isfinite(stamp) and now_mono - repeat_window <= stamp <= now_mono + 0.5:
                history_times.append(stamp)
        for age in recent_ages:
            stamp = now_mono - age
            if not any(abs(stamp - existing) <= 0.25 for existing in history_times):
                history_times.append(stamp)
        history_times.sort()
        history = deque(history_times)
        self._recent_stop_losses[key] = history
        cooldown = 0.0
        remaining = 0.0
        if history:
            recent_count = len(history)
            cooldown = (
                repeated_cooldown_sec
                if recent_count >= repeat_limit
                else (0.0 if direction == "ANY" else self.stop_loss_cooldown_sec)
            )
            latest_stop_monotonic = history[-1]
            until = max(
                latest_stop_monotonic + cooldown,
                float(self._ticker_cooldowns.get(key, 0.0) or 0.0),
            )
            if until > now_mono:
                self._ticker_cooldowns[key] = until
                remaining = until - now_mono
            else:
                self._ticker_cooldowns.pop(key, None)
        else:
            recent_count = 0
            self._ticker_cooldowns.pop(key, None)
        self._hydrated_stop_loss_keys.add(key)
        logger.info(
            "[REENTRY LOSS COOLDOWN HYDRATION] ticker=%s side=%s mode=%s recent_loss_exits=%d window=%.0fs "
            "cooldown=%.0fs remaining=%.1fs source=closed_trade_journal+memory",
            symbol, direction, expected_mode, recent_count,
            self.repeat_stop_window_sec, cooldown, remaining,
        )
        return recent_count, remaining

    def _register_paper_ticker_loss_cooldown(
        self, ticker: str, *, now: float | None = None
    ) -> tuple[int, float]:
        """Pause both directions after repeated net losses on one PAPER instrument."""
        if not getattr(self, "paper_mode", False):
            return 0, 0.0
        current = time.monotonic() if now is None else float(now)
        symbol = str(ticker or "").strip().upper().split("@")[0]
        if not symbol:
            return 0, 0.0
        key = (symbol, "ANY")
        window = max(60.0, _finite_or_default(
            getattr(self, "paper_ticker_loss_window_sec", 1800.0), 1800.0
        ))
        limit = max(2, int(_finite_or_default(
            getattr(self, "paper_ticker_loss_limit", 2), 2.0
        )))
        cooldown_sec = max(60.0, _finite_or_default(
            getattr(self, "paper_ticker_loss_cooldown_sec", 1800.0), 1800.0
        ))
        history = self._recent_stop_losses.setdefault(key, deque())
        cutoff = current - window
        while history and history[0] < cutoff:
            history.popleft()
        history.append(current)
        remaining = 0.0
        if len(history) >= limit:
            until = max(current + cooldown_sec, float(self._ticker_cooldowns.get(key, 0.0) or 0.0))
            self._ticker_cooldowns[key] = until
            remaining = max(0.0, until - current)
            logger.warning(
                "[PAPER TICKER LOSS CIRCUIT] ticker=%s losses=%d window=%.0fs cooldown=%.0fs; "
                "both BUY and SELL re-entries paused.",
                symbol, len(history), window, remaining,
            )
        return len(history), remaining

    def _register_stop_loss_cooldown(
        self, ticker: str, side: str, *, now: float | None = None
    ) -> tuple[float, int]:
        """Apply same-side stop protection and a separate PAPER ticker-wide loss circuit."""
        current = time.monotonic() if now is None else float(now)
        key = (str(ticker).strip().upper().split("@")[0], str(side).strip().upper())
        history = self._recent_stop_losses.setdefault(key, deque())
        cutoff = current - self.repeat_stop_window_sec
        while history and history[0] < cutoff:
            history.popleft()
        history.append(current)
        repeated = len(history) >= self.repeat_stop_limit
        cooldown = self.repeat_stop_cooldown_sec if repeated else self.stop_loss_cooldown_sec
        if cooldown > 0.0:
            self._ticker_cooldowns[key] = current + cooldown
        if getattr(self, "paper_mode", False):
            self._register_paper_ticker_loss_cooldown(key[0], now=current)
        return cooldown, len(history)

    @staticmethod
    def _simulate_paper_depth_fill(
        levels: object,
        requested_lots: int,
        lot_size: int,
        size_unit: str,
        max_participation_pct: float,
    ) -> dict[str, Any] | None:
        """Simulate a conservative top-to-deeper-book fill when size units are known.

        Finam support confirms row sizes are integer exchange lots; convert each level to shares once.
        """
        unit = str(size_unit or "").strip().lower()
        if unit not in {"shares", "lots"}:
            return None
        requested = max(0, int(requested_lots))
        lot = max(1, int(lot_size))
        participation = min(100.0, max(1.0, _finite_or_default(max_participation_pct, 100.0)))
        if requested <= 0 or not isinstance(levels, (list, tuple)):
            return {"filled_lots": 0, "filled_shares": 0, "requested_shares": requested * lot,
                    "average_price": 0.0, "levels_used": 0, "fill_ratio": 0.0}

        remaining_shares = requested * lot
        filled_shares = 0
        filled_notional = 0.0
        levels_used = 0
        for level in levels:
            if isinstance(level, Mapping):
                raw_price = level.get("price")
                raw_size = level.get("size", level.get("quantity"))
            elif isinstance(level, (list, tuple)) and len(level) >= 2:
                raw_price, raw_size = level[0], level[1]
            else:
                continue
            level_price = _finite_or_default(raw_price, 0.0)
            level_size = _finite_or_default(raw_size, -1.0)
            if (
                level_price <= 0.0 or level_size <= 0.0
                or not math.isfinite(level_size)
                or not float(level_size).is_integer()
            ):
                continue
            available_shares = int(level_size) * lot if unit == "lots" else int(level_size)
            participation_shares = int(math.floor(available_shares * participation / 100.0))
            fillable_lots = participation_shares // lot
            level_fill_shares = min(remaining_shares, fillable_lots * lot)
            if level_fill_shares <= 0:
                continue
            filled_shares += level_fill_shares
            filled_notional += level_fill_shares * level_price
            remaining_shares -= level_fill_shares
            levels_used += 1
            if remaining_shares <= 0:
                break

        average_price = filled_notional / filled_shares if filled_shares > 0 else 0.0
        return {
            "filled_lots": filled_shares // lot,
            "filled_shares": filled_shares,
            "requested_shares": requested * lot,
            "average_price": average_price,
            "levels_used": levels_used,
            "fill_ratio": filled_shares / (requested * lot) if requested > 0 else 0.0,
        }

    def _capture_paper_exit_trigger(
        self,
        ticker: str,
        trade: TradeRecord,
        observed_price: float,
        *,
        source: str,
        market_timestamp: object = None,
    ) -> str:
        """Latch the first SL/TP trigger independently from executable BBO availability."""
        existing = str(trade.get("pending_exit_reason") or "").upper()
        if existing in PAPER_EXIT_TERMINAL_REASONS:
            return existing
        side = str(trade.get("side", "BUY")).upper()
        entry = _finite_or_default(trade.get("entry_price"), 0.0)
        if side not in {"BUY", "SELL"} or entry <= 0.0:
            return ""
        stop = _finite_or_default(trade.get("stop_loss"), entry * (0.995 if side == "BUY" else 1.005))
        target = _finite_or_default(trade.get("take_profit"), entry * (1.015 if side == "BUY" else 0.985))
        price = _finite_or_default(observed_price, 0.0)
        if price <= 0.0:
            return ""
        if side == "BUY":
            reason = "STOP_LOSS" if price <= stop else "TAKE_PROFIT" if price >= target else ""
            trigger_price = stop if reason == "STOP_LOSS" else target
        else:
            reason = "STOP_LOSS" if price >= stop else "TAKE_PROFIT" if price <= target else ""
            trigger_price = stop if reason == "STOP_LOSS" else target
        if not reason:
            return ""
        now = datetime.now().astimezone()
        trade.update({
            "pending_exit_reason": reason,
            "pending_exit_trigger_price": trigger_price,
            "exit_trigger_source": str(source or "UNKNOWN").upper(),
            "exit_trigger_observed_price": price,
            "exit_trigger_timestamp": now.isoformat(timespec="milliseconds"),
            "exit_trigger_monotonic": time.monotonic(),
            "exit_trigger_market_timestamp": str(market_timestamp) if market_timestamp not in (None, "") else None,
            "exit_trigger_wait_logged": False,
        })
        logger.warning(
            "🚨 [PAPER EXIT TRIGGER] %s %s: %s; source=%s observed=%.6f trigger=%.6f; "
            "закрытие ожидает свежую исполнимую сторону BBO.",
            ticker, side, reason, str(source or "UNKNOWN").upper(), price, trigger_price,
        )
        recorder = getattr(self, "paper_exit_event_recorder", None)
        if callable(recorder):
            try:
                executable_quote = self._latest_fresh_exit_quote(ticker, side)
                recorder(ticker, trade, executable_quote)
            except Exception as recorder_exc:
                logger.warning(
                    "[PAPER BBO REPLAY] failed to record exit trigger for %s: %s",
                    ticker, recorder_exc,
                )
        return reason

    # ------------------------------------------------------------------
    # 3️⃣  EXECUTE_ORDER (Единая точка входа исполнения)
    # ------------------------------------------------------------------
    async def execute_order(
        self,
        ticker: str,
        lots: int,
        side: str,
        price: float,
        client_id: str,
        db: DBManager,
        ai_analysis: TradeRecord,
    ) -> TradeRecord:
        """Единая точка входа; PAPER-позиция создаётся только после успешной записи в журнал."""
        ticker = str(ticker).strip().upper().split("@")[0]
        side = str(side).strip().upper()
        lot_multiplier = self._lot_multiplier_for(ticker)
        reserved_ticker = False

        try:
            if self._maintenance_active:
                return {
                    "status": "SKIPPED",
                    "message": self._maintenance_reason or "PAPER-торговля приостановлена для обслуживания сессии.",
                }
            if lot_multiplier <= 0:
                return {
                    "status": "SKIPPED",
                    "message": (
                        f"биржевой lot_size для {ticker} не подтверждён; "
                        "новая PAPER-позиция не создаётся."
                    ),
                }
            if side not in {"BUY", "SELL"}:
                return {"status": "FAILED", "message": f"Недопустимая сторона сделки: {side}"}
            if int(lots) <= 0 or float(price) <= 0:
                return {"status": "FAILED", "message": "Количество лотов и цена должны быть положительными."}
            lots = int(lots)
            requested_lots = lots
            price = float(price)
            signal_reference_price = price

            if ai_analysis.get("final_decision", "HOLD").upper() == "HOLD":
                return {"status": "SKIPPED", "message": "AI Decision is HOLD"}

            session_allowed, session_message, _session_state = await self._check_entry_session(ticker)
            if not session_allowed:
                logger.warning(
                    "⛔ [ENTRY SESSION GUARD] %s %s: вход запрещён — %s.",
                    side, ticker, session_message,
                )
                return {"status": "SKIPPED", "message": f"ENTRY_SESSION_BLOCK: {session_message}"}
            logger.info(
                "🕒 [ENTRY SESSION GUARD] %s: вход разрешён; %s; cutoff=%.1f мин.",
                ticker, session_message, self._entry_cutoff_minutes(),
            )

            entry_bbo: BBOExitQuote | None = None
            paper_depth_fill: dict[str, Any] | None = None
            entry_bbo_wait_attempts = 0
            if self.paper_mode:
                # LLM inference can consume the quote TTL. Wait briefly for the
                # next coherent ORDER_BOOK confirmation; never relax freshness.
                wait_sec = _finite_or_default(
                    os.getenv("PILUITUS_PAPER_ENTRY_BBO_WAIT_SEC", "1.0"), 1.0
                )
                wait_sec = min(2.0, max(0.0, wait_sec))
                deadline = time.monotonic() + wait_sec
                while True:
                    entry_bbo = self._latest_fresh_entry_quote(ticker, side)
                    if entry_bbo is not None:
                        break
                    remaining = deadline - time.monotonic()
                    if remaining <= 0.0:
                        break
                    entry_bbo_wait_attempts += 1
                    await asyncio.sleep(min(0.05, remaining))

                if entry_bbo is None:
                    diagnostic = self._paper_entry_bbo_diagnostic(ticker)
                    message = (
                        "BBO_ENTRY_BLOCK: нет пригодного двустороннего BBO (свежесть/спред) для PAPER-входа; "
                        f"ожидание={wait_sec:.2f}s; {diagnostic}. Позиция не открыта."
                    )
                    logger.warning("🧱 [PAPER BBO ENTRY BLOCK] %s %s: %s", side, ticker, message)
                    return {"status": "SKIPPED", "message": message}
                if entry_bbo_wait_attempts:
                    logger.info(
                        "🔄 [PAPER BBO ENTRY RETRY] %s %s: свежий двусторонний BBO получен "
                        "после %d проверок; bid_age=%.3fs ask_age=%.3fs limit=%.3fs.",
                        side, ticker, entry_bbo_wait_attempts,
                        float(entry_bbo["bid_age_sec"]), float(entry_bbo["ask_age_sec"]),
                        float(entry_bbo["max_age_sec"]),
                    )
                entry_mid = (
                    _finite_or_default(entry_bbo.get("bid"), 0.0)
                    + _finite_or_default(entry_bbo.get("ask"), 0.0)
                ) / 2.0
                book_age = _finite_or_default(entry_bbo.get("order_book_age_sec"), math.inf)
                book_max_age = min(5.0, max(0.25, _finite_or_default(entry_bbo.get("max_age_sec"), 2.0)))
                if not bool(entry_bbo.get("order_book_valid")) or not math.isfinite(book_age) or book_age < 0.0 or book_age > book_max_age:
                    message = (
                        "PAPER_ORDER_BOOK_ENTRY_BLOCK: подтверждённый свежий стакан отсутствует "
                        f"(valid={bool(entry_bbo.get('order_book_valid'))}, age={book_age:.2f}s, "
                        f"limit={book_max_age:.2f}s)."
                    )
                    logger.warning("🧱 [PAPER ORDER_BOOK ENTRY BLOCK] %s %s: %s", side, ticker, message)
                    return {"status": "BLOCKED", "message": message}

                spread_atr_ok, spread_atr_reason = validate_spread_to_atr(
                    {
                        "bar_atr_periods": ai_analysis.get("atr_periods_at_entry", 0),
                        "bar_atr_age_sec": ai_analysis.get("atr_age_sec_at_entry", -1.0),
                    },
                    spread_pct=_finite_or_default(entry_bbo.get("spread_pct"), math.inf),
                    atr_value=_finite_or_default(ai_analysis.get("atr_at_entry"), 0.0),
                    reference_price=entry_mid,
                    require_atr=True,
                )
                if not spread_atr_ok:
                    message = f"SPREAD_ATR_ENTRY_BLOCK: {spread_atr_reason}"
                    logger.warning("🧱 [PAPER SPREAD/ATR BLOCK] %s %s: %s", side, ticker, message)
                    return {"status": "BLOCKED", "message": message}

                atr_for_costs = _finite_or_default(ai_analysis.get("atr_at_entry"), 0.0)
                atr_pct_for_costs = (
                    atr_for_costs / entry_mid * 100.0
                    if entry_mid > 0.0 and atr_for_costs > 0.0 else 0.0
                )
                try:
                    max_cost_to_atr = float(os.getenv("PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO", "0.50"))
                except (TypeError, ValueError, OverflowError):
                    max_cost_to_atr = 0.50
                entry_economics = validate_entry_economics(
                    side=side,
                    bid=_finite_or_default(entry_bbo.get("bid"), 0.0),
                    ask=_finite_or_default(entry_bbo.get("ask"), 0.0),
                    commission_pct_per_side=self.paper_commission_pct,
                    slippage_bps_per_side=self.paper_slippage_bps,
                    atr_pct=atr_pct_for_costs,
                    max_cost_to_atr_ratio=max_cost_to_atr,
                )
                cost_model_status = str(entry_economics.get("cost_model_status", "UNKNOWN"))
                if (
                    not entry_economics.get("available")
                    or cost_model_status != "CONFIGURED"
                    or not entry_economics.get("eligible")
                ):
                    if cost_model_status != "CONFIGURED":
                        block_reason = (
                            "INCOMPLETE_COST_MODEL: задайте обоснованное ненулевое "
                            "PILUITUS_PAPER_SLIPPAGE_BPS; PAPER-вход с нулевым допущением запрещён"
                        )
                    else:
                        block_reason = str(entry_economics.get("reason", "ENTRY_ECONOMICS_UNAVAILABLE"))
                    limit_value = _finite_or_default(
                        entry_economics.get("max_cost_to_atr_ratio", max_cost_to_atr),
                        max_cost_to_atr,
                    )
                    message = (
                        "PAPER_ENTRY_COST_BLOCK: round-trip издержки слишком велики, "
                        "не измерены или модель неполная "
                        f"(status={cost_model_status}, cost/ATR={entry_economics.get('cost_to_atr_ratio')}, "
                        f"limit={limit_value:.2f}, reason={block_reason})."
                    )
                    logger.warning("🧱 [PAPER ENTRY ECONOMICS BLOCK] %s %s: %s", side, ticker, message)
                    return {"status": "BLOCKED", "message": message}
                logger.info(
                    "[PAPER ENTRY ECONOMICS] %s %s cost/ATR=%.3f limit=%.2f "
                    "breakeven_move=%.4f%% cost_model=%s.",
                    side, ticker,
                    float(entry_economics["cost_to_atr_ratio"]),
                    float(entry_economics["max_cost_to_atr_ratio"]),
                    float(entry_economics["minimum_favorable_move_pct"]),
                    entry_economics.get("cost_model_status", "UNKNOWN"),
                )

                executable_price = _finite_or_default(entry_bbo.get("executable_price"), 0.0)
                if executable_price <= 0.0:
                    return {"status": "SKIPPED", "message": "Некорректная исполнимая цена BBO для PAPER-входа."}
                if self.paper_book_size_unit in {"shares", "lots"}:
                    depth_key = "ask_levels" if side == "BUY" else "bid_levels"
                    paper_depth_fill = self._simulate_paper_depth_fill(
                        entry_bbo.get(depth_key, []),
                        lots,
                        lot_multiplier,
                        self.paper_book_size_unit,
                        self.paper_max_book_participation_pct,
                    )
                    if not paper_depth_fill or int(paper_depth_fill.get("filled_lots", 0)) <= 0:
                        return {
                            "status": "SKIPPED",
                            "message": (
                                "PAPER_DEPTH_FILL_BLOCK: подтверждённой глубины недостаточно "
                                "для минимального лота при заданной доле участия."
                            ),
                        }
                    filled_lots = int(paper_depth_fill["filled_lots"])
                    if filled_lots < lots:
                        logger.warning(
                            "🧩 [PAPER PARTIAL ENTRY] %s %s: requested=%d lots, filled=%d lots "
                            "(%.1f%%); depth_unit=%s participation=%.1f%% levels=%d.",
                            ticker, side, lots, filled_lots,
                            float(paper_depth_fill["fill_ratio"]) * 100.0,
                            self.paper_book_size_unit, self.paper_max_book_participation_pct,
                            int(paper_depth_fill["levels_used"]),
                        )
                    lots = filled_lots
                    executable_price = _finite_or_default(paper_depth_fill.get("average_price"), executable_price)
                price = self._apply_paper_slippage(executable_price, side)
                entry_bid_value = _finite_or_default(entry_bbo.get("bid"), 0.0)
                entry_ask_value = _finite_or_default(entry_bbo.get("ask"), 0.0)
                atr_at_entry_value = _finite_or_default(ai_analysis.get("atr_at_entry"), 0.0)
                atr_periods_value = int(_finite_or_default(ai_analysis.get("atr_periods_at_entry"), 0.0))
                if atr_at_entry_value > 0.0 and atr_periods_value > 0:
                    refreshed_sl, refreshed_tp = self.calculate_atr_stop(
                        ticker, price, side,
                        atr_value=atr_at_entry_value,
                        atr_periods=atr_periods_value,
                        bid=entry_bid_value,
                        ask=entry_ask_value,
                    )
                    if refreshed_sl <= 0.0 or refreshed_tp <= 0.0:
                        return {
                            "status": "SKIPPED",
                            "message": "Не удалось пересчитать ATR-уровни от фактической цены PAPER-входа.",
                        }
                    ai_analysis["stop_loss"] = refreshed_sl
                    ai_analysis["take_profit"] = refreshed_tp
                ai_analysis["entry_bid"] = entry_bid_value
                ai_analysis["entry_ask"] = entry_ask_value
                ai_analysis["entry_spread_pct"] = _finite_or_default(entry_bbo.get("spread_pct"), 0.0)
                ai_analysis["entry_bbo_age_sec"] = max(
                    _finite_or_default(entry_bbo.get("bid_age_sec"), math.inf),
                    _finite_or_default(entry_bbo.get("ask_age_sec"), math.inf),
                )

            # Validate the final SL/TP from the executable entry before reserving portfolio risk.
            stop_loss = _finite_or_default(ai_analysis.get("stop_loss"), 0.0)
            take_profit = _finite_or_default(ai_analysis.get("take_profit"), 0.0)
            valid_levels = (
                stop_loss > 0 and take_profit > 0
                and ((side == "BUY" and stop_loss < price < take_profit)
                     or (side == "SELL" and take_profit < price < stop_loss))
            )
            if not valid_levels:
                stop_loss, take_profit = self.calculate_atr_stop(ticker, price, side)
            valid_levels = (
                stop_loss > 0 and take_profit > 0
                and ((side == "BUY" and stop_loss < price < take_profit)
                     or (side == "SELL" and take_profit < price < stop_loss))
            )
            if not valid_levels:
                return {
                    "status": "SKIPPED",
                    "message": "Недостаточно подтверждённой M1-истории для расчёта ATR; позиция не открыта.",
                }
            ai_analysis["stop_loss"] = stop_loss
            ai_analysis["take_profit"] = take_profit

            # Restore same-side stop pauses after a process restart. Never bypass
            # the guard if the persisted close journal cannot be read reliably.
            if self.paper_mode:
                try:
                    await self._hydrate_stop_loss_cooldown(db, ticker, side)
                    if self.paper_mode:
                        await self._hydrate_stop_loss_cooldown(db, ticker, "ANY")
                except Exception as cooldown_exc:
                    logger.error(
                        "[STOP COOLDOWN HYDRATION FAILED] %s %s: %s; PAPER-вход заблокирован.",
                        ticker, side, cooldown_exc,
                    )
                    return {
                        "status": "SKIPPED",
                        "message": f"STOP_COOLDOWN_STATE_UNKNOWN: {cooldown_exc}",
                    }

            # Atomically reserve both committed capital and downside to the final SL.
            pre_risk_lots = lots
            approved_lots, reservation_info = await self._reserve_order_size(
                ticker, lots, price, db, side=side, stop_loss=stop_loss
            )
            if approved_lots <= 0:
                # Keep a single-line console readable if many candidates hit the
                # same capital guard during a fast market.
                now_mono = time.monotonic()
                if now_mono - self._last_portfolio_guard_log_at >= 15.0:
                    logger.warning("🛑 [PORTFOLIO GUARD] Ордер %s %s заблокирован: %s", side, ticker, reservation_info)
                    self._last_portfolio_guard_log_at = now_mono
                return {"status": "SKIPPED", "message": reservation_info}
            if approved_lots != lots:
                logger.warning(
                    "🛡️ [PORTFOLIO GUARD] Размер %s %s сокращён: requested=%d lots, approved=%d lots; %s",
                    side, ticker, lots, approved_lots, reservation_info,
                )
            lots = approved_lots
            reserved_ticker = True

            # The validated SL/TP has already been included in the portfolio stop-risk reservation.
            logger.info("📊 [ATR ENFORCER] Уровни: SL=%s₽ TP=%s₽; %s", stop_loss, take_profit, reservation_info)
            if approved_lots != pre_risk_lots:
                logger.warning(
                    "📉 [POSITION SIZE FINAL] %s %s: before_risk=%d lots/%d shares; approved=%d lots/%d shares; notional=%.2f ₽; reduction_reason=PORTFOLIO_CAP; %s",
                    side, ticker, pre_risk_lots, pre_risk_lots * lot_multiplier,
                    approved_lots, approved_lots * lot_multiplier,
                    approved_lots * lot_multiplier * price, reservation_info,
                )
            else:
                logger.info(
                    "📐 [POSITION SIZE FINAL] %s %s: requested=approved=%d lots/%d shares; notional=%.2f ₽; %s",
                    side, ticker, approved_lots, approved_lots * lot_multiplier,
                    approved_lots * lot_multiplier * price, reservation_info,
                )

            # Recheck immediately before creating a PAPER position or sending a LIVE order.
            # This catches a session boundary crossed during inference/BBO/size preparation.
            session_allowed, session_message, _session_state = await self._check_entry_session(ticker)
            if not session_allowed:
                logger.warning(
                    "⛔ [ENTRY SESSION GUARD] %s %s: повторная проверка запретила вход — %s.",
                    side, ticker, session_message,
                )
                return {"status": "SKIPPED", "message": f"ENTRY_SESSION_BLOCK_RECHECK: {session_message}"}

            trade_resp: object | None = None
            if not self.paper_mode:
                if self.broker is None:
                    logger.error("🛑 Нативный брокер Finam не подключён.")
                    return {"status": "FAILED", "message": "Broker client is None"}
                trade_resp = await self.broker.place_order(ticker, lots, side, 0.0, client_id)
                if not trade_resp:
                    return {
                        "status": "FAILED",
                        "message": "Finam не подтвердил принятие заявки; позиция не зарегистрирована.",
                    }

            if self.paper_mode:
                order_id = f"PAPER_{int(datetime.now().timestamp() * 1000)}_{uuid4().hex[:8]}"
            else:
                # Broker SDK typing is intentionally treated as object: only a Mapping
                # response is accepted, and its ID is extracted by a guarded helper.
                if not isinstance(trade_resp, Mapping):
                    return {
                        "status": "FAILED",
                        "message": "Finam вернул пустой или некорректный ответ на заявку.",
                    }
                order_id = _extract_order_id(trade_resp)
            if not order_id:
                return {"status": "FAILED", "message": "В ответе Finam отсутствует ID заявки."}

            # Store an offset-aware entry instant so time-of-day cohorts and
            # chronological diagnostics never have to guess the machine timezone.
            now = datetime.now().astimezone()
            atr_at_entry = _finite_or_default(ai_analysis.get("atr_at_entry"), 0.0)
            try:
                atr_periods_at_entry = max(0, int(ai_analysis.get("atr_periods_at_entry", 0) or 0))
            except (TypeError, ValueError, OverflowError):
                atr_periods_at_entry = 0
            atr_multiplier_at_entry = _finite_or_default(
                ai_analysis.get("atr_multiplier", os.getenv("ATR_MULTIPLIER", "1.5")), 1.5
            )
            entry_bid = _finite_or_default(ai_analysis.get("entry_bid"), 0.0)
            entry_ask = _finite_or_default(ai_analysis.get("entry_ask"), 0.0)
            entry_spread_pct = _finite_or_default(ai_analysis.get("entry_spread_pct"), 0.0)
            entry_bbo_age_sec = _finite_or_default(ai_analysis.get("entry_bbo_age_sec"), 0.0)
            entry_notional = lots * lot_multiplier * price
            entry_commission = (entry_notional * self.paper_commission_pct / 100.0) if self.paper_mode else 0.0
            if entry_bbo is not None:
                entry_quote_size = _finite_or_default(
                    entry_bbo.get("ask_size") if side == "BUY" else entry_bbo.get("bid_size"), 0.0
                )
            else:
                entry_quote_size = 0.0
            entry_diagnostics = build_entry_execution_diagnostics(
                side=side,
                quantity=lots * lot_multiplier,
                fill_price=price,
                executable_bbo_price=(
                    entry_bbo.get("executable_price") if entry_bbo is not None else None
                ),
                bid=entry_bid,
                ask=entry_ask,
                bid_age_sec=(
                    entry_bbo.get("bid_age_sec") if entry_bbo is not None else None
                ),
                ask_age_sec=(
                    entry_bbo.get("ask_age_sec") if entry_bbo is not None else None
                ),
                atr=atr_at_entry,
                signal_reference_price=signal_reference_price,
                depth_vwap=(
                    paper_depth_fill.get("average_price")
                    if isinstance(paper_depth_fill, Mapping) else None
                ),
            )
            # Finam's protobuf exposes buy_size/sell_size as decimals, but the
            # documented schema does not specify whether these quantities are
            # shares or lots. Keep the raw value for diagnostics; do not report a
            # fabricated percentage coverage or use it as a fill constraint.
            stop_distance_abs = abs(price - stop_loss)
            trade_log = {
                "id": order_id,
                "status": "OPEN",
                "mode": "PAPER" if self.paper_mode else "LIVE",
                "paper_execution_model": (
                    "BBO_DEPTH_PARTIAL_ENTRY_V1"
                    if self.paper_mode and self.paper_book_size_unit in {"shares", "lots"}
                    else "BBO_V8" if self.paper_mode else None
                ),
                "paper_fill_assumption": (
                    "DEPTH_LIMITED_PARTIAL_ENTRY_FULL_BBO_EXIT"
                    if self.paper_mode and self.paper_book_size_unit in {"shares", "lots"}
                    else "FULL_FILL_AT_TOP_OF_BOOK_DEPTH_UNIT_UNCONFIRMED" if self.paper_mode else None
                ),
                "entry_requested_lots": requested_lots if self.paper_mode else None,
                "entry_filled_lots": lots if self.paper_mode else None,
                "entry_fill_ratio": round(lots / requested_lots, 4) if self.paper_mode and requested_lots > 0 else None,
                "entry_depth_fill_vwap": (
                    round(float(paper_depth_fill["average_price"]), 6)
                    if self.paper_mode and paper_depth_fill is not None else None
                ),
                "entry_depth_levels_used": (
                    int(paper_depth_fill["levels_used"])
                    if self.paper_mode and paper_depth_fill is not None else None
                ),
                "session_id": self.session_id,
                "bbo_replay_session_id": str(
                    getattr(self, "bbo_replay_session_id", "") or ""
                ) or None,
                **_decision_attribution_fields(ai_analysis),
                "ticker": ticker,
                "entry_time": now.strftime("%H:%M:%S"),
                "entry_timestamp": now.isoformat(timespec="milliseconds"),
                "entry_time_epoch": now.timestamp(),
                "entry_price": price,
                "current_price": price,
                "side": side,
                "lots": lots,
                "volume": lots * lot_multiplier,  # число акций, не число лотов
                "lot_size": lot_multiplier,
                "notional_entry_rub": round(entry_notional, 2),
                "planned_risk_rub": round(
                    self._stop_risk_with_costs(price, stop_loss, lots * lot_multiplier, side), 2
                ),
                "entry_commission_rub": round(entry_commission, 4),
                # Preserve the initial position size for later partial-exit
                # accounting. At entry, the accepted lots are the original size.
                "original_volume": int(lots * lot_multiplier),
                "original_lots": int(lots),
                "commission_pct_per_side": self.paper_commission_pct if self.paper_mode else 0.0,
                "paper_slippage_bps": self.paper_slippage_bps if self.paper_mode else 0.0,
                "entry_executable_side": entry_bbo.get("executable_side") if entry_bbo is not None else None,
                "entry_top_size_raw": entry_quote_size,
                "entry_exit_top_size_raw": _finite_or_default(
                    entry_bbo.get("bid_size") if side == "BUY" else entry_bbo.get("ask_size"),
                    0.0,
                ) if entry_bbo is not None else 0.0,
                "entry_exit_top_size_unit": (
                    self.paper_book_size_unit
                    if self.paper_mode and self.paper_book_size_unit in {"shares", "lots"}
                    else "FINAM_UNCONFIRMED"
                ),
                "entry_top_size_unit": (
                    self.paper_book_size_unit
                    if self.paper_mode and self.paper_book_size_unit in {"shares", "lots"}
                    else "FINAM_UNCONFIRMED"
                ),
                "entry_depth_units_note": (
                    "Finam support confirms MOEX ORDER_BOOK sizes are exchange lots; execution converts lots to shares with instrument lot_size."
                    if self.paper_mode and self.paper_book_size_unit in {"shares", "lots"}
                    else "Finam ORDER_BOOK size unit is not confirmed; raw quantity is informational only."
                ),
                "stop_loss": stop_loss,
                "initial_stop_loss": stop_loss,
                "take_profit": take_profit,
                "paper_breakeven_enabled": bool(
                    self.paper_mode and self.paper_breakeven_enabled
                ),
                "paper_breakeven_arm_r": self.paper_breakeven_arm_r,
                "paper_breakeven_arm_buffer_r": self.paper_breakeven_arm_buffer_r,
                "paper_breakeven_armed": False,
                "paper_breakeven_stop_price": None,
                "paper_breakeven_raw_stop_price": None,
                "paper_breakeven_armed_timestamp": None,
                "paper_trailing_enabled": bool(self.paper_mode and self.paper_trailing_enabled),
                "paper_trailing_arm_r": self.paper_trailing_arm_r,
                "paper_trailing_distance_r": self.paper_trailing_distance_r,
                "paper_trailing_armed": False,
                "paper_trailing_stop_price": None,
                "paper_trailing_high_water_price": price,
                "paper_trailing_armed_timestamp": None,
                "paper_trailing_updated_timestamp": None,
                "paper_trailing_favorable_r_at_update": None,
                "stop_loss_stage": "INITIAL",
                "atr_at_entry": atr_at_entry,
                "atr_periods_at_entry": atr_periods_at_entry,
                "atr_multiplier": atr_multiplier_at_entry,
                "stop_distance_rub": round(stop_distance_abs, 6),
                "stop_distance_pct": round(stop_distance_abs / price * 100.0, 6),
                "stop_distance_atr": round(stop_distance_abs / atr_at_entry, 4) if atr_at_entry > 0.0 else None,
                "entry_bid": entry_bid,
                "entry_ask": entry_ask,
                "entry_spread_pct": entry_spread_pct,
                "entry_bbo_age_sec": entry_bbo_age_sec,
                **entry_diagnostics,
                "max_favorable_excursion_pct": 0.0,
                "max_adverse_excursion_pct": 0.0,
                "max_favorable_excursion_r": 0.0,
                "max_adverse_excursion_r": 0.0,
                "max_favorable_excursion_rub": 0.0,
                "max_adverse_excursion_rub": 0.0,
                "max_favorable_bbo_excursion_pct": 0.0,
                "max_adverse_bbo_excursion_pct": 0.0,
                "max_favorable_bbo_excursion_rub": 0.0,
                "max_adverse_bbo_excursion_rub": 0.0,
                "shadow_be_enabled": self.shadow_be_enabled,
                "shadow_be_arm_r": self.shadow_be_arm_r,
                "shadow_be_armed": False,
                "shadow_be_triggered": False,
                "shadow_be_trigger_price": None,
                "shadow_be_trigger_timestamp": None,
                "shadow_be_trigger_bbo_price": None,
                "shadow_be_estimated_net_pnl_rub": None,
                "shadow_be_favorable_r_at_arm": None,
                "pnl": 0.0,
                "pnl_percent": 0.0,
                "final_outcome": "PENDING",
                "tactic_opinion": ai_analysis.get("tactic_opinion", ""),
                "critic_opinion": ai_analysis.get("critic_opinion", ""),
                "confidence_score": ai_analysis.get("confidence_score", 100),
            }

            # PAPER entry commit and emergency-close latch share the portfolio
            # lock. If a panic close starts while an entry is being prepared, the
            # uncommitted entry is rejected; if persistence has begun, the close
            # waits until the position is visible in paper_positions.
            if self.paper_mode:
                async with self._portfolio_lock:
                    if self._maintenance_active:
                        return {
                            "status": "SKIPPED",
                            "message": (
                                self._maintenance_reason
                                or "PAPER-вход отменён: запущено экстренное закрытие."
                            ),
                        }
                    await db.log_trade(order_id, trade_log)
                    self.paper_positions[ticker] = trade_log
            else:
                # A LIVE broker fill must always be journaled, even if a PAPER-only
                # maintenance flag changes while the broker response is in flight.
                await db.log_trade(order_id, trade_log)
            if self.paper_mode and entry_bbo is not None:
                logger.info(
                    "🧾 [PAPER FILL] %s %s: requested=%d lots, filled=%d lots; last_reference=%.4f, "
                    "executable_%s=%.4f, fill=%.4f, top_size_raw=%.2f unit=%s fill_model=%s, "
                    "commission=%.4f ₽, slippage=%.2f bps.",
                    ticker, side, requested_lots, lots, signal_reference_price,
                    str(entry_bbo.get("executable_side", "BBO")),
                    _finite_or_default(entry_bbo.get("executable_price"), 0.0), price,
                    entry_quote_size,
                    self.paper_book_size_unit if self.paper_book_size_unit in {"shares", "lots"} else "unconfirmed",
                    "CONFIRMED_DEPTH" if self.paper_book_size_unit in {"shares", "lots"} else "FULL_TOP_OF_BOOK_UNVERIFIED",
                    entry_commission, self.paper_slippage_bps,
                )
            logger.info("✅ [EXECUTION] Позиция %s по %s записана; mode=%s.",
                        order_id, ticker, trade_log["mode"])
            return {
                "status": "SUCCESS",
                "orderId": order_id,
                "requested_lots": requested_lots,
                "lots": lots,
                "shares": lots * lot_multiplier,
                "lot_size": lot_multiplier,
                "notional_entry_rub": trade_log["notional_entry_rub"],
                "entry_price": price,
                "entry_commission_rub": round(entry_commission, 4),
                "side": side,
                "ticker": ticker,
                "mode": trade_log["mode"],
            }

        except Exception as e:
            logger.error("❗ Критический сбой исполнения ордера по %s: %s", ticker, e, exc_info=True)
            return {"status": "FAILED", "message": str(e)}
        finally:
            if reserved_ticker:
                async with self._portfolio_lock:
                    self._opening_tickers.discard(ticker)
                    self._reserved_notional.pop(ticker, None)
                    self._reserved_stop_risk.pop(ticker, None)

    def monitor_open_paper_positions_once(self, db: DBManager) -> int:
        """Retry PAPER position monitoring when a fresh executable BBO is available.

        This watchdog is independent of QUOTES/ORDER_BOOK event scheduling. It
        never uses a stale mark as an exit price: positions are queued only after
        _latest_fresh_exit_quote() confirms the executable side for the position.
        """
        if (
            not bool(getattr(self, "paper_mode", False))
            or bool(getattr(self, "_maintenance_active", False))
        ):
            return 0

        positions = getattr(self, "paper_positions", {})
        if not isinstance(positions, Mapping) or not positions:
            return 0

        scheduled = 0
        for raw_ticker, raw_trade in list(positions.items()):
            trade = _as_string_mapping(raw_trade)
            if trade is None or str(trade.get("status", "")).upper() != "OPEN":
                continue

            side = str(trade.get("side", "")).strip().upper()
            if side not in {"BUY", "SELL"}:
                continue
            ticker = str(trade.get("ticker") or raw_ticker).strip().upper().split("@")[0]
            if not ticker:
                continue

            quote = self._latest_fresh_exit_quote(ticker, side)
            if not isinstance(quote, Mapping):
                # Never turn a stale mark into a simulated close. The watchdog
                # records retries in memory and escalates long-latched exits.
                now = time.monotonic()
                if isinstance(raw_trade, dict):
                    raw_trade["exit_watchdog_retry_count"] = (
                        int(_finite_or_default(raw_trade.get("exit_watchdog_retry_count"), 0.0)) + 1
                    )
                    raw_trade["exit_watchdog_last_check_at"] = datetime.now().astimezone().isoformat(
                        timespec="milliseconds"
                    )
                pending_reason = str(trade.get("pending_exit_reason") or "").upper()
                trigger_wait_sec = (
                    _timestamp_age_seconds(trade.get("exit_trigger_timestamp")) or 0.0
                ) if pending_reason in PAPER_EXIT_TERMINAL_REASONS else 0.0
                warnings = getattr(self, "_last_bbo_exit_warning_at", None)
                if not isinstance(warnings, dict):
                    warnings = {}
                    self._last_bbo_exit_warning_at = warnings
                try:
                    interval = float(getattr(self, "paper_exit_status_log_interval_sec", 300.0))
                except (TypeError, ValueError, OverflowError):
                    interval = 300.0
                if not math.isfinite(interval) or interval <= 0.0:
                    interval = 300.0
                if pending_reason in PAPER_EXIT_TERMINAL_REASONS:
                    interval = min(
                        interval,
                        _finite_or_default(
                            getattr(Settings, "PAPER_EXIT_STALL_LOG_INTERVAL_SEC", 30.0), 30.0
                        ),
                    )
                last_warning_at = warnings.get(ticker)
                should_log_wait = (
                    last_warning_at is None
                    or now - _finite_or_default(last_warning_at, now) >= interval
                )
                if should_log_wait:
                    screener = getattr(self, "screener", None)
                    quote_cache = getattr(screener, "quotes", {})
                    raw_quote = quote_cache.get(ticker, {}) if isinstance(quote_cache, Mapping) else {}
                    quote_state = _as_string_mapping(raw_quote) or {}

                    def _age_label(side_key: str) -> tuple[float, str]:
                        seen = _quote_side_freshness_seen(quote_state, side_key)
                        age = now - seen if seen > 0.0 else math.inf
                        label = f"{age:.2f}s" if math.isfinite(age) and age >= 0.0 else "нет/некорректно"
                        return age, label

                    bid = _finite_or_default(quote_state.get("bid"), 0.0)
                    ask = _finite_or_default(quote_state.get("ask"), 0.0)
                    bid_age, bid_age_text = _age_label("BID")
                    ask_age, ask_age_text = _age_label("ASK")
                    exec_side = "BID" if side == "BUY" else "ASK"
                    exec_age_text = bid_age_text if side == "BUY" else ask_age_text
                    max_age = _finite_or_default(
                        getattr(screener, "bbo_max_age_sec", os.getenv("PILUITUS_BBO_MAX_AGE_SEC", "2.0")),
                        2.0,
                    )
                    if not math.isfinite(max_age) or max_age <= 0.0:
                        max_age = 2.0
                    max_age = min(5.0, max(0.25, max_age))
                    book_seen = _finite_or_default(
                        quote_state.get(
                            "last_order_book_seen",
                            quote_state.get("last_order_book_received", quote_state.get("last_order_book_event_seen", 0.0)),
                        ),
                        0.0,
                    )
                    book_age = now - book_seen if book_seen > 0.0 else math.inf
                    book_age_text = (
                        f"{book_age:.2f}s" if math.isfinite(book_age) and book_age >= 0.0
                        else "нет/некорректно"
                    )
                    book_valid = bool(quote_state.get("order_book_valid", False))
                    book_reason = str(
                        quote_state.get("order_book_last_reason")
                        or quote_state.get("last_order_book_reason")
                        or ("NO_ORDER_BOOK_STATE" if not quote_state else "UNKNOWN")
                    )
                    crossed = bool(bid > 0.0 and ask > 0.0 and ask < bid)
                    logger.warning(
                        "[PAPER EXIT WATCHDOG WAIT] ticker=%s side=%s executable_side=%s "
                        "bid=%.6f bid_age=%s ask=%.6f ask_age=%s required_side_age=%s "
                        "max_age=%.2fs crossed=%s book_valid=%s book_age=%s book_reason=%s "
                        "pending_exit=%s trigger_wait=%.1fs watchdog_retries=%d; "
                        "позиция сохранена, фиктивное исполнение/закрытие не выполняется.",
                        ticker, side, exec_side, bid, bid_age_text, ask, ask_age_text,
                        exec_age_text, max_age, crossed, book_valid, book_age_text, book_reason,
                        pending_reason or "NONE", trigger_wait_sec,
                        int(_finite_or_default(trade.get("exit_watchdog_retry_count"), 0.0)),
                    )
                    warnings[ticker] = now
                continue
            executable_price = _finite_or_default(
                quote.get("executable_price"), 0.0
            )
            if not math.isfinite(executable_price) or executable_price <= 0.0:
                continue

            # Keep last-trade MFE/MAE accounting separate from executable BBO.
            # The quote above is only a freshness gate; monitor_paper_positions()
            # independently reads the executable Bid/Ask again before exit logic.
            observed_price = self._latest_price(ticker, trade)
            if not math.isfinite(observed_price) or observed_price <= 0.0:
                continue

            self.schedule_paper_position_monitor(
                ticker,
                observed_price,
                db,
                event_source="WATCHDOG",
            )
            scheduled += 1

        return scheduled

    def schedule_paper_position_monitor(
        self,
        ticker: str,
        current_price: float | None,
        db: DBManager,
        *,
        event_source: str = "LAST_TRADE",
        event_timestamp: object = None,
    ) -> None:
        """Coalesce market events while latching last-trade SL/TP triggers immediately."""
        if not self.paper_mode or self._maintenance_active or ticker not in self.paper_positions:
            return
        try:
            price = float(current_price) if current_price is not None else 0.0
        except (TypeError, ValueError, OverflowError):
            price = 0.0
        if not math.isfinite(price) or price <= 0.0:
            # ORDER_BOOK may recover a fresh executable BBO without a new last trade.
            # Use the position's persisted mark/entry only for monitor bookkeeping;
            # SL/TP decisions still require _latest_fresh_exit_quote().
            price = self._latest_price(ticker, self.paper_positions.get(ticker))
        if not math.isfinite(price) or price <= 0.0:
            return

        source = str(event_source or "LAST_TRADE").strip().upper()
        if source not in {"LAST_TRADE", "ORDER_BOOK", "WATCHDOG"}:
            source = "LAST_TRADE"
        trade = self.paper_positions.get(ticker)
        if source == "LAST_TRADE" and isinstance(trade, dict):
            self._capture_paper_exit_trigger(
                ticker, trade, price, source=source, market_timestamp=event_timestamp
            )
        self._pending_monitor_prices[ticker] = (price, source, event_timestamp)
        if self._monitor_worker_task is None or self._monitor_worker_task.done():
            self._monitor_worker_task = asyncio.create_task(self._drain_monitor_prices(db))

    async def _drain_monitor_prices(self, db: DBManager) -> None:
        """Обрабатывает только последние цены; не создаёт отдельную task на каждый тик."""
        try:
            while self._pending_monitor_prices:
                pending = self._pending_monitor_prices
                self._pending_monitor_prices = {}
                for ticker, pending_value in pending.items():
                    try:
                        if isinstance(pending_value, tuple) and len(pending_value) == 3:
                            price, source, event_timestamp = pending_value
                        elif isinstance(pending_value, tuple) and len(pending_value) == 2:
                            price, source = pending_value
                            event_timestamp = None
                        else:
                            price, source, event_timestamp = pending_value, "LAST_TRADE", None
                        await self.monitor_paper_positions(
                            ticker,
                            float(price),
                            db,
                            event_source=str(source),
                            event_timestamp=event_timestamp,
                        )
                    except asyncio.CancelledError:
                        raise
                    except Exception as ticker_exc:
                        # A malformed event for one instrument must not discard
                        # the rest of the coalesced batch.
                        logger.error(
                            "[PAPER MONITOR ISOLATED FAILURE] ticker=%s: %s",
                            ticker, ticker_exc, exc_info=True,
                        )
                        continue
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error("Ошибка фонового PAPER-монитора: %s", exc, exc_info=True)
        finally:
            self._monitor_worker_task = None
            # Если цена попала в очередь в момент завершения worker, поднимаем новый worker.
            if self._pending_monitor_prices:
                self._monitor_worker_task = asyncio.create_task(self._drain_monitor_prices(db))

    async def quarantine_unreconciled_paper_positions(self, db: DBManager) -> int:
        """На старте помечает старые PAPER OPEN как требующие проверки, не рисуя фиктивное закрытие."""
        if not self.paper_mode:
            return 0

        # A complete journal is mandatory: get_active_positions() omits
        # STALE_REVIEW records and therefore cannot prove that a prior quarantine
        # has been resolved. Any read/shape failure must retain the entry lock.
        def _lock_unavailable_journal(reason: str) -> None:
            self._unreconciled_paper_positions = {
                "__PAPER_JOURNAL_UNAVAILABLE__": {
                    "status": "STALE_REVIEW",
                    "reconciliation_status": "JOURNAL_UNAVAILABLE",
                    "stale_reason": reason,
                }
            }

        getter = getattr(db, "get_all_daily_trades", None)
        if not callable(getter):
            reason = "DBManager не предоставляет полный журнал PAPER-сделок."
            _lock_unavailable_journal(reason)
            raise RuntimeError(reason)
        try:
            all_positions = await getter()
        except Exception as exc:
            reason = f"Не удалось прочитать полный журнал PAPER-сделок: {exc}"
            _lock_unavailable_journal(reason)
            logger.critical("[PAPER RECONCILIATION LOCK] %s; новые входы заблокированы.", reason)
            raise RuntimeError(reason) from exc
        if not isinstance(all_positions, Mapping):
            reason = "Полный журнал PAPER-сделок вернул некорректный формат."
            _lock_unavailable_journal(reason)
            logger.critical("[PAPER RECONCILIATION LOCK] %s; новые входы заблокированы.", reason)
            raise RuntimeError(reason)

        quarantined = 0
        unresolved: dict[str, TradeRecord] = {}
        self._unreconciled_paper_positions = unresolved
        if not isinstance(getattr(self, "paper_positions", None), dict):
            self.paper_positions = {}
        restored_tickers: dict[str, str] = {}
        now = datetime.now().isoformat(timespec="seconds")
        for order_id, raw_trade in all_positions.items():
            if not isinstance(raw_trade, dict):
                # The key is part of the trade journal, but its mode/status can
                # no longer be established. Do not assume it was a harmless
                # non-PAPER record and release the PAPER entry gate.
                reason = f"Запись сделки {order_id} имеет некорректный формат; режим/статус неизвестен."
                unresolved[str(order_id)] = {
                    "status": "STALE_REVIEW",
                    "reconciliation_status": "JOURNAL_RECORD_INVALID",
                    "stale_reason": reason,
                }
                logger.critical("[PAPER RECONCILIATION LOCK] %s; новые входы заблокированы.", reason)
                continue
            trade = dict(raw_trade)
            # TRADE_ — legacy ID used by old PAPER builds. In PAPER mode these
            # records are simulated trades, not a broker's inventory.
            paper_id = str(order_id).startswith(("PAPER_", "TRADE_"))
            explicitly_paper = str(trade.get("mode", "")).upper() == "PAPER"
            if not (paper_id or explicitly_paper):
                continue

            status = str(trade.get("status", "")).upper()
            if status == "OPEN" and bool(trade.get("restored_after_restart")):
                ticker = str(trade.get("ticker") or "").strip().upper().split("@")[0]
                side = str(trade.get("side") or "").strip().upper()
                entry = _finite_or_default(trade.get("entry_price"), 0.0)
                initial_stop = _finite_or_default(
                    trade.get("initial_stop_loss", trade.get("stop_loss")), 0.0
                )
                current_stop = _finite_or_default(trade.get("stop_loss"), 0.0)
                target = _finite_or_default(trade.get("take_profit"), 0.0)
                quantity = _finite_or_default(
                    trade.get("volume", trade.get("original_volume")), 0.0
                )
                levels_valid = bool(
                    entry > 0.0 and initial_stop > 0.0 and current_stop > 0.0
                    and target > 0.0 and quantity > 0.0 and ticker
                    and side in {"BUY", "SELL"}
                    and (
                        (side == "BUY" and initial_stop < entry < target and current_stop < target)
                        or (side == "SELL" and target < entry < initial_stop and target < current_stop)
                    )
                )
                audit_trade = dict(trade)
                audit_trade.setdefault("id", str(order_id))
                journal_audit = audit_open_paper_position(
                    audit_trade,
                    expected_order_id=str(order_id),
                    fallback_lot_size=self._lot_size_for_trade(ticker, trade),
                )
                trade["journal_position_audit"] = journal_audit
                levels_valid = bool(levels_valid and journal_audit.get("valid"))
                if levels_valid:
                    previous_id = restored_tickers.get(ticker)
                    if previous_id is None:
                        restored_tickers[ticker] = str(order_id)
                        restored_trade = dict(trade)
                        restored_trade["ticker"] = ticker
                        restored_trade["restart_reconciliation_status"] = "RESTORED_AND_LOADED_INTO_MONITOR"
                        self.paper_positions[ticker] = restored_trade
                        continue
                    # The execution engine is keyed by ticker; it cannot safely
                    # monitor multiple simultaneous positions for one symbol.
                    previous = self.paper_positions.pop(ticker, None)
                    for duplicate_id, duplicate_trade in (
                        (previous_id, previous), (str(order_id), trade)
                    ):
                        stale = dict(duplicate_trade or {})
                        stale["status"] = "STALE_REVIEW"
                        stale["reconciliation_status"] = "REVIEW_REQUIRED"
                        stale["stale_reason"] = "Multiple restored PAPER positions share one ticker; monitor key collision."
                        unresolved[duplicate_id] = stale
                        await db.set_json(f"piluitus:trade:{duplicate_id}", stale)
                    continue
                trade["status"] = "STALE_REVIEW"
                trade["reconciliation_status"] = "REVIEW_REQUIRED"
                trade["stale_detected_at"] = now
                trade["stale_reason"] = (
                    "Archived PAPER position failed strict restore validation; "
                    "missing/corrupt size, partial-fill ledger or SL/TP geometry. "
                    f"Journal audit: {journal_audit.get('reasons', [])}. "
                    "No synthetic exit was created."
                )
                unresolved[str(order_id)] = trade
                self._unreconciled_paper_positions = unresolved
                await db.set_json(f"piluitus:trade:{order_id}", trade)
                quarantined += 1
                continue

            if status == "OPEN":
                trade["status"] = "STALE_REVIEW"
                trade["reconciliation_status"] = "REVIEW_REQUIRED"
                trade["stale_detected_at"] = now
                trade["stale_reason"] = (
                    "PAPER-позиция осталась в постоянном хранилище после перезапуска. "
                    "Симулятор не восстановил её в ОЗУ; цена выхода и PnL не определялись. "
                    "До ручной сверки новые сделки заблокированы."
                )
                # Publish the in-memory lock before persistence. If the write
                # fails, startup may continue for diagnostics, but new entries
                # must remain blocked in this process.
                unresolved[str(order_id)] = trade
                self._unreconciled_paper_positions = unresolved
                await db.set_json(f"piluitus:trade:{order_id}", trade)
                quarantined += 1
            elif status == "STALE_REVIEW" and str(trade.get("reconciliation_status", "")).upper() == "REVIEW_REQUIRED":
                unresolved[str(order_id)] = trade

        self._unreconciled_paper_positions = unresolved
        if unresolved:
            for stale_id, stale_trade in sorted(unresolved.items()):
                side = str(stale_trade.get("side") or "").upper()
                entry = _finite_or_default(stale_trade.get("entry_price"), 0.0)
                stop = _finite_or_default(stale_trade.get("stop_loss"), 0.0)
                target = _finite_or_default(stale_trade.get("take_profit"), 0.0)
                levels_valid = (
                    entry > 0.0 and stop > 0.0 and target > 0.0
                    and (
                        (side == "BUY" and stop < entry < target)
                        or (side == "SELL" and target < entry < stop)
                    )
                )
                logger.warning(
                    "🔎 [PAPER STALE POSITION DETAIL] id=%s ticker=%s side=%s status=%s "
                    "shares=%s lots=%s entry=%.6f SL=%.6f TP=%.6f SLTP=%s "
                    "pending_exit=%s entry_timestamp=%s; позиция сохранена, "
                    "автоматическое закрытие/удаление не выполнялось.",
                    stale_id,
                    str(stale_trade.get("ticker") or stale_id).upper(),
                    side or "UNKNOWN",
                    str(stale_trade.get("status") or "UNKNOWN"),
                    stale_trade.get("volume", "N/A"),
                    stale_trade.get("lots", "N/A"),
                    entry, stop, target,
                    "VALID" if levels_valid else "INVALID_OR_MISSING",
                    stale_trade.get("pending_exit_reason") or "нет",
                    stale_trade.get("entry_timestamp") or "нет",
                )
            from portfolio_metrics import calculate_assets_used
            unresolved_cost = calculate_assets_used(unresolved.values(), lot_sizes=LOT_SIZES)
            logger.critical(
                "🛑 [PAPER RECONCILIATION GUARD] Найдено %d не сверенных PAPER-позиций (себестоимость %.2f ₽). "
                "Новые входы заблокированы, пока позиции не будут проверены оператором.",
                len(unresolved), unresolved_cost,
            )
        if quarantined:
            logger.warning(
                "⚠️ Переведено в STALE_REVIEW старых PAPER-позиций: %d. "
                "Они не закрыты автоматически и не добавлены в realized PnL.",
                quarantined,
            )
        return quarantined

    def _paper_exit_depth_fill(
        self,
        ticker: str,
        trade: TradeRecord,
        bbo: BBOExitQuote,
    ) -> dict[str, Any] | None:
        """Return a depth fill plan only when the configured Finam size unit is explicit."""
        if self.paper_book_size_unit not in {"shares", "lots"}:
            return None
        book_age = _finite_or_default(bbo.get("order_book_age_sec"), math.inf)
        book_max_age = _finite_or_default(bbo.get("max_age_sec"), 2.0)
        if (
            not bool(bbo.get("order_book_valid", False))
            or not math.isfinite(book_age) or book_age < 0.0 or book_age > book_max_age
        ):
            return None
        side = str(trade.get("side", "BUY")).upper()
        if side not in {"BUY", "SELL"}:
            return None
        lot_size = self._lot_size_for_trade(ticker, trade)
        if lot_size <= 0:
            return None
        share_qty = self._share_quantity(ticker, trade)
        if share_qty <= 0 or share_qty % lot_size:
            return None
        requested_lots = share_qty // lot_size
        # A long is liquidated against bids; a short is covered against asks.
        levels_key = "bid_levels" if side == "BUY" else "ask_levels"
        return self._simulate_paper_depth_fill(
            bbo.get(levels_key, []),
            requested_lots,
            lot_size,
            self.paper_book_size_unit,
            self.paper_max_book_participation_pct,
        )

    def _paper_profit_partial_fill(
        self,
        ticker: str,
        trade: TradeRecord,
        bbo: BBOExitQuote,
        fraction: float,
    ) -> dict[str, Any] | None:
        """Plan a lot-aligned profit scale-out without misrepresenting unknown depth.

        Confirmed units use executable multi-level depth. When units are unknown,
        the BBO-only approximation is disabled by default and requires an explicit
        PAPER opt-in; its fills are tagged BBO_TOP_OF_BOOK_PARTIAL_ASSUMED and
        never contribute fabricated depth-impact measurements.
        """
        if self.paper_book_size_unit not in {"shares", "lots"}:
            if not bool(getattr(self, "paper_bbo_partial_exit_assumption_enabled", False)):
                return None
            return self._paper_profit_partial_bbo_fill(
                ticker, trade, bbo, fraction
            )
        book_age = _finite_or_default(bbo.get("order_book_age_sec"), math.inf)
        book_max_age = _finite_or_default(bbo.get("max_age_sec"), 2.0)
        if (
            not bool(bbo.get("order_book_valid", False))
            or not math.isfinite(book_age) or book_age < 0.0 or book_age > book_max_age
        ):
            return None
        side = str(trade.get("side", "")).strip().upper()
        if side not in {"BUY", "SELL"}:
            return None
        lot_size = self._lot_size_for_trade(ticker, trade)
        if lot_size <= 0:
            return None
        share_qty = self._share_quantity(ticker, trade)
        if share_qty <= 0 or share_qty % lot_size:
            return None
        total_lots = share_qty // lot_size
        try:
            requested_fraction = min(0.9, max(0.1, float(fraction)))
        except (TypeError, ValueError, OverflowError):
            requested_fraction = 0.5
        target_lots = int(math.floor(total_lots * requested_fraction))
        # Never turn a scale-out into a full liquidation or an impossible sub-lot fill.
        if target_lots <= 0 or target_lots >= total_lots:
            return None
        levels_key = "bid_levels" if side == "BUY" else "ask_levels"
        fill = self._simulate_paper_depth_fill(
            bbo.get(levels_key, []),
            target_lots,
            lot_size,
            self.paper_book_size_unit,
            self.paper_max_book_participation_pct,
        )
        if not isinstance(fill, Mapping) or int(_finite_or_default(fill.get("filled_shares"), 0.0)) <= 0:
            return None
        if int(_finite_or_default(fill.get("filled_shares"), 0.0)) >= share_qty:
            return None
        return dict(fill)

    def _paper_profit_partial_depth_fill(
        self,
        ticker: str,
        trade: TradeRecord,
        bbo: BBOExitQuote,
        fraction: float,
    ) -> dict[str, Any] | None:
        """Depth-only compatibility helper; never falls back to assumed BBO fills."""
        if self.paper_book_size_unit not in {"shares", "lots"}:
            return None
        return self._paper_profit_partial_fill(ticker, trade, bbo, fraction)

    def _paper_profit_partial_bbo_fill(
        self,
        ticker: str,
        trade: TradeRecord,
        bbo: BBOExitQuote,
        fraction: float,
    ) -> dict[str, Any] | None:
        """Build a clearly-labelled partial BBO fill when depth units are unknown.

        This deliberately does not read bid_size/ask_size or depth rows: their
        quantity unit is not specified in Finam's public OrderBook schema.
        The model is therefore an explicit optimistic PAPER assumption, not a
        claim that the displayed top level can absorb the requested quantity.
        """
        side = str(trade.get("side") or "").strip().upper()
        if side not in {"BUY", "SELL"}:
            return None

        expected_side = "BID" if side == "BUY" else "ASK"
        if str(bbo.get("executable_side") or "").strip().upper() != expected_side:
            return None

        executable_price = _finite_or_default(bbo.get("executable_price"), 0.0)
        side_price = _finite_or_default(
            bbo.get("bid") if side == "BUY" else bbo.get("ask"), 0.0
        )
        quote_age = _finite_or_default(
            bbo.get("bid_age_sec") if side == "BUY" else bbo.get("ask_age_sec"),
            math.inf,
        )
        max_age = _finite_or_default(bbo.get("max_age_sec"), 2.0)
        if (
            executable_price <= 0.0 or side_price <= 0.0
            or not math.isfinite(quote_age) or quote_age < 0.0
            or not math.isfinite(max_age) or max_age <= 0.0
            or quote_age > max_age
            or not math.isclose(executable_price, side_price, rel_tol=1e-8, abs_tol=1e-8)
        ):
            return None

        lot_size = self._lot_size_for_trade(ticker, trade)
        if lot_size <= 0:
            return None
        share_qty = self._share_quantity(ticker, trade)
        if share_qty <= 0 or share_qty % lot_size:
            return None

        try:
            requested_fraction = min(0.9, max(0.1, float(fraction)))
        except (TypeError, ValueError, OverflowError):
            requested_fraction = 0.5
        total_lots = share_qty // lot_size
        target_lots = int(math.floor(total_lots * requested_fraction))
        # A scale-out must leave at least one full lot open on the position.
        if target_lots <= 0 or target_lots >= total_lots:
            return None

        filled_shares = target_lots * lot_size
        return {
            "filled_lots": target_lots,
            "filled_shares": filled_shares,
            "requested_shares": filled_shares,
            "average_price": executable_price,
            "levels_used": 0,
            "fill_ratio": 1.0,
            "execution_model": "BBO_TOP_OF_BOOK_PARTIAL_ASSUMED",
            "size_unit": "UNKNOWN",
            "fill_assumption": "FULL_FILL_AT_FRESH_EXECUTABLE_BBO_NO_DEPTH_CAPACITY_CHECK",
        }

    async def _finalize_paper_partial_close(
        self,
        ticker: str,
        trade: TradeRecord,
        db: DBManager,
        bbo: BBOExitQuote,
        depth_fill: Mapping[str, Any],
        *,
        exit_reason: str,
        trigger_price: float,
        observed_last_price: float,
    ) -> TradeRecord:
        """Persist a PAPER partial exit and retain the residual position as OPEN.

        The plan may be depth-limited or an explicitly-labelled top-of-book
        assumption; only the former records depth VWAP/impact/coverage metrics.
        """
        order_id = str(trade.get("id", ""))
        side = str(trade.get("side", "BUY")).upper()
        entry_price = _finite_or_default(trade.get("entry_price"), 0.0)
        current_shares = self._share_quantity(ticker, trade)
        filled_shares = int(_finite_or_default(depth_fill.get("filled_shares"), 0.0))
        lot_size = self._lot_size_for_trade(ticker, trade)
        if lot_size <= 0:
            raise ValueError("Не подтверждён размер биржевого лота для PAPER-позиции.")
        if (
            not order_id or side not in {"BUY", "SELL"} or entry_price <= 0.0
            or filled_shares <= 0 or filled_shares >= current_shares
            or filled_shares % lot_size
        ):
            raise ValueError("Некорректные параметры частичного PAPER-закрытия.")

        execution_model = str(depth_fill.get("execution_model") or "DEPTH_PARTIAL_FILL").strip().upper()
        is_depth_fill = execution_model == "DEPTH_PARTIAL_FILL"
        if is_depth_fill and self.paper_book_size_unit not in {"shares", "lots"}:
            raise ValueError("Depth partial fill requires a confirmed Finam ORDER_BOOK size unit.")
        depth_unit = self.paper_book_size_unit if is_depth_fill else "UNKNOWN"
        raw_exit_price = _finite_or_default(depth_fill.get("average_price"), 0.0)
        if raw_exit_price <= 0.0:
            raise ValueError("PAPER partial fill returned an invalid exit price.")
        exit_transaction_side = "SELL" if side == "BUY" else "BUY"
        exit_price = self._apply_paper_slippage(raw_exit_price, exit_transaction_side)
        commission_pct = _finite_or_default(
            trade.get("commission_pct_per_side"), self.paper_commission_pct
        )
        entry_fee_remaining = _finite_or_default(trade.get("entry_commission_rub"), 0.0)
        entry_fee_allocated = entry_fee_remaining * filled_shares / current_shares
        gross_pnl, exit_fee, _partial_total_fee, net_pnl = self._calculate_paper_pnl(
            entry_price, exit_price, filled_shares, side, commission_pct, entry_fee_allocated
        )
        exit_diagnostics = build_exit_execution_diagnostics(
            position_side=side,
            quantity=filled_shares,
            fill_price=exit_price,
            executable_bbo_price=bbo.get("executable_price"),
            bid=bbo.get("bid"),
            ask=bbo.get("ask"),
            bid_age_sec=bbo.get("bid_age_sec"),
            ask_age_sec=bbo.get("ask_age_sec"),
            order_book_age_sec=bbo.get("order_book_age_sec"),
            depth_vwap=raw_exit_price if is_depth_fill else None,
            depth_fill_ratio=depth_fill.get("fill_ratio") if is_depth_fill else None,
            depth_levels_used=depth_fill.get("levels_used") if is_depth_fill else None,
        )
        sign = 1 if side == "BUY" else -1
        now = datetime.now()
        fill_record = {
            "timestamp": now.isoformat(timespec="milliseconds"),
            "quantity_shares": filled_shares,
            "quantity_lots": filled_shares // lot_size,
            "raw_average_price": raw_exit_price,
            "fill_price_after_slippage": exit_price,
            "gross_pnl_rub": round(gross_pnl, 4),
            "allocated_entry_commission_rub": round(entry_fee_allocated, 4),
            "exit_commission_rub": round(exit_fee, 4),
            "net_pnl_rub": round(net_pnl, 4),
            "exit_reason": exit_reason,
            "trigger_price": trigger_price if trigger_price > 0.0 else None,
            "execution_model": execution_model,
            "depth_levels_used": int(depth_fill.get("levels_used", 0)) if is_depth_fill else None,
            "depth_fill_ratio": (
                round(_finite_or_default(depth_fill.get("fill_ratio"), 0.0), 6)
                if is_depth_fill else None
            ),
            "depth_unit": depth_unit,
            "fill_assumption": depth_fill.get(
                "fill_assumption",
                "DEPTH_LIMITED_BY_CONFIRMED_BOOK_LEVELS" if is_depth_fill
                else "FULL_FILL_AT_FRESH_EXECUTABLE_BBO_NO_DEPTH_CAPACITY_CHECK",
            ),
            "execution_diagnostics": exit_diagnostics,
        }
        updated = dict(trade)
        previous_fills = updated.get("exit_partial_fills", [])
        fills = list(previous_fills) if isinstance(previous_fills, list) else []
        fills.append(fill_record)
        updated["original_volume"] = int(_finite_or_default(
            updated.get("original_volume"), current_shares
        ))
        updated["original_lots"] = int(_finite_or_default(
            updated.get("original_lots"), updated.get("lots", current_shares // lot_size)
        ))
        updated["volume"] = current_shares - filled_shares
        updated["lots"] = updated["volume"] // lot_size
        updated["entry_commission_rub"] = max(0.0, entry_fee_remaining - entry_fee_allocated)
        updated["realized_gross_pnl_rub"] = (
            _finite_or_default(updated.get("realized_gross_pnl_rub"), 0.0) + gross_pnl
        )
        updated["realized_entry_commission_rub"] = (
            _finite_or_default(updated.get("realized_entry_commission_rub"), 0.0) + entry_fee_allocated
        )
        updated["realized_exit_commission_rub"] = (
            _finite_or_default(updated.get("realized_exit_commission_rub"), 0.0) + exit_fee
        )
        updated["realized_net_pnl_rub"] = (
            _finite_or_default(updated.get("realized_net_pnl_rub"), 0.0) + net_pnl
        )
        updated["realized_exit_slippage_rub"] = (
            _finite_or_default(updated.get("realized_exit_slippage_rub"), 0.0)
            + (exit_price - raw_exit_price) * filled_shares * sign
        )
        updated["realized_exit_execution_shortfall_rub"] = (
            _finite_or_default(updated.get("realized_exit_execution_shortfall_rub"), 0.0)
            + _finite_or_default(exit_diagnostics.get("exit_execution_shortfall_rub"), 0.0)
        )
        updated["realized_exit_reference_notional_rub"] = (
            _finite_or_default(updated.get("realized_exit_reference_notional_rub"), 0.0)
            + _finite_or_default(bbo.get("executable_price"), 0.0) * filled_shares
        )
        if exit_diagnostics.get("exit_depth_impact_rub") is not None:
            updated["realized_exit_depth_impact_rub"] = (
                _finite_or_default(updated.get("realized_exit_depth_impact_rub"), 0.0)
                + _finite_or_default(exit_diagnostics.get("exit_depth_impact_rub"), 0.0)
            )
            updated["realized_exit_depth_observation_count"] = (
                int(_finite_or_default(updated.get("realized_exit_depth_observation_count"), 0.0)) + 1
            )
        updated["realized_exit_notional_rub"] = (
            _finite_or_default(updated.get("realized_exit_notional_rub"), 0.0)
            + exit_price * filled_shares
        )
        updated["realized_exit_quantity_shares"] = (
            int(_finite_or_default(updated.get("realized_exit_quantity_shares"), 0.0))
            + filled_shares
        )
        updated["realized_market_move_after_trigger_rub"] = (
            _finite_or_default(updated.get("realized_market_move_after_trigger_rub"), 0.0)
            + ((raw_exit_price - trigger_price) * filled_shares * sign if trigger_price > 0.0 else 0.0)
        )
        updated["exit_partial_fills"] = fills[-100:]
        updated["exit_partial_fill_count"] = (
            int(_finite_or_default(updated.get("exit_partial_fill_count"), 0.0)) + 1
        )
        updated["exit_partial_fill_enabled"] = True
        updated["exit_fill_model"] = execution_model
        updated["exit_depth_unit"] = depth_unit
        updated["exit_depth_levels_used_last"] = (
            int(depth_fill.get("levels_used", 0)) if is_depth_fill else None
        )
        updated["exit_depth_fill_ratio_last"] = (
            round(_finite_or_default(depth_fill.get("fill_ratio"), 0.0), 6)
            if is_depth_fill else None
        )
        updated["exit_partial_fill_assumption"] = fill_record["fill_assumption"]
        updated["last_partial_exit_at"] = fill_record["timestamp"]
        updated["last_partial_exit_reason"] = exit_reason
        if exit_reason == "PROFIT_PROTECTION":
            updated["paper_profit_partial_taken"] = True
            updated["paper_profit_partial_taken_at"] = fill_record["timestamp"]
            updated["paper_profit_partial_taken_shares"] = filled_shares
            updated["paper_profit_partial_fraction"] = round(
                filled_shares / max(1, int(updated["original_volume"])), 6
            )
        remaining_shares = int(updated["volume"])
        remaining_entry_fee = _finite_or_default(updated.get("entry_commission_rub"), 0.0)
        mark_raw_price = _finite_or_default(bbo.get("executable_price"), raw_exit_price)
        mark_exit_price = self._apply_paper_slippage(mark_raw_price, exit_transaction_side)
        mark_gross, mark_exit_fee, _mark_total_fee, mark_net = self._calculate_paper_pnl(
            entry_price, mark_exit_price, remaining_shares, side,
            commission_pct, remaining_entry_fee,
        )
        realized_net = _finite_or_default(updated.get("realized_net_pnl_rub"), 0.0)
        realized_gross = _finite_or_default(updated.get("realized_gross_pnl_rub"), 0.0)
        realized_exit_fee = _finite_or_default(updated.get("realized_exit_commission_rub"), 0.0)
        entry_notional = _finite_or_default(
            updated.get("notional_entry_rub"), entry_price * current_shares
        )
        updated["current_price"] = mark_raw_price
        updated["estimated_exit_price"] = mark_exit_price
        updated["pnl"] = round(realized_net + mark_net, 2)
        updated["gross_pnl"] = round(realized_gross + mark_gross, 2)
        updated["pnl_percent"] = (
            round(updated["pnl"] / entry_notional * 100.0, 4)
            if entry_notional > 0.0 else 0.0
        )
        updated["current_pnl_source"] = "PARTIAL_EXIT_PLUS_OPEN_BBO_ESTIMATE"
        updated["estimated_exit_commission_rub"] = round(realized_exit_fee + mark_exit_fee, 4)

        # Persist the reduced OPEN quantity before mutating the in-memory position.
        # If storage fails, the original quantity remains authoritative and no fill is booked.
        await db.set_json(f"piluitus:trade:{order_id}", updated)
        trade.clear()
        trade.update(updated)
        logger.warning(
            "[PAPER PARTIAL EXIT] %s %s reason=%s filled=%d shares (%d lots), remaining=%d shares; "
            "gross=%+.2f₽ net=%+.2f₽ avg=%.6f model=%s unit=%s",
            ticker, side, exit_reason, filled_shares, filled_shares // lot_size,
            updated["volume"], gross_pnl, net_pnl, exit_price, execution_model, depth_unit,
        )
        return trade

    async def _finalize_paper_close(
        self,
        ticker: str,
        trade: TradeRecord,
        db: DBManager,
        bbo: BBOExitQuote,
        *,
        exit_reason: str,
        trigger_price: float = 0.0,
        observed_last_price: float = 0.0,
    ) -> TradeRecord:
        """Persist one PAPER close using the executable BBO and configured costs."""
        order_id = str(trade.get("id", ""))
        side = str(trade.get("side", "BUY")).upper()
        if not order_id or side not in {"BUY", "SELL"}:
            raise ValueError("Некорректный идентификатор или направление PAPER-позиции.")

        # The monitor's BBO can age while the close is being prepared. Re-read
        # the executable side at the finalization boundary before planning either
        # a full or partial PAPER fill. The SL/TP trigger itself remains latched.
        if getattr(self, "screener", None) is not None:
            prior_executable = _finite_or_default(bbo.get("executable_price"), 0.0)
            refreshed_bbo = self._latest_fresh_exit_quote(ticker, side)
            recheck_at = datetime.now().astimezone().isoformat(timespec="milliseconds")
            if refreshed_bbo is None:
                trade["exit_final_bbo_recheck_failed_count"] = (
                    int(_finite_or_default(trade.get("exit_final_bbo_recheck_failed_count"), 0.0)) + 1
                )
                trade["exit_final_bbo_recheck_failed_at"] = recheck_at
                trade["exit_monitor_state"] = "EXIT_TRIGGERED_WAITING_FOR_BBO"
                trade["exit_monitor_wait_reason"] = (
                    "Триггер SL/TP сохранён; финальная проверка не подтвердила свежий исполнимый BBO."
                )
                try:
                    await db.set_json(f"piluitus:trade:{order_id}", trade)
                except Exception as persist_exc:
                    logger.error(
                        "[PAPER EXIT FINAL BBO RECHECK] %s: BBO стал неисполняемым, "
                        "позиция оставлена OPEN; не удалось сохранить состояние ожидания: %s",
                        ticker, persist_exc, exc_info=True,
                    )
                logger.warning(
                    "[PAPER EXIT FINAL BBO RECHECK] %s %s: свежий исполнимый BBO исчез до расчёта fill; "
                    "Exit trigger retained, position remains OPEN.",
                    ticker, side,
                )
                return trade
            bbo = refreshed_bbo
            trade["exit_final_bbo_recheck_count"] = (
                int(_finite_or_default(trade.get("exit_final_bbo_recheck_count"), 0.0)) + 1
            )
            trade["exit_final_bbo_rechecked_at"] = recheck_at
            refreshed_executable = _finite_or_default(bbo.get("executable_price"), 0.0)
            trade["exit_final_bbo_recheck_delta_pct"] = (
                round((refreshed_executable - prior_executable) / prior_executable * 100.0, 6)
                if prior_executable > 0.0 and refreshed_executable > 0.0 else None
            )

        entry_price = _finite_or_default(trade.get("entry_price"), 0.0)
        share_qty = self._share_quantity(ticker, trade)
        if entry_price <= 0.0 or share_qty <= 0:
            raise ValueError("Некорректная цена входа или количество акций PAPER-позиции.")

        raw_exit_price = _finite_or_default(bbo.get("executable_price"), 0.0)
        raw_bbo_exit_price = raw_exit_price
        if raw_exit_price <= 0.0:
            raise ValueError("В BBO отсутствует положительная исполнимая цена выхода.")
        depth_fill = self._paper_exit_depth_fill(ticker, trade, bbo)
        depth_confirmed = self.paper_book_size_unit in {"shares", "lots"}
        if depth_confirmed:
            lot_size = self._lot_size_for_trade(ticker, trade)
            if lot_size <= 0:
                raise ValueError("Не подтверждён размер биржевого лота для PAPER-позиции.")
            requested_lots = share_qty // lot_size
            filled_lots = int(depth_fill.get("filled_lots", 0)) if isinstance(depth_fill, Mapping) else 0
            if depth_fill is None or filled_lots <= 0:
                logger.warning(
                    "[PAPER EXIT DEPTH WAIT] %s %s reason=DEPTH_UNAVAILABLE requested=%d lots unit=%s; "
                    "позиция остаётся OPEN, SL/TP trigger сохранён.",
                    ticker, side, requested_lots, self.paper_book_size_unit,
                )
                trade["exit_depth_last_attempt_at"] = datetime.now().astimezone().isoformat(timespec="milliseconds")
                trade["exit_depth_last_fill_ratio"] = 0.0
                trade["exit_depth_last_levels_used"] = 0
                return trade
            if filled_lots < requested_lots:
                return await self._finalize_paper_partial_close(
                    ticker, trade, db, bbo, depth_fill,
                    exit_reason=exit_reason,
                    trigger_price=trigger_price,
                    observed_last_price=observed_last_price,
                )
            raw_exit_price = _finite_or_default(depth_fill.get("average_price"), raw_exit_price)
            if raw_exit_price <= 0.0:
                raise ValueError("PAPER depth fill returned an invalid average exit price.")
        exit_transaction_side = "SELL" if side == "BUY" else "BUY"
        exit_price = self._apply_paper_slippage(raw_exit_price, exit_transaction_side)
        entry_commission = _finite_or_default(trade.get("entry_commission_rub"), 0.0)
        commission_pct = _finite_or_default(
            trade.get("commission_pct_per_side"), self.paper_commission_pct
        )
        gross_pnl, exit_commission, total_commission, net_pnl = self._calculate_paper_pnl(
            entry_price, exit_price, share_qty, side, commission_pct, entry_commission
        )
        prior_realized_gross = _finite_or_default(trade.get("realized_gross_pnl_rub"), 0.0)
        prior_realized_entry_fee = _finite_or_default(trade.get("realized_entry_commission_rub"), 0.0)
        prior_realized_exit_fee = _finite_or_default(trade.get("realized_exit_commission_rub"), 0.0)
        prior_realized_net = _finite_or_default(trade.get("realized_net_pnl_rub"), 0.0)
        gross_pnl += prior_realized_gross
        exit_commission += prior_realized_exit_fee
        total_commission += prior_realized_entry_fee + prior_realized_exit_fee
        net_pnl += prior_realized_net
        entry_commission += prior_realized_entry_fee
        entry_notional = _finite_or_default(
            trade.get("notional_entry_rub"), entry_price * share_qty
        )
        net_pct = (net_pnl / entry_notional * 100.0) if entry_notional > 0.0 else 0.0

        held_seconds: float | None = None
        try:
            entry_dt = datetime.fromisoformat(str(trade.get("entry_timestamp") or ""))
            now_dt = datetime.now(entry_dt.tzinfo) if entry_dt.tzinfo else datetime.now()
            held_seconds = max(0.0, (now_dt - entry_dt).total_seconds())
        except (TypeError, ValueError, OverflowError):
            held_seconds = None

        exit_size = _finite_or_default(
            bbo.get("bid_size" if side == "BUY" else "ask_size"), 0.0
        )
        now = datetime.now()
        trigger_monotonic = _finite_or_default(trade.get("exit_trigger_monotonic"), 0.0)
        trigger_to_bbo_delay = (
            max(0.0, time.monotonic() - trigger_monotonic)
            if trigger_monotonic > 0.0 else None
        )
        trigger_source = str(trade.get("exit_trigger_source") or "EXECUTABLE_BBO").upper()
        market_move_after_trigger_rub = (
            (raw_exit_price - trigger_price) * share_qty * (1 if side == "BUY" else -1)
            if trigger_price > 0.0 else None
        )
        configured_slippage_rub = (
            (exit_price - raw_exit_price) * share_qty * (1 if side == "BUY" else -1)
        )
        exit_diagnostics = build_exit_execution_diagnostics(
            position_side=side,
            quantity=share_qty,
            fill_price=exit_price,
            executable_bbo_price=bbo.get("executable_price"),
            bid=bbo.get("bid"),
            ask=bbo.get("ask"),
            bid_age_sec=bbo.get("bid_age_sec"),
            ask_age_sec=bbo.get("ask_age_sec"),
            order_book_age_sec=bbo.get("order_book_age_sec"),
            depth_vwap=raw_exit_price if depth_confirmed else None,
            depth_fill_ratio=depth_fill.get("fill_ratio") if isinstance(depth_fill, Mapping) else None,
            depth_levels_used=depth_fill.get("levels_used") if isinstance(depth_fill, Mapping) else None,
        )
        prior_shortfall = _finite_or_default(
            trade.get("realized_exit_execution_shortfall_rub"), 0.0
        )
        current_shortfall = _finite_or_default(
            exit_diagnostics.get("exit_execution_shortfall_rub"), 0.0
        )
        prior_reference_notional = _finite_or_default(
            trade.get("realized_exit_reference_notional_rub"), 0.0
        )
        current_reference_notional = (
            _finite_or_default(bbo.get("executable_price"), 0.0) * share_qty
        )
        total_shortfall = prior_shortfall + current_shortfall
        total_reference_notional = prior_reference_notional + current_reference_notional
        prior_depth_impact = _finite_or_default(trade.get("realized_exit_depth_impact_rub"), 0.0)
        current_depth_impact = _finite_or_default(exit_diagnostics.get("exit_depth_impact_rub"), 0.0)
        closed_trade = dict(trade)
        prior_exit_quantity = int(_finite_or_default(
            trade.get("realized_exit_quantity_shares"), 0.0
        ))
        prior_exit_notional = _finite_or_default(trade.get("realized_exit_notional_rub"), 0.0)
        total_exit_quantity = prior_exit_quantity + share_qty
        weighted_exit_price = (
            (prior_exit_notional + exit_price * share_qty) / total_exit_quantity
            if total_exit_quantity > 0 else exit_price
        )
        closed_trade.update({
            "status": "CLOSED",
            "volume": int(_finite_or_default(trade.get("original_volume"), total_exit_quantity)),
            "lots": int(_finite_or_default(trade.get("original_lots"), trade.get("lots", 0))),
            "exit_price": round(weighted_exit_price, 6),
            "exit_time": now.strftime("%H:%M:%S"),
            "exit_timestamp": now.isoformat(timespec="milliseconds"),
            "exit_last_fill_price": exit_price,
            "current_price": round(weighted_exit_price, 6),
            "exit_raw_bbo_price": raw_bbo_exit_price,
            "exit_raw_fill_average_price": raw_exit_price,
            "trigger_price": trigger_price if trigger_price > 0.0 else None,
            "exit_trigger_source": trigger_source,
            "exit_trigger_timestamp": trade.get("exit_trigger_timestamp"),
            "exit_trigger_market_timestamp": trade.get("exit_trigger_market_timestamp"),
            "exit_trigger_observed_price": _finite_or_default(
                trade.get("exit_trigger_observed_price"), observed_last_price
            ),
            "trigger_to_executable_bbo_delay_sec": (
                round(trigger_to_bbo_delay, 3) if trigger_to_bbo_delay is not None else None
            ),
            "executable_bbo_confirmed_at": now.astimezone().isoformat(timespec="milliseconds"),
            "market_move_after_trigger_rub": (
                round(
                    _finite_or_default(trade.get("realized_market_move_after_trigger_rub"), 0.0)
                    + market_move_after_trigger_rub, 4
                )
                if market_move_after_trigger_rub is not None else None
            ),
            "configured_exit_slippage_rub": round(
                _finite_or_default(trade.get("realized_exit_slippage_rub"), 0.0)
                + configured_slippage_rub, 4
            ),
            "exit_execution_diagnostics": exit_diagnostics,
            "exit_execution_shortfall_rub": round(total_shortfall, 6),
            "exit_execution_shortfall_bps": (
                round(total_shortfall / total_reference_notional * 10_000.0, 6)
                if total_reference_notional > 0.0 else None
            ),
            "exit_depth_impact_rub": (
                round(prior_depth_impact + current_depth_impact, 6)
                if (
                    int(_finite_or_default(trade.get("realized_exit_depth_observation_count"), 0.0))
                    + int(exit_diagnostics.get("exit_depth_impact_rub") is not None)
                ) > 0 else None
            ),
            "exit_depth_observation_count": (
                int(_finite_or_default(trade.get("realized_exit_depth_observation_count"), 0.0))
                + int(exit_diagnostics.get("exit_depth_impact_rub") is not None)
            ),
            "fill_vs_trigger_rub": (
                round(
                    _finite_or_default(trade.get("realized_market_move_after_trigger_rub"), 0.0)
                    + market_move_after_trigger_rub + configured_slippage_rub, 4
                )
                if market_move_after_trigger_rub is not None else None
            ),
            "observed_exit_price": observed_last_price,
            "exit_reason": exit_reason,
            "exit_stop_stage": (
                str(trade.get("stop_loss_stage") or "INITIAL")
                if exit_reason == "STOP_LOSS" else None
            ),
            "paper_breakeven_armed": bool(trade.get("paper_breakeven_armed")),
            "paper_breakeven_stop_price": trade.get("paper_breakeven_stop_price"),
            "paper_trailing_armed": bool(trade.get("paper_trailing_armed")),
            "paper_trailing_stop_price": trade.get("paper_trailing_stop_price"),
            "paper_trailing_high_water_price": trade.get("paper_trailing_high_water_price"),
            "paper_trailing_arm_r": trade.get("paper_trailing_arm_r"),
            "paper_trailing_distance_r": trade.get("paper_trailing_distance_r"),
            "exit_price_source": (
                ("ORDER_BOOK_BID_DEPTH" if side == "BUY" else "ORDER_BOOK_ASK_DEPTH")
                if depth_confirmed else ("BBO_BID" if side == "BUY" else "BBO_ASK")
            ),
            "exit_fill_model": (
                "DEPTH_PARTIALS_PLUS_FINAL_DEPTH_FILL"
                if bool(trade.get("exit_partial_fills")) and depth_confirmed
                else "FULL_FILL_AT_CONFIRMED_DEPTH" if depth_confirmed
                else "FULL_FILL_AT_EXECUTABLE_BBO_DEPTH_UNVERIFIED"
            ),
            "exit_partial_fill_enabled": depth_confirmed,
            "exit_partial_fill_count": int(_finite_or_default(
                trade.get("exit_partial_fill_count"), 0.0
            )),
            "exit_depth_unit": self.paper_book_size_unit,
            "exit_depth_levels_used": (
                int(depth_fill.get("levels_used", 0)) if isinstance(depth_fill, Mapping) else None
            ),
            "exit_depth_fill_ratio": (
                round(_finite_or_default(depth_fill.get("fill_ratio"), 0.0), 6)
                if isinstance(depth_fill, Mapping) else None
            ),
            "exit_bbo_gap_count": int(trade.get("exit_bbo_gap_count", 0) or 0),
            "last_exit_bbo_gap_sec": _finite_or_default(trade.get("last_exit_bbo_gap_sec"), 0.0),
            "max_exit_bbo_gap_sec": _finite_or_default(trade.get("max_exit_bbo_gap_sec"), 0.0),
            "total_exit_bbo_gap_sec": _finite_or_default(trade.get("total_exit_bbo_gap_sec"), 0.0),
            "current_exit_bbo_gap_sec": _finite_or_default(trade.get("current_exit_bbo_gap_sec"), 0.0),
            "exit_bid": _finite_or_default(bbo.get("bid"), 0.0),
            "exit_ask": _finite_or_default(bbo.get("ask"), 0.0),
            "exit_bid_size": _finite_or_default(bbo.get("bid_size"), 0.0),
            "exit_ask_size": _finite_or_default(bbo.get("ask_size"), 0.0),
            "exit_top_size_raw": exit_size,
            "exit_top_size_unit": self.paper_book_size_unit if depth_confirmed else "FINAM_UNCONFIRMED",
            "exit_bbo_age_sec": round(_finite_or_default(bbo.get("age_sec"), 0.0), 3),
            "exit_spread_pct": round(_finite_or_default(bbo.get("spread_pct"), 0.0), 6),
            "exit_slippage_bps": self.paper_slippage_bps,
            "entry_commission_rub": round(entry_commission, 4),
            "exit_commission_rub": round(exit_commission, 4),
            "total_commission_rub": round(total_commission, 4),
            "gross_pnl": round(gross_pnl, 2),
            "pnl": round(net_pnl, 2),
            "pnl_percent": round(net_pct, 4),
            "fill_vs_trigger_pct": (
                round((weighted_exit_price - trigger_price) / trigger_price * 100.0 * (1 if side == "BUY" else -1), 6)
                if trigger_price > 0.0 else None
            ),
            "time_in_trade_sec": round(held_seconds, 3) if held_seconds is not None else None,
            "final_outcome": (
                "SUCCESSFUL_EXPERIENCE" if exit_reason == "TAKE_PROFIT" else
                "SIGNAL_EXIT_PROFIT" if exit_reason == "SIGNAL_REVERSAL" and net_pnl > 0.0 else
                "SIGNAL_EXIT_LOSS" if exit_reason == "SIGNAL_REVERSAL" else
                "MANUAL_CLOSE" if exit_reason == "MANUAL_CLOSE" else
                "FAILED_MISTAKE"
            ),
        })

        adverse_exit_for_reentry = bool(
            exit_reason == "STOP_LOSS"
            or (exit_reason == "SIGNAL_REVERSAL" and net_pnl < 0.0)
        )
        if adverse_exit_for_reentry:
            cooldown, recent_count = self._register_stop_loss_cooldown(ticker, side)
            closed_trade["same_side_stop_losses_in_window"] = (
                recent_count if exit_reason == "STOP_LOSS" else None
            )
            closed_trade["same_side_loss_exits_in_window"] = recent_count
            closed_trade["same_side_stop_window_sec"] = self.repeat_stop_window_sec
            closed_trade["reentry_cooldown_sec"] = cooldown
            closed_trade["reentry_cooldown_reason"] = exit_reason
            logger.warning(
                "🧊 [REENTRY LOSS COOLDOWN] %s %s: reason=%s adverse_exits=%d за %.0f сек.; "
                "повторный вход этой стороной заблокирован на %.0f сек.",
                ticker, side, exit_reason, recent_count, self.repeat_stop_window_sec, cooldown,
            )
        else:
            closed_trade["same_side_stop_losses_in_window"] = None
            closed_trade["same_side_loss_exits_in_window"] = None
            closed_trade["reentry_cooldown_sec"] = 0.0
            closed_trade["reentry_cooldown_reason"] = None
        closed_trade["shadow_be_outcome"] = (
            "TRIGGERED" if bool(trade.get("shadow_be_triggered"))
            else "ARMED_NOT_TRIGGERED" if bool(trade.get("shadow_be_armed"))
            else "NOT_ARMED"
        )
        closed_trade.update(build_paper_mfe_reconciliation(closed_trade, net_pnl))

        await db.set_json(f"piluitus:trade:{order_id}", closed_trade)
        trade.update(closed_trade)

        # Keep a dedicated bounded realized-PAPER journal; the dashboard's
        # 100-row trade_history is intentionally not the analytics source.
        try:
            await db.push_to_list(
                PAPER_CLOSED_TRADES_STORAGE_KEY,
                closed_trade,
                max_len=PAPER_CLOSED_TRADES_STORAGE_LIMIT,
            )
        except Exception as journal_exc:
            logger.critical(
                "PAPER trade %s закрыта, но durable performance journal не записан: %s",
                order_id, journal_exc, exc_info=True,
            )
        paper_performance_tracker.record(closed_trade)

        try:
            await db.push_to_list("piluitus:trade_history", closed_trade, max_len=100)
        except Exception as history_exc:
            logger.error(
                "Позиция %s закрыта в основном журнале, но запись истории не удалась: %s",
                order_id, history_exc,
            )

        if self.paper_positions.get(ticker) is trade:
            self.paper_positions.pop(ticker, None)
        self.closed_trades.append(dict(closed_trade))
        self._last_bbo_exit_warning_at.pop(ticker, None)
        last_exit_logs = getattr(self, "_last_exit_status_log_at", None)
        if isinstance(last_exit_logs, dict):
            order_prefix = f"{order_id}:"
            for log_key in list(last_exit_logs):
                if str(log_key).startswith(order_prefix):
                    last_exit_logs.pop(log_key, None)
        logger.warning(
            "💾 [PAPER JOURNAL] Сделка %s (%s) закрыта. Gross=%+.2f₽, commission=%.2f₽, Net=%+.2f₽; "
            "qty=%d; entry=%.4f; exit=%.4f; source=%s; reason=%s; top_size_raw=%.2f raw_unit=%s; "
            "fill_model=%s depth_unit=%s; BBO_gap=%d episodes total=%.1fs max=%.1fs; "
            "trigger_to_fresh_BBO=%.3fs; MFE=%.4f%%; MAE=%.4f%%; held=%.1fs",
            order_id, ticker, gross_pnl, total_commission, net_pnl, share_qty,
            entry_price, exit_price, closed_trade["exit_price_source"], exit_reason,
            exit_size, closed_trade.get("exit_top_size_unit", "UNKNOWN"),
            closed_trade.get("exit_fill_model", "UNKNOWN"),
            closed_trade.get("exit_top_size_unit", "UNKNOWN"),
            int(closed_trade.get("exit_bbo_gap_count", 0) or 0),
            _finite_or_default(closed_trade.get("total_exit_bbo_gap_sec"), 0.0),
            _finite_or_default(closed_trade.get("max_exit_bbo_gap_sec"), 0.0),
            _finite_or_default(closed_trade.get("trigger_to_executable_bbo_delay_sec"), -1.0),
            _finite_or_default(trade.get("max_favorable_excursion_pct"), 0.0),
            _finite_or_default(trade.get("max_adverse_excursion_pct"), 0.0),
            held_seconds if held_seconds is not None else -1.0,
        )

        try:
            import tg_bot
            current_bot = getattr(tg_bot, "bot", None)
            chat_id = os.getenv("TELEGRAM_USER_ID")
            if current_bot and chat_id:
                message = (
                    f"🎯 **PAPER-ПОЗИЦИЯ ЗАКРЫТА:** {ticker} ({side})\n"
                    f"💰 Gross: `{gross_pnl:+.2f} ₽`\n"
                    f"Комиссия: `{total_commission:.2f} ₽`\n"
                    f"Чистый PnL: `{net_pnl:+.2f} ₽`\n"
                    f"📝 Причина: `{exit_reason}`\n"
                    f"📍 Исполнение: `{exit_price:.4f} ₽` ({closed_trade['exit_price_source']})"
                )
                async def _safe_send(bot, target, txt):
                    try:
                        async with asyncio.timeout(2.0):
                            await bot.send_message(chat_id=target, text=txt, parse_mode="Markdown")
                    except Exception:
                        pass
                asyncio.create_task(_safe_send(current_bot, chat_id, message))
        except Exception:
            pass
        return closed_trade

    @staticmethod
    def _track_exit_bbo_gap(trade: TradeRecord, now_monotonic: float, *, fresh: bool) -> float | None:
        """Track stale executable-BBO episodes without ever using stale prices."""
        started = _finite_or_default(trade.get("exit_bbo_gap_started_monotonic"), 0.0)
        if not fresh:
            if started <= 0.0:
                started = now_monotonic
                trade["exit_bbo_gap_started_monotonic"] = started
                trade["exit_bbo_gap_count"] = int(trade.get("exit_bbo_gap_count", 0) or 0) + 1
            duration = max(0.0, now_monotonic - started)
            trade["current_exit_bbo_gap_sec"] = round(duration, 3)
            trade["max_exit_bbo_gap_sec"] = round(max(_finite_or_default(trade.get("max_exit_bbo_gap_sec"), 0.0), duration), 3)
            return None
        if started > 0.0:
            duration = max(0.0, now_monotonic - started)
            trade["last_exit_bbo_gap_sec"] = round(duration, 3)
            trade["max_exit_bbo_gap_sec"] = round(max(_finite_or_default(trade.get("max_exit_bbo_gap_sec"), 0.0), duration), 3)
            trade["total_exit_bbo_gap_sec"] = round(_finite_or_default(trade.get("total_exit_bbo_gap_sec"), 0.0) + duration, 3)
            trade.pop("exit_bbo_gap_started_monotonic", None)
            trade["current_exit_bbo_gap_sec"] = 0.0
            return duration
        trade["current_exit_bbo_gap_sec"] = 0.0
        return None

    def _should_log_paper_exit_status(
        self,
        order_id: str,
        event_type: str,
        now_monotonic: float | None = None,
    ) -> bool:
        """Throttle repetitive BBO wait/recovery messages per order and event type."""
        order_key = str(order_id or "").strip()
        event_key = str(event_type or "status").strip().lower()[:24] or "status"
        if not order_key:
            return True
        last_logs = getattr(self, "_last_exit_status_log_at", None)
        if not isinstance(last_logs, dict):
            last_logs = {}
            self._last_exit_status_log_at = last_logs
        interval = _finite_or_default(
            getattr(self, "paper_exit_status_log_interval_sec", 300.0), 300.0
        )
        interval = min(900.0, max(60.0, interval if math.isfinite(interval) else 300.0))
        now = time.monotonic() if now_monotonic is None else _finite_or_default(now_monotonic, math.nan)
        if not math.isfinite(now) or now < 0.0:
            return False
        key = f"{order_key}:{event_key}"
        if key in last_logs:
            previous = _finite_or_default(last_logs.get(key), now)
            if now - previous < interval:
                return False
        last_logs[key] = now
        return True

    async def monitor_paper_positions(
        self,
        ticker: str,
        current_price: float,
        db: DBManager,
        *,
        event_source: str = "LAST_TRADE",
        event_timestamp: object = None,
    ):
        """Latch SL/TP on market events; execute only against a fresh executable BBO."""
        if not self.paper_mode:
            # This monitor never places a LIVE exit order.
            return
        if self._maintenance_active:
            return

        trade_obj: object = self.paper_positions.get(ticker)
        trade_map = _as_string_mapping(trade_obj)
        if trade_map is None or trade_map.get("status") != "OPEN":
            return
        trade = cast(TradeRecord, trade_map)

        order_id = str(trade.get("id", ""))
        if not order_id or order_id in self._lock_closing:
            return

        try:
            observed_last_price = float(current_price)
            entry_price = float(trade.get("entry_price", 0.0))
            if (
                not math.isfinite(observed_last_price) or observed_last_price <= 0.0
                or not math.isfinite(entry_price) or entry_price <= 0.0
            ):
                return

            side = str(trade.get("side", "BUY")).upper()
            if side not in {"BUY", "SELL"}:
                logger.error("Некорректная сторона PAPER-позиции %s: %s", order_id, side)
                return

            sign = 1 if side == "BUY" else -1
            saved_lot_size = self._lot_size_for_trade(ticker, trade)
            share_qty = int(trade.get("volume") or (
                int(trade.get("lots", 1)) * saved_lot_size
            ))
            if share_qty <= 0:
                logger.error("Некорректный объём позиции %s: %s", order_id, share_qty)
                return

            default_sl = entry_price * (0.995 if side == "BUY" else 1.005)
            default_tp = entry_price * (1.015 if side == "BUY" else 0.985)
            stop_loss = float(trade.get("stop_loss") or default_sl)
            take_profit = float(trade.get("take_profit") or default_tp)
            initial_stop_loss = _finite_or_default(
                trade.get("initial_stop_loss"), stop_loss
            )
            if side == "BUY" and not (
                0.0 < initial_stop_loss < entry_price < take_profit
                and initial_stop_loss <= stop_loss < take_profit
            ):
                logger.error("Некорректные SL/TP в PAPER-позиции %s; монитор закрытия остановлен.", order_id)
                return
            if side == "SELL" and not (
                0.0 < take_profit < entry_price < initial_stop_loss
                and take_profit < stop_loss <= initial_stop_loss
            ):
                logger.error("Некорректные SL/TP в PAPER-позиции %s; монитор закрытия остановлен.", order_id)
                return

            if str(event_source or "LAST_TRADE").upper() == "LAST_TRADE":
                self._capture_paper_exit_trigger(
                    ticker, trade, observed_last_price, source="LAST_TRADE"
                )

            # Excursion stats use every observed last trade; exit decisions below
            # use the executable side of a fresh two-sided BBO.
            observed_signed_pct = ((observed_last_price - entry_price) / entry_price) * 100.0 * sign
            observed_signed_rub = (observed_last_price - entry_price) * share_qty * sign
            max_fav_pct = max(
                float(trade.get("max_favorable_excursion_pct", 0.0) or 0.0),
                observed_signed_pct,
            )
            max_adv_pct = min(
                float(trade.get("max_adverse_excursion_pct", 0.0) or 0.0),
                observed_signed_pct,
            )
            max_fav_rub = max(
                float(trade.get("max_favorable_excursion_rub", 0.0) or 0.0),
                observed_signed_rub,
            )
            max_adv_rub = min(
                float(trade.get("max_adverse_excursion_rub", 0.0) or 0.0),
                observed_signed_rub,
            )
            initial_stop_distance = abs(entry_price - initial_stop_loss)
            initial_stop_distance_pct = (
                initial_stop_distance / entry_price * 100.0
                if entry_price > 0 else 0.0
            )
            trade.update({
                "max_favorable_excursion_pct": round(max_fav_pct, 6),
                "max_adverse_excursion_pct": round(max_adv_pct, 6),
                "max_favorable_excursion_rub": round(max_fav_rub, 4),
                "max_adverse_excursion_rub": round(max_adv_rub, 4),
                "max_favorable_excursion_r": round(
                    max_fav_pct / initial_stop_distance_pct, 4
                ) if initial_stop_distance_pct > 0 else 0.0,
                "max_adverse_excursion_r": round(
                    max_adv_pct / initial_stop_distance_pct, 4
                ) if initial_stop_distance_pct > 0 else 0.0,
                "observed_last_price": observed_last_price,
            })

            bbo = self._latest_fresh_exit_quote(ticker, side)
            if bbo is None:
                self._track_exit_bbo_gap(trade, time.monotonic(), fresh=False)
                pending_exit = str(trade.get("pending_exit_reason") or "").upper()
                # Once an exit trigger has fired, do not let a calendar REST lookup delay
                # the trigger audit or persistence; only a fresh executable BBO
                # can release the pending close.
                market_state = (
                    {}
                    if pending_exit in PAPER_EXIT_TERMINAL_REASONS
                    else await self._market_session_status(ticker)
                )
                if pending_exit in PAPER_EXIT_TERMINAL_REASONS:
                    wait_state = "EXIT_TRIGGERED_WAITING_FOR_BBO"
                    wait_reason = f"{pending_exit}: триггер зафиксирован; ожидается свежая исполнимая сторона BBO"
                elif market_state.get("known") and not market_state.get("is_open"):
                    wait_state = "MARKET_CLOSED"
                    wait_reason = "биржевая сессия закрыта; позиция сохранена до следующего доступного BBO"
                elif not market_state.get("known"):
                    wait_state = "WAITING_FOR_BBO"
                    wait_reason = "календарь недоступен или исполнимый BBO ещё не получен"
                else:
                    wait_state = "WAITING_FOR_BBO"
                    wait_reason = "сессия открыта, но свежая исполнимая сторона BBO отсутствует"
                wait_now = datetime.now().astimezone()
                wait_now_iso = wait_now.isoformat(timespec="milliseconds")
                wait_started = (
                    trade.get("exit_trigger_timestamp")
                    if pending_exit in PAPER_EXIT_TERMINAL_REASONS
                    else trade.get("exit_wait_started_at")
                )
                if not wait_started:
                    wait_started = wait_now_iso
                wait_elapsed = _timestamp_age_seconds(wait_started, now=wait_now) or 0.0
                trade["exit_wait_started_at"] = str(wait_started)
                trade["exit_wait_last_checked_at"] = wait_now_iso
                trade["exit_wait_retry_count"] = (
                    int(_finite_or_default(trade.get("exit_wait_retry_count"), 0.0)) + 1
                )
                trade["exit_wait_duration_sec"] = round(wait_elapsed, 3)
                stall_threshold = _finite_or_default(
                    getattr(Settings, "PAPER_EXIT_STALL_ALERT_SEC", 10.0), 10.0
                )
                stall_log_interval = _finite_or_default(
                    getattr(Settings, "PAPER_EXIT_STALL_LOG_INTERVAL_SEC", 30.0), 30.0
                )
                stall_last_alert_age = _timestamp_age_seconds(
                    trade.get("exit_stall_last_alert_at"), now=wait_now
                )
                if pending_exit in PAPER_EXIT_TERMINAL_REASONS and wait_elapsed >= stall_threshold:
                    wait_state = "EXIT_TRIGGERED_STALLED_WAITING_FOR_BBO"
                    wait_reason = (
                        f"{pending_exit}: ожидание свежего исполнимого BBO "
                        f"{wait_elapsed:.1f}s; закрытие без подтверждённой цены запрещено"
                    )
                    if (
                        stall_last_alert_age is None
                        or stall_last_alert_age >= stall_log_interval
                    ):
                        trade["exit_stall_last_alert_at"] = wait_now_iso
                        raw_quote_state = (
                            self.screener.quotes.get(ticker, {})
                            if self.screener is not None else {}
                        )
                        quote_state = _as_string_mapping(raw_quote_state) or {}
                        now_mono = time.monotonic()
                        bid_seen = _quote_side_freshness_seen(quote_state, "BID")
                        ask_seen = _quote_side_freshness_seen(quote_state, "ASK")
                        book_seen = _finite_or_default(quote_state.get("last_order_book_seen"), 0.0)
                        bid_age = now_mono - bid_seen if bid_seen > 0.0 else math.inf
                        ask_age = now_mono - ask_seen if ask_seen > 0.0 else math.inf
                        book_age = now_mono - book_seen if book_seen > 0.0 else math.inf
                        logger.error(
                            "[PAPER EXIT STALLED] %s %s reason=%s waiting=%.1fs retries=%d "
                            "required_side=%s bid_age=%s ask_age=%s book_age=%s; "
                            "позиция остаётся OPEN, требуется свежий исполнимый BBO.",
                            ticker, side, pending_exit, wait_elapsed,
                            int(trade["exit_wait_retry_count"]),
                            "BID" if side == "BUY" else "ASK",
                            f"{bid_age:.2f}s" if math.isfinite(bid_age) else "нет",
                            f"{ask_age:.2f}s" if math.isfinite(ask_age) else "нет",
                            f"{book_age:.2f}s" if math.isfinite(book_age) else "нет",
                        )
                previous_wait_state = str(trade.get("exit_monitor_state") or "")
                if previous_wait_state != wait_state:
                    trade["exit_monitor_state"] = wait_state
                    trade["exit_monitor_wait_reason"] = wait_reason
                    if self._should_log_paper_exit_status(
                        order_id, "wait", time.monotonic()
                    ):
                        logger.warning(
                            "⏸️ [PAPER POSITION WAIT] %s %s: %s; позиция и SL/TP сохранены, "
                            "закрытие будет проверено после появления свежего исполнимого BBO.",
                            ticker, side, wait_reason,
                        )
                exit_transaction_side = "SELL" if side == "BUY" else "BUY"
                estimated_exit_price = self._apply_paper_slippage(observed_last_price, exit_transaction_side)
                estimated_gross_pnl = (estimated_exit_price - entry_price) * share_qty * sign
                estimated_exit_commission = (
                    estimated_exit_price * share_qty
                    * _finite_or_default(trade.get("commission_pct_per_side"), self.paper_commission_pct) / 100.0
                )
                estimated_net_pnl = estimated_gross_pnl - _finite_or_default(
                    trade.get("entry_commission_rub"), 0.0
                ) - estimated_exit_commission
                entry_notional = _finite_or_default(trade.get("notional_entry_rub"), entry_price * share_qty)
                trade["current_price"] = observed_last_price
                trade["pnl"] = round(
                    _finite_or_default(trade.get("realized_net_pnl_rub"), 0.0)
                    + estimated_net_pnl, 2
                )
                trade["gross_pnl"] = round(
                    _finite_or_default(trade.get("realized_gross_pnl_rub"), 0.0)
                    + estimated_gross_pnl, 2
                )
                trade["estimated_exit_price"] = estimated_exit_price
                trade["estimated_exit_commission_rub"] = round(
                    _finite_or_default(trade.get("realized_exit_commission_rub"), 0.0)
                    + estimated_exit_commission, 4
                )
                trade["pnl_percent"] = round(trade["pnl"] / entry_notional * 100.0, 4) if entry_notional > 0 else 0.0
                trade["current_pnl_source"] = "LAST_TRADE_ESTIMATE"
                if pending_exit in PAPER_EXIT_TERMINAL_REASONS:
                    if not bool(trade.get("exit_trigger_wait_logged")):
                        trigger_at = _finite_or_default(trade.get("exit_trigger_monotonic"), 0.0)
                        delay = max(0.0, time.monotonic() - trigger_at) if trigger_at > 0.0 else 0.0
                        logger.warning(
                            "⏳ [PAPER EXIT TRIGGER WAIT] %s %s: %s; wait=%.3fs; "
                            "last_trade=%.6f; execution is deferred until fresh BBO.",
                            ticker, side, pending_exit, delay, observed_last_price,
                        )
                        trade["exit_trigger_wait_logged"] = True
                    await db.set_json(f"piluitus:trade:{order_id}", trade)
                now_mono = time.monotonic()
                previous_gap_count = int(_finite_or_default(trade.get("exit_bbo_gap_count"), 0.0))
                self._track_exit_bbo_gap(trade, now_mono, fresh=False)
                gap_started = int(_finite_or_default(trade.get("exit_bbo_gap_count"), 0.0)) > previous_gap_count
                retry_checkpoint = int(_finite_or_default(trade.get("exit_wait_retry_count"), 0.0)) % 10 == 0
                if gap_started or retry_checkpoint:
                    # Persist outage starts and bounded retry checkpoints. This
                    # survives a restart without writing to Redis on every poll.
                    try:
                        await db.set_json(f"piluitus:trade:{order_id}", trade)
                    except Exception as persist_exc:
                        logger.warning(
                            "[PAPER BBO GAP PERSIST] %s: не удалось сохранить состояние ожидания: %s",
                            ticker, persist_exc,
                        )
                last_warn = self._last_bbo_exit_warning_at.get(ticker, 0.0)
                if now_mono - last_warn >= self.paper_exit_status_log_interval_sec:
                    quote_obj: object = (
                        self.screener.quotes.get(ticker, {})
                        if self.screener is not None else {}
                    )
                    quote = _as_string_mapping(quote_obj) or {}
                    required_side = "Bid" if side == "BUY" else "Ask"
                    executable_side = "BID" if side == "BUY" else "ASK"
                    bid_value = _finite_or_default(quote.get("bid", 0.0), 0.0)
                    ask_value = _finite_or_default(quote.get("ask", 0.0), 0.0)
                    try:
                        seen_at = _quote_side_freshness_seen(quote, executable_side)
                        side_age = time.monotonic() - seen_at if seen_at > 0.0 else math.inf
                    except (TypeError, ValueError, AttributeError):
                        side_age = math.inf
                    # Report the exact same effective TTL used by
                    # _latest_fresh_exit_quote(); a separate EXIT_MAX_AGE value
                    # previously made healthy (<2s) quotes appear inconsistent.
                    configured_warning_age = (
                        getattr(self.screener, "bbo_max_age_sec", None)
                        if self.screener is not None else None
                    )
                    if configured_warning_age is None:
                        configured_warning_age = os.getenv(
                            "PILUITUS_BBO_MAX_AGE_SEC",
                            os.getenv("PILUITUS_BBO_EXIT_MAX_AGE_SEC", "2.0"),
                        )
                    warning_max_age = _finite_or_default(configured_warning_age, 2.0)
                    if not math.isfinite(warning_max_age) or warning_max_age <= 0.0:
                        warning_max_age = 2.0
                    warning_max_age = min(5.0, max(0.25, warning_max_age))

                    def _quote_age(field: str) -> float:
                        stamp = _finite_or_default(quote.get(field, 0.0), 0.0)
                        age = time.monotonic() - stamp if stamp > 0.0 else math.inf
                        return age if math.isfinite(age) and age >= 0.0 else math.inf

                    book_event_age = _quote_age("last_order_book_event_seen")
                    book_receive_age = _quote_age("last_order_book_received")
                    bid_confirm_age = _quote_age("last_bid_confirmed_seen")
                    ask_confirm_age = _quote_age("last_ask_confirmed_seen")
                    bid_source_receive_age = _quote_age("last_bid_source_received_seen")
                    ask_source_receive_age = _quote_age("last_ask_source_received_seen")
                    if bid_value > 0.0 and ask_value > 0.0 and ask_value < bid_value:
                        guard_reason = "пересекающийся BBO (Ask ниже Bid)"
                    elif (bid_value if side == "BUY" else ask_value) <= 0.0:
                        guard_reason = f"отсутствует исполнимая сторона {required_side}"
                    elif not math.isfinite(side_age) or side_age > warning_max_age:
                        guard_reason = f"сторона {required_side} устарела"
                    elif side_age < 0.0:
                        guard_reason = f"временная метка стороны {required_side} находится в будущем"
                    else:
                        guard_reason = "BBO не прошёл проверку исполнимости"
                    age_text = f"{side_age:.2f}s" if math.isfinite(side_age) else "нет метки"
                    logger.warning(
                        "⏸️ [PAPER EXIT GUARD] %s: %s; executable_age=%s, лимит=%.2fs, "
                        "Bid=%.4f Ask=%.4f; book_valid=%s event_age=%s receive_age=%s "
                        "bid_source_receive_age=%s ask_source_receive_age=%s "
                        "bid_confirm_age=%s ask_confirm_age=%s; SL/TP отложены, last=%.4f.",
                        ticker, guard_reason, age_text, warning_max_age,
                        bid_value, ask_value, bool(quote.get("order_book_valid", False)),
                        f"{book_event_age:.2f}s" if math.isfinite(book_event_age) else "нет",
                        f"{book_receive_age:.2f}s" if math.isfinite(book_receive_age) else "нет",
                        f"{bid_source_receive_age:.2f}s" if math.isfinite(bid_source_receive_age) else "нет",
                        f"{ask_source_receive_age:.2f}s" if math.isfinite(ask_source_receive_age) else "нет",
                        f"{bid_confirm_age:.2f}s" if math.isfinite(bid_confirm_age) else "нет",
                        f"{ask_confirm_age:.2f}s" if math.isfinite(ask_confirm_age) else "нет",
                        observed_last_price,
                    )
                    self._last_bbo_exit_warning_at[ticker] = now_mono
                return

            gap_duration = self._track_exit_bbo_gap(trade, time.monotonic(), fresh=True)
            if gap_duration is not None:
                try:
                    await db.set_json(f"piluitus:trade:{order_id}", trade)
                except Exception as persist_exc:
                    logger.warning(
                        "[PAPER BBO GAP PERSIST] %s: не удалось сохранить восстановленный BBO: %s",
                        ticker, persist_exc,
                    )
                if self._should_log_paper_exit_status(
                    order_id, "recovery", time.monotonic()
                ):
                    logger.warning(
                        "[PAPER BBO GAP RECOVERED] %s %s: gap=%.3fs max_gap=%.3fs total_gap=%.3fs; "
                        "SL/TP monitor resumed only on fresh executable BBO.",
                        ticker, side, gap_duration,
                        _finite_or_default(trade.get("max_exit_bbo_gap_sec"), 0.0),
                        _finite_or_default(trade.get("total_exit_bbo_gap_sec"), 0.0),
                    )

            # A coherent executable BBO has returned; resume the monitor without
            # manufacturing a fill or changing the saved SL/TP levels.
            if str(trade.get("exit_monitor_state") or "") != "ACTIVE":
                previous_reason = str(trade.get("exit_monitor_wait_reason") or "ожидание BBO")
                wait_elapsed = _timestamp_age_seconds(trade.get("exit_wait_started_at"))
                if wait_elapsed is not None:
                    trade["exit_last_wait_duration_sec"] = round(wait_elapsed, 3)
                    trade["exit_max_wait_duration_sec"] = round(max(
                        wait_elapsed,
                        _finite_or_default(trade.get("exit_max_wait_duration_sec"), 0.0),
                    ), 3)
                trade["exit_wait_resumed_at"] = datetime.now().astimezone().isoformat(
                    timespec="milliseconds"
                )
                trade["exit_monitor_state"] = "ACTIVE"
                trade.pop("exit_monitor_wait_reason", None)
                trade.pop("exit_wait_started_at", None)
                if gap_duration is None and self._should_log_paper_exit_status(
                    order_id, "resume", time.monotonic()
                ):
                    logger.info(
                        "▶️ [PAPER POSITION RESUMED] %s %s: получен свежий исполнимый BBO; "
                        "мониторинг SL/TP продолжен (предыдущее состояние: %s).",
                        ticker, side, previous_reason,
                    )

            # Closing a long means selling at Bid; closing a short means buying at Ask.
            executable_exit_price = float(bbo["executable_price"])
            if not math.isfinite(executable_exit_price) or executable_exit_price <= 0.0:
                return

            # BBO-based excursions are separate from legacy last-trade MFE/MAE.
            bbo_signed_pct = ((executable_exit_price - entry_price) / entry_price) * 100.0 * sign
            bbo_signed_rub = (executable_exit_price - entry_price) * share_qty * sign
            trade["max_favorable_bbo_excursion_pct"] = round(max(
                _finite_or_default(trade.get("max_favorable_bbo_excursion_pct"), 0.0),
                bbo_signed_pct,
            ), 6)
            trade["max_adverse_bbo_excursion_pct"] = round(min(
                _finite_or_default(trade.get("max_adverse_bbo_excursion_pct"), 0.0),
                bbo_signed_pct,
            ), 6)
            trade["max_favorable_bbo_excursion_rub"] = round(max(
                _finite_or_default(trade.get("max_favorable_bbo_excursion_rub"), 0.0),
                bbo_signed_rub,
            ), 4)
            trade["max_adverse_bbo_excursion_rub"] = round(min(
                _finite_or_default(trade.get("max_adverse_bbo_excursion_rub"), 0.0),
                bbo_signed_rub,
            ), 4)
            previous_high_water = _finite_or_default(
                trade.get("paper_trailing_high_water_price"), entry_price
            )
            high_water_price = (
                max(previous_high_water, executable_exit_price)
                if side == "BUY"
                else min(previous_high_water, executable_exit_price)
            )
            trade["paper_trailing_high_water_price"] = round(high_water_price, 8)

            # Actual PAPER break-even: after the initial-risk R threshold, tighten
            # the stop to net BE (both commission sides and configured slippage).
            # Only a fresh executable BBO may arm it; persist before treating it as active.
            favorable_r = (
                bbo_signed_rub / (share_qty * initial_stop_distance)
                if initial_stop_distance > 0.0 else 0.0
            )
            breakeven_arm = self._paper_breakeven_arm_threshold_r(
                ticker, trade, initial_stop_distance, share_qty
            )
            if (
                bool(getattr(self, "paper_breakeven_enabled", False))
                and not bool(trade.get("paper_breakeven_armed"))
                and initial_stop_distance > 0.0
                and favorable_r >= breakeven_arm["arm_r"]
            ):
                previous_fields = {
                    key: (key in trade, trade.get(key))
                    for key in (
                        "initial_stop_loss",
                        "stop_loss",
                        "paper_breakeven_armed",
                        "paper_breakeven_stop_price",
                        "paper_breakeven_raw_stop_price",
                        "paper_breakeven_armed_timestamp",
                        "paper_breakeven_effective_arm_r",
                        "paper_breakeven_cost_to_be_r",
                        "stop_loss_stage",
                    )
                }
                armed_stop = self._arm_paper_breakeven_stop(
                    ticker, trade, executable_exit_price
                )
                if armed_stop is not None:
                    trade["paper_breakeven_effective_arm_r"] = breakeven_arm["arm_r"]
                    trade["paper_breakeven_cost_to_be_r"] = breakeven_arm["cost_break_even_r"]
                    try:
                        await db.set_json(f"piluitus:trade:{order_id}", trade)
                    except Exception as persist_exc:
                        for key, (existed, old_value) in previous_fields.items():
                            if existed:
                                trade[key] = old_value
                            else:
                                trade.pop(key, None)
                        logger.error(
                            "[PAPER BREAKEVEN PERSIST] %s: stop was not activated because "
                            "the updated position could not be persisted: %s",
                            ticker, persist_exc, exc_info=True,
                        )
                    else:
                        stop_loss = armed_stop
                        logger.warning(
                            "🛡️ [PAPER BREAKEVEN ARMED] %s %s: favorable=%.2fR "
                            "arm=%.2fR cost_BE=%.2fR buffer=%.2fR "
                            "net_BE_stop=%.6f raw=%.6f; previous_SL=%.6f; stage=BREAKEVEN.",
                            ticker, side, favorable_r, breakeven_arm["arm_r"],
                            breakeven_arm["cost_break_even_r"], breakeven_arm["buffer_r"],
                            armed_stop,
                            _finite_or_default(trade.get("paper_breakeven_raw_stop_price"), 0.0),
                            _finite_or_default(previous_fields["stop_loss"][1], 0.0),
                        )

            # Once the executable BBO has advanced far enough, protect a portion
            # of the best unrealized move. Persist the tighter stop before using it.
            trailing_previous_fields = {
                key: (key in trade, trade.get(key))
                for key in (
                    "stop_loss",
                    "paper_trailing_armed",
                    "paper_trailing_stop_price",
                    "paper_trailing_high_water_price",
                    "paper_trailing_armed_timestamp",
                    "paper_trailing_updated_timestamp",
                    "paper_trailing_favorable_r_at_update",
                    "paper_trailing_adaptive_gap_distance",
                    "paper_trailing_adaptation",
                    "paper_adaptive_initial_stop_distance",
                    "paper_adaptive_initial_adaptation",
                    "paper_adaptive_initial_stop_updated_at",
                    "stop_loss_stage",
                )
            }
            atr_snapshot: Mapping[str, Any] = {}
            try:
                if self.screener is not None:
                    raw_atr_snapshot = self.screener.minute_bar_patterns.get_atr_snapshot(
                        ticker, period=14
                    )
                    if isinstance(raw_atr_snapshot, Mapping):
                        atr_snapshot = raw_atr_snapshot
            except (TypeError, ValueError, AttributeError, OverflowError):
                atr_snapshot = {}
            current_atr_value = _finite_or_default(atr_snapshot.get("atr"), 0.0)
            current_atr_periods = int(_finite_or_default(atr_snapshot.get("periods"), 0.0))
            if current_atr_periods < 5 or current_atr_value <= 0.0:
                current_atr_value = _finite_or_default(trade.get("atr_at_entry"), 0.0)
            current_spread_value = max(
                0.0,
                _finite_or_default(bbo.get("ask"), 0.0)
                - _finite_or_default(bbo.get("bid"), 0.0),
            )
            raw_current_exit_top_size = (
                bbo.get("bid_size") if side == "BUY" else bbo.get("ask_size")
            )
            parsed_current_exit_top_size = _finite_or_default(
                raw_current_exit_top_size, math.nan
            )
            current_exit_top_size = (
                parsed_current_exit_top_size
                if math.isfinite(parsed_current_exit_top_size) and parsed_current_exit_top_size >= 0.0
                else None
            )
            trailing_market_context = {
                "entry_atr": _finite_or_default(trade.get("atr_at_entry"), 0.0),
                "current_atr": current_atr_value,
                "entry_spread": max(
                    0.0,
                    _finite_or_default(trade.get("entry_ask"), 0.0)
                    - _finite_or_default(trade.get("entry_bid"), 0.0),
                ),
                "current_spread": current_spread_value,
                "entry_exit_top_size_raw": _finite_or_default(
                    trade.get("entry_exit_top_size_raw"), 0.0
                ),
                "current_exit_top_size_raw": current_exit_top_size,
            }
            trailing_stop = self._update_paper_trailing_stop(
                ticker, trade, executable_exit_price, trailing_market_context
            )
            if trailing_stop is not None:
                try:
                    await db.set_json(f"piluitus:trade:{order_id}", trade)
                except Exception as persist_exc:
                    for key, (existed, old_value) in trailing_previous_fields.items():
                        if existed:
                            trade[key] = old_value
                        else:
                            trade.pop(key, None)
                    logger.error(
                        "[PAPER TRAILING STOP PERSIST] %s: tighter stop was not activated "
                        "because the updated position could not be persisted: %s",
                        ticker, persist_exc, exc_info=True,
                    )
                else:
                    stop_loss = trailing_stop
                    adaptive_stage = str(trade.get("stop_loss_stage") or "TRAILING")
                    if adaptive_stage == "ADAPTIVE_INITIAL":
                        logger.info(
                            "[PAPER ADAPTIVE INITIAL SL] %s %s stop=%.6f distance=%.6f; "
                            "risk only tightened; volatility/spread/liquidity diagnostics=%s.",
                            ticker, side, trailing_stop,
                            _finite_or_default(trade.get("paper_adaptive_initial_stop_distance"), 0.0),
                            trade.get("paper_adaptive_initial_adaptation", {}),
                        )
                    else:
                        logger.warning(
                            "🛡️ [PAPER TRAILING STOP] %s %s: high_water=%.6f favorable=%.2fR "
                            "trailing_SL=%.6f gap=%.6fR=%.6f ₽ ATR_ratio=%.3f spread_buffer=%.6f "
                            "liquidity_ratio=%s.",
                            ticker, side, high_water_price,
                            _finite_or_default(trade.get("paper_trailing_favorable_r_at_update"), 0.0),
                            trailing_stop,
                            _finite_or_default(trade.get("paper_trailing_adaptive_gap_distance"), 0.0)
                            / max(initial_stop_distance, 1e-12),
                            _finite_or_default(trade.get("paper_trailing_adaptive_gap_distance"), 0.0),
                            _finite_or_default(trade.get("paper_trailing_adaptation", {}).get("atr_ratio"), 1.0),
                            _finite_or_default(trade.get("paper_trailing_adaptation", {}).get("spread_buffer"), 0.0),
                            trade.get("paper_trailing_adaptation", {}).get("liquidity_ratio"),
                        )

            # Keep the former shadow BE as an independent benchmark for later
            # analysis; its R denominator always remains the initial stop distance.
            if self.shadow_be_enabled:
                if not bool(trade.get("shadow_be_armed")) and favorable_r >= self.shadow_be_arm_r:
                    shadow_trigger = self._calculate_shadow_be_raw_trigger_price(
                        entry_price,
                        side,
                        share_qty,
                        _finite_or_default(trade.get("entry_commission_rub"), 0.0),
                        _finite_or_default(trade.get("commission_pct_per_side"), self.paper_commission_pct),
                        self.paper_slippage_bps,
                    )
                    if shadow_trigger > 0.0:
                        trade["shadow_be_armed"] = True
                        trade["shadow_be_trigger_price"] = round(shadow_trigger, 6)
                        trade["shadow_be_favorable_r_at_arm"] = round(favorable_r, 4)
                        trade["shadow_be_armed_timestamp"] = datetime.now().astimezone().isoformat(timespec="milliseconds")
                        logger.info(
                            "🧪 [SHADOW BE ARMED] %s %s: BBO достиг %.2fR; гипотетический net-BE stop=%.6f; "
                            "shadow benchmark; активный PAPER stop учитывается отдельно.",
                            ticker, side, favorable_r, shadow_trigger,
                        )
                if bool(trade.get("shadow_be_armed")) and not bool(trade.get("shadow_be_triggered")):
                    shadow_trigger = _finite_or_default(trade.get("shadow_be_trigger_price"), 0.0)
                    shadow_hit = (
                        shadow_trigger > 0.0 and (
                            (side == "BUY" and executable_exit_price <= shadow_trigger)
                            or (side == "SELL" and executable_exit_price >= shadow_trigger)
                        )
                    )
                    if shadow_hit:
                        exit_transaction_side = "SELL" if side == "BUY" else "BUY"
                        shadow_fill = self._apply_paper_slippage(executable_exit_price, exit_transaction_side)
                        shadow_gross = (shadow_fill - entry_price) * share_qty * sign
                        shadow_fee = shadow_fill * share_qty * (
                            _finite_or_default(trade.get("commission_pct_per_side"), self.paper_commission_pct) / 100.0
                        )
                        shadow_net = shadow_gross - _finite_or_default(
                            trade.get("entry_commission_rub"), 0.0
                        ) - shadow_fee
                        trade["shadow_be_triggered"] = True
                        trade["shadow_be_trigger_timestamp"] = datetime.now().astimezone().isoformat(timespec="milliseconds")
                        trade["shadow_be_trigger_bbo_price"] = round(executable_exit_price, 6)
                        trade["shadow_be_estimated_net_pnl_rub"] = round(shadow_net, 4)
                        logger.info(
                            "🧪 [SHADOW BE TRIGGERED] %s %s: BBO=%.6f, гипотетический net PnL=%+.4f ₽; "
                            "позиция продолжает контролироваться активным PAPER SL/TP.",
                            ticker, side, executable_exit_price, shadow_net,
                        )

            if str(trade.get("pending_exit_reason") or "").upper() not in PAPER_EXIT_TERMINAL_REASONS:
                self._capture_paper_exit_trigger(
                    ticker, trade, executable_exit_price,
                    source="EXECUTABLE_BBO", market_timestamp=event_timestamp,
                )
            exit_reason = str(trade.get("pending_exit_reason") or "").upper()
            if exit_reason not in PAPER_EXIT_TERMINAL_REASONS:
                exit_reason = ""

            # Strategy exits are evaluated only after a fresh executable BBO is
            # available and only after the hard SL/TP trigger has had priority.
            if (
                not exit_reason
                and bool(getattr(Settings, "PAPER_SIGNAL_EXIT_ENABLED", True))
            ):
                quote_obj = (
                    self.screener.quotes.get(ticker, {})
                    if getattr(self, "screener", None) is not None else {}
                )
                quote = _as_string_mapping(quote_obj) or {}
                signal_metrics_obj = quote.get("trade_metrics")
                if isinstance(signal_metrics_obj, Mapping):
                    signal = evaluate_paper_exit_signal(
                        position_side=side,
                        metrics=signal_metrics_obj,
                        sample_id=quote.get("last_trade_event_seen"),
                        favorable_r=favorable_r,
                        state=trade,
                        min_momentum_pct=getattr(Settings, "PAPER_SIGNAL_EXIT_MIN_MOMENTUM_PCT", 0.02),
                        min_flow_imbalance=getattr(Settings, "PAPER_SIGNAL_EXIT_MIN_FLOW_IMBALANCE", 0.15),
                        min_queue_imbalance=getattr(Settings, "PAPER_SIGNAL_EXIT_MIN_QUEUE_IMBALANCE", 0.10),
                        confirmations=getattr(Settings, "PAPER_SIGNAL_EXIT_CONFIRMATIONS", 2),
                        max_metrics_age_sec=getattr(Settings, "PAPER_EXIT_METRICS_MAX_AGE_SEC", 5.0),
                        partial_profit_arm_r=getattr(Settings, "PAPER_PARTIAL_PROFIT_ARM_R", 1.0),
                        partial_profit_enabled=getattr(Settings, "PAPER_PARTIAL_PROFIT_ENABLED", True),
                    )
                    trade["paper_exit_signal_diagnostics"] = signal
                    signal_action = str(signal.get("action") or "NONE")
                    if signal_action == "PARTIAL_PROFIT":
                        partial_fill = self._paper_profit_partial_fill(
                            ticker,
                            trade,
                            bbo,
                            getattr(Settings, "PAPER_PARTIAL_PROFIT_FRACTION", 0.50),
                        )
                        if partial_fill is not None:
                            logger.warning(
                                "[PAPER PROFIT SCALE-OUT] %s %s favorable=%.2fR; "
                                "confirmed opposing flow; requested=%d shares model=%s.",
                                ticker, side, favorable_r,
                                int(_finite_or_default(partial_fill.get("requested_shares"), 0.0)),
                                str(partial_fill.get("execution_model") or "DEPTH_PARTIAL_FILL"),
                            )
                            await self._finalize_paper_partial_close(
                                ticker, trade, db, bbo, partial_fill,
                                exit_reason="PROFIT_PROTECTION",
                                trigger_price=executable_exit_price,
                                observed_last_price=observed_last_price,
                            )
                            return
                        trade["paper_profit_partial_wait_reason"] = (
                            "DEPTH_UNAVAILABLE_WITH_CONFIRMED_UNIT"
                            if self.paper_book_size_unit in {"shares", "lots"}
                            else "FRESH_EXECUTABLE_BBO_OR_MINIMUM_LOT_UNAVAILABLE"
                        )
                        if self._should_log_paper_exit_status(
                            order_id, "profit_scaleout_wait", time.monotonic()
                        ):
                            logger.warning(
                                "[PAPER PROFIT SCALE-OUT WAIT] %s %s favorable=%.2fR; "
                                "partial exit plan unavailable (reason=%s). "
                                "Active net-BE/trailing protection remains in force.",
                                ticker, side, favorable_r,
                                trade["paper_profit_partial_wait_reason"],
                            )
                    elif signal_action == "SIGNAL_REVERSAL":
                        trigger_timestamp = datetime.now().astimezone().isoformat(timespec="milliseconds")
                        trade.update({
                            "pending_exit_reason": "SIGNAL_REVERSAL",
                            "pending_exit_trigger_price": executable_exit_price,
                            "exit_trigger_source": "CONFIRMED_TRADE_FLOW_REVERSAL",
                            "exit_trigger_observed_price": executable_exit_price,
                            "exit_trigger_timestamp": trigger_timestamp,
                            "exit_trigger_monotonic": time.monotonic(),
                            "exit_trigger_market_timestamp": (
                                str(event_timestamp) if event_timestamp not in (None, "") else None
                            ),
                            "exit_trigger_wait_logged": False,
                        })
                        try:
                            await db.set_json(f"piluitus:trade:{order_id}", trade)
                        except Exception as persist_exc:
                            logger.error(
                                "[PAPER SIGNAL EXIT PERSIST] %s: reversal exit latched in memory "
                                "but durable trigger write failed: %s",
                                ticker, persist_exc, exc_info=True,
                            )
                            return
                        exit_reason = "SIGNAL_REVERSAL"
                        logger.warning(
                            "[PAPER SIGNAL EXIT TRIGGER] %s %s: two fresh trade-flow samples "
                            "confirmed opposite momentum and aggressor flow; executable BBO=%.6f.",
                            ticker, side, executable_exit_price,
                        )

            exit_transaction_side = "SELL" if side == "BUY" else "BUY"
            estimated_exit_price = self._apply_paper_slippage(executable_exit_price, exit_transaction_side)
            mark_pct = ((estimated_exit_price - entry_price) / entry_price) * 100.0 * sign
            entry_fee = _finite_or_default(trade.get("entry_commission_rub"), 0.0)
            fee_pct = _finite_or_default(trade.get("commission_pct_per_side"), self.paper_commission_pct)
            mark_rub, estimated_exit_fee, _mark_total_fees, mark_net = self._calculate_paper_pnl(
                entry_price, estimated_exit_price, share_qty, side, fee_pct, entry_fee
            )
            entry_notional = _finite_or_default(trade.get("notional_entry_rub"), entry_price * share_qty)
            trade["current_price"] = executable_exit_price
            trade["estimated_exit_price"] = estimated_exit_price
            trade["pnl"] = round(
                _finite_or_default(trade.get("realized_net_pnl_rub"), 0.0) + mark_net, 2
            )
            trade["gross_pnl"] = round(
                _finite_or_default(trade.get("realized_gross_pnl_rub"), 0.0) + mark_rub, 2
            )
            trade["estimated_exit_commission_rub"] = round(
                _finite_or_default(trade.get("realized_exit_commission_rub"), 0.0)
                + estimated_exit_fee, 4
            )
            trade["pnl_percent"] = round(trade["pnl"] / entry_notional * 100.0, 4) if entry_notional > 0 else 0.0
            # Keep the mark-to-liquidate estimate auditable: mark-to-BBO gross,
            # adverse simulator slippage and each commission side are separate.
            bbo_gross = (
                (executable_exit_price - entry_price) * share_qty * sign
            )
            slippage_cost = (
                (executable_exit_price - estimated_exit_price) * share_qty * sign
            )
            trade["current_pnl_source"] = "EXECUTABLE_BBO_ESTIMATE"
            trade["current_pnl_gross_at_bbo_rub"] = round(bbo_gross, 4)
            trade["current_pnl_slippage_cost_rub"] = round(slippage_cost, 4)
            trade["current_pnl_entry_commission_rub"] = round(entry_fee, 4)
            trade["current_pnl_estimated_exit_commission_rub"] = round(estimated_exit_fee, 4)
            trade["current_pnl_spread_pct"] = round(float(bbo["spread_pct"]), 6)
            trade["current_pnl_executable_exit_price"] = round(executable_exit_price, 6)
            trade["current_pnl_slippage_adjusted_exit_price"] = round(estimated_exit_price, 6)
            trade["current_pnl_bbo_side"] = "BID" if side == "BUY" else "ASK"
            trade["current_bbo_age_sec"] = round(float(bbo["age_sec"]), 3)
            trade["current_spread_pct"] = round(float(bbo["spread_pct"]), 6)
            if not exit_reason:
                return

            trigger_price = _finite_or_default(
                trade.get("pending_exit_trigger_price"),
                stop_loss if exit_reason == "STOP_LOSS" else take_profit,
            )
            async with self._portfolio_lock:
                if self._maintenance_active or order_id in self._lock_closing:
                    return
                self._lock_closing.add(order_id)
            try:
                await self._finalize_paper_close(
                    ticker, trade, db, bbo,
                    exit_reason=exit_reason,
                    trigger_price=trigger_price,
                    observed_last_price=observed_last_price,
                )
            finally:
                self._lock_closing.discard(order_id)

        except Exception as exc:
            logger.error("❗ Ошибка мониторинга PAPER-позиции по %s: %s", ticker, exc, exc_info=True)
        finally:
            if order_id:
                self._lock_closing.discard(order_id)

    async def close_all_positions(self, db: DBManager) -> dict[str, Any]:
        """Close active PAPER positions while atomically blocking concurrent entries.

        The maintenance latch and PAPER entry commit use the same portfolio lock:
        an entry either becomes fully journaled before this snapshot, or is rejected
        before it can become an untracked open position.
        """
        if not self.paper_mode:
            logger.error("CMD_CLOSE_ALL в этом менеджере поддерживает только активные PAPER-позиции.")
            return {"closed": 0, "partial": 0, "blocked": 0, "message": "PAPER-позиции не активны."}

        emergency_reason = "Экстренное закрытие PAPER-позиций."
        async with self._portfolio_lock:
            if self._maintenance_active:
                existing_count = (
                    len(self.paper_positions)
                    if isinstance(self.paper_positions, dict) else 0
                )
                reason = self._maintenance_reason or "Другое обслуживание уже выполняется."
                return {
                    "closed": 0,
                    "partial": 0,
                    "blocked": existing_count,
                    "message": f"Экстренное закрытие не запущено: {reason}",
                }

            raw_positions_obj: object = self.paper_positions
            if not isinstance(raw_positions_obj, dict) or not raw_positions_obj:
                logger.info("📭 Нет активных позиций для экстренного закрытия.")
                return {
                    "closed": 0, "partial": 0, "blocked": 0,
                    "message": "Активных PAPER-позиций нет.",
                }

            raw_positions = dict(cast(dict[object, object], raw_positions_obj))
            self._maintenance_active = True
            self._maintenance_reason = emergency_reason

        logger.warning(
            "🚨 Запущено экстренное PAPER-закрытие %s позиций; новые входы заблокированы.",
            len(raw_positions),
        )
        closed_count = 0
        blocked_count = 0
        partial_count = 0
        try:
            for raw_ticker, pos_obj in raw_positions.items():
                ticker = str(raw_ticker).strip().upper().split("@")[0]
                if not ticker or not isinstance(pos_obj, dict):
                    blocked_count += 1
                    logger.error("Пропуск некорректной позиции %s при CMD_CLOSE_ALL.", raw_ticker)
                    continue

                pos = cast(TradeRecord, pos_obj)
                if str(pos.get("status", "OPEN")).strip().upper() != "OPEN":
                    continue
                side = str(pos.get("side", "BUY")).strip().upper()
                order_id = str(pos.get("id", "")).strip()
                if side not in {"BUY", "SELL"} or not order_id:
                    blocked_count += 1
                    logger.error("Пропуск позиции %s: некорректная сторона или ID.", ticker)
                    continue
                if order_id in self._lock_closing:
                    blocked_count += 1
                    logger.warning(
                        "CMD_CLOSE_ALL: позиция %s уже находится в процессе закрытия.", ticker
                    )
                    continue

                try:
                    bbo = self._latest_fresh_exit_quote(ticker, side)
                except Exception as exc:
                    bbo = None
                    logger.error(
                        "CMD_CLOSE_ALL: ошибка получения исполнимого BBO для %s: %s",
                        ticker, exc, exc_info=True,
                    )
                if bbo is None:
                    blocked_count += 1
                    logger.error(
                        "CMD_CLOSE_ALL: %s не закрыта — нет свежего исполнимого %s (порог %.2fs).",
                        ticker, "Bid" if side == "BUY" else "Ask",
                        _finite_or_default(os.getenv("PILUITUS_BBO_EXIT_MAX_AGE_SEC", "2.0"), 2.0),
                    )
                    continue

                partial_count_before = int(
                    _finite_or_default(pos.get("exit_partial_fill_count"), 0.0)
                )
                self._lock_closing.add(order_id)
                try:
                    last_price = self._latest_price(ticker, pos)
                    close_result = await self._finalize_paper_close(
                        ticker, pos, db, bbo,
                        exit_reason="MANUAL_CLOSE",
                        observed_last_price=last_price,
                    )
                    if str(close_result.get("status", "")).strip().upper() == "CLOSED":
                        closed_count += 1
                    elif int(
                        _finite_or_default(close_result.get("exit_partial_fill_count"), 0.0)
                    ) > partial_count_before:
                        partial_count += 1
                    else:
                        blocked_count += 1
                except Exception as exc:
                    blocked_count += 1
                    logger.error(
                        "CMD_CLOSE_ALL: не удалось закрыть %s: %s", ticker, exc, exc_info=True
                    )
                finally:
                    self._lock_closing.discard(order_id)

            result = {
                "closed": closed_count,
                "partial": partial_count,
                "blocked": blocked_count,
                "message": (
                    f"Экстренное PAPER-закрытие: полностью закрыто {closed_count}, "
                    f"частично закрыто {partial_count}, ожидает исполнения/заблокировано {blocked_count}."
                ),
            }
            logger.warning("🚨 [PAPER CLOSE ALL] %s", result["message"])
            return result
        finally:
            async with self._portfolio_lock:
                if self._maintenance_reason == emergency_reason:
                    self._maintenance_active = False
                    self._maintenance_reason = ""
                    logger.info(
                        "[PAPER MAINTENANCE] Экстренное закрытие завершено; "
                        "новые входы снова разрешены при выполнении всех риск-условий."
                    )
