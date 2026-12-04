from __future__ import annotations

import logging
import os
import inspect
from collections import deque
from collections.abc import Mapping
from typing import Any, Protocol, TypedDict, cast
import math
import time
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

from execution.helpers import (
    _MOSCOW_TZ, _as_string_mapping, _decision_attribution_fields,
    _extract_order_id, _finite_or_default, _parse_schedule_datetime,
    _quote_side_freshness_seen, _timestamp_age_seconds,
)
from execution.portfolio_risk import ExecutionPortfolioRiskMixin
from execution.position_management import ExecutionPositionManagementMixin
from execution.entry_execution import ExecutionEntryMixin

logger = logging.getLogger("Piluitus.ExecutionLayer")

def resolve_stop_loss_cooldown_seconds(
    paper_mode: bool,
    configured_value: object | None = None,
) -> float:
    """Resolve same-side stop cooldown; PAPER defaults to 600s but honors explicit test overrides."""
    default = 600.0 if paper_mode else 180.0
    raw = (
        configured_value
        if configured_value is not None
        else os.getenv("PILUITUS_STOP_LOSS_COOLDOWN_SEC", str(default))
    )
    try:
        value = float(raw)
    except (TypeError, ValueError, OverflowError):
        return default
    if not math.isfinite(value) or value < 0.0:
        return default
    return value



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
PAPER_EXIT_TERMINAL_REASONS = frozenset({"STOP_LOSS", "TAKE_PROFIT", "SIGNAL_REVERSAL"})


# Hard safety ceilings: legacy .env values such as 1.0/0.20 are clamped to these.
MAX_ALLOWED_GROSS_EXPOSURE_PCT = 0.15
MAX_ALLOWED_SINGLE_POSITION_PCT = 0.03


class BaseExecutionEngine(ExecutionEntryMixin, ExecutionPositionManagementMixin, ExecutionPortfolioRiskMixin):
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
        self.stop_loss_cooldown_sec = resolve_stop_loss_cooldown_seconds(
            self.paper_mode, stop_loss_cooldown_sec
        )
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

