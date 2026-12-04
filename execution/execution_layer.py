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


class BaseExecutionEngine(ExecutionPositionManagementMixin, ExecutionPortfolioRiskMixin):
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

