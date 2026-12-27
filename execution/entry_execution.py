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
    resolve_paper_book_size_unit, get_parameter,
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

from execution.economics import calculate_paper_round_trip_pnl, apply_adverse_slippage
from execution.broker_order_identity import attach_broker_order_identity

from execution.helpers import (
    _MOSCOW_TZ, _as_string_mapping, _decision_attribution_fields,
    _extract_order_id, _finite_or_default, _parse_schedule_datetime,
    _quote_side_freshness_seen, _timestamp_age_seconds,
)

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
        else str(get_parameter("STOP_LOSS_COOLDOWN_SEC", default))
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



class ExecutionEntryMixin:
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
        """Compatibility wrapper around the shared PAPER economics kernel."""
        return calculate_paper_round_trip_pnl(
            entry_price, exit_price, share_qty, side,
            commission_pct_per_side, entry_commission,
        )

    def _apply_paper_slippage(self, price: float, transaction_side: str) -> float:
        """Apply optional adverse slippage through the shared PAPER economics kernel."""
        return apply_adverse_slippage(
            price, transaction_side, self.paper_slippage_bps,
            enabled=bool(self.paper_mode),
        )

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

        # A quarter-R trigger proved too eager in live PAPER flow: PLZL armed
        # at ~0.35R and was stopped almost immediately by a normal pullback.
        # Enforce a 0.75R floor here as well as in Settings so persisted legacy
        # positions carrying the old 0.25R value cannot bypass the new minimum.
        minimum_arm_r = min(
            3.0,
            max(
                0.75,
                _finite_or_default(
                    trade.get("paper_breakeven_arm_r", getattr(self, "paper_breakeven_arm_r", 0.75)),
                    0.75,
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

    async def _route_order_to_broker(
        self,
        ticker: str,
        lots: int,
        side: str,
        client_id: str,
    ) -> tuple[object | None, str | None]:
        """The only broker-routing gate; PAPER always remains inside the simulator."""
        if self.paper_mode:
            return None, None
        if self.broker is None:
            return None, "Broker client is None"
        return await self.broker.place_order(ticker, lots, side, 0.0, client_id), None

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

            trade_resp, broker_error = await self._route_order_to_broker(
                ticker, lots, side, client_id
            )
            if broker_error:
                logger.error("🛑 Нативный брокер Finam не подключён.")
                return {"status": "FAILED", "message": broker_error}
            if not self.paper_mode and not trade_resp:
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
            # Finam support confirms ORDER_BOOK buy_size/sell_size are exchange
            # lots. The depth simulator converts each level to shares exactly once
            # using the confirmed trade_lot_size; retain the raw top-level value
            # only as provenance in the journal.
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

            # Attach only the exact accepted broker response ID. Synthetic PAPER
            # IDs are deliberately excluded from the broker reconciliation schema.
            trade_log = attach_broker_order_identity(
                trade_log,
                leg="ENTRY",
                order_id=order_id if not self.paper_mode else None,
                client_id=client_id if not self.paper_mode else None,
            )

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

