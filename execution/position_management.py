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
from strategy.paper_position_reconciliation import (
    audit_open_paper_position,
    audit_paper_restart_identity,
)

from execution.economics_audit import audit_closed_trade_economics
from execution.helpers import (
    _MOSCOW_TZ, _as_string_mapping, _decision_attribution_fields,
    _extract_order_id, _finite_or_default, _parse_schedule_datetime,
    _quote_side_freshness_seen, _timestamp_age_seconds,
)
from execution.portfolio_risk import ExecutionPortfolioRiskMixin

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



class ExecutionPositionManagementMixin:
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

        # Preflight the complete journal before restoring anything. A duplicate
        # embedded trade ID can occur under different storage keys/tickers, and
        # an OPEN ticker collision must be independent of mapping iteration order.
        paper_id_keys: dict[str, list[str]] = {}
        open_ticker_keys: dict[str, list[str]] = {}
        for raw_order_id, raw_record in all_positions.items():
            if not isinstance(raw_record, dict):
                continue
            legacy_paper_key = str(raw_order_id).startswith(("PAPER_", "TRADE_"))
            explicit_paper_mode = str(raw_record.get("mode", "")).upper() == "PAPER"
            if not (legacy_paper_key or explicit_paper_mode):
                continue
            embedded_id = str(raw_record.get("id") or "").strip()
            if embedded_id:
                paper_id_keys.setdefault(embedded_id, []).append(str(raw_order_id))
            if str(raw_record.get("status", "")).strip().upper() == "OPEN":
                normalized_ticker = str(raw_record.get("ticker") or "").strip().upper().split("@")[0]
                if normalized_ticker:
                    open_ticker_keys.setdefault(normalized_ticker, []).append(str(raw_order_id))

        duplicate_paper_ids = {
            trade_id: keys for trade_id, keys in paper_id_keys.items() if len(keys) > 1
        }
        duplicate_open_tickers = {
            ticker: keys for ticker, keys in open_ticker_keys.items() if len(keys) > 1
        }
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
            # Closed history participates in the batch identity preflight, but it
            # is not an open position to restore or quarantine during startup.
            # In particular, retain CLOSED rows as evidence when an OPEN row
            # reuses their embedded trade ID.
            if status == "CLOSED":
                continue

            identity_audit = audit_paper_restart_identity(order_id, trade)
            if paper_id and str(trade.get("mode", "")).strip().upper() == "LIVE":
                identity_audit["valid"] = False
                identity_audit["reasons"] = list(dict.fromkeys(
                    [*identity_audit["reasons"], "PAPER_KEY_LIVE_MODE_CONFLICT"]
                ))
            if not identity_audit["valid"]:
                original_status = str(trade.get("status", "")).upper()
                trade["status"] = "STALE_REVIEW"
                trade["reconciliation_status"] = "REVIEW_REQUIRED"
                trade["restart_identity_audit"] = identity_audit
                status = original_status
                embedded_id = str(trade.get("id") or "").strip()
                normalized_ticker = str(trade.get("ticker") or "").strip().upper().split("@")[0]
                batch_reasons: list[str] = []
                if status == "OPEN" and embedded_id in duplicate_paper_ids:
                    batch_reasons.append("DUPLICATE_PAPER_TRADE_ID")
                if status == "OPEN" and normalized_ticker in duplicate_open_tickers:
                    batch_reasons.append("DUPLICATE_OPEN_TICKER")
                if batch_reasons:
                    trade["restart_batch_audit"] = {
                        "valid": False,
                        "reasons": batch_reasons,
                        "duplicate_trade_id_storage_keys": duplicate_paper_ids.get(embedded_id, []),
                        "duplicate_ticker_storage_keys": duplicate_open_tickers.get(normalized_ticker, []),
                    }
                trade["stale_detected_at"] = now
                trade["stale_reason"] = (
                    "Persisted PAPER identity/restore validation failed: "
                    f"{identity_audit['reasons']}; batch conflicts: {batch_reasons}. "
                    "No automatic restore was attempted."
                )
                unresolved[str(order_id)] = trade
                self._unreconciled_paper_positions = unresolved
                await db.set_json(f"piluitus:trade:{order_id}", trade)
                quarantined += 1
                continue

            status = str(trade.get("status", "")).upper()
            if status == "OPEN":
                embedded_id = str(trade.get("id") or "").strip()
                normalized_ticker = str(trade.get("ticker") or "").strip().upper().split("@")[0]
                batch_reasons: list[str] = []
                if embedded_id in duplicate_paper_ids:
                    batch_reasons.append("DUPLICATE_PAPER_TRADE_ID")
                if normalized_ticker in duplicate_open_tickers:
                    batch_reasons.append("DUPLICATE_OPEN_TICKER")
                if batch_reasons:
                    trade["status"] = "STALE_REVIEW"
                    trade["reconciliation_status"] = "REVIEW_REQUIRED"
                    trade["restart_batch_audit"] = {
                        "valid": False,
                        "reasons": batch_reasons,
                        "duplicate_trade_id_storage_keys": duplicate_paper_ids.get(embedded_id, []),
                        "duplicate_ticker_storage_keys": duplicate_open_tickers.get(normalized_ticker, []),
                    }
                    trade["stale_detected_at"] = now
                    trade["stale_reason"] = (
                        "PAPER journal batch contains conflicting position identities: "
                        f"{batch_reasons}. No automatic restore was attempted."
                    )
                    unresolved[str(order_id)] = trade
                    self._unreconciled_paper_positions = unresolved
                    await db.set_json(f"piluitus:trade:{order_id}", trade)
                    quarantined += 1
                    continue

            if status == "OPEN" and trade.get("restored_after_restart") is True:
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
                # Do not synthesize a missing embedded ID from the storage key:
                # the persisted payload and Redis key are separate identity claims.
                audit_trade = dict(trade)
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
        from execution.paper_fill_ledger import extend_partial_fill_summary
        updated["exit_partial_fill_summary"] = extend_partial_fill_summary(
            updated, fill_record, previous_fills=fills[:-1]
        )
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
        economics_audit = audit_closed_trade_economics(closed_trade)
        closed_trade["economics_reconciliation"] = economics_audit
        if not economics_audit["valid"]:
            logger.critical(
                "[PAPER ECONOMICS RECONCILIATION] %s требует проверки: %s",
                order_id, ", ".join(economics_audit["reasons"]),
            )

        # Resolve the capability on the adapter type, not on the instance:
        # AsyncMock and similar doubles synthesize arbitrary attributes on access.
        atomic_close_writer = getattr(type(db), "persist_paper_closed_trade", None)
        if callable(atomic_close_writer):
            # One durable transaction publishes the authoritative CLOSED record,
            # the full realized-PAPER journal row, and the dashboard history row.
            await atomic_close_writer(
                order_id,
                closed_trade,
                closed_list_key=PAPER_CLOSED_TRADES_STORAGE_KEY,
                closed_max_len=PAPER_CLOSED_TRADES_STORAGE_LIMIT,
                history_list_key="piluitus:trade_history",
                history_max_len=100,
            )
        else:
            # Compatibility for lightweight test doubles and legacy DB adapters.
            await db.set_json(f"piluitus:trade:{order_id}", closed_trade)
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
            try:
                await db.push_to_list("piluitus:trade_history", closed_trade, max_len=100)
            except Exception as history_exc:
                logger.error(
                    "Позиция %s закрыта в основном журнале, но запись истории не удалась: %s",
                    order_id, history_exc,
                )
        trade.update(closed_trade)
        paper_performance_tracker.record(closed_trade)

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
                (
                    estimated_gross_pnl,
                    estimated_exit_commission,
                    _estimated_total_commission,
                    estimated_net_pnl,
                ) = self._calculate_paper_pnl(
                    entry_price,
                    estimated_exit_price,
                    share_qty,
                    side,
                    _finite_or_default(trade.get("commission_pct_per_side"), self.paper_commission_pct),
                    _finite_or_default(trade.get("entry_commission_rub"), 0.0),
                )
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
