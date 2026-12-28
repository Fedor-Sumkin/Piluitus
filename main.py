import asyncio
import json
import math
import logging
import re
import os
import time as time_module
import threading
import subprocess
import hmac
import ipaddress
from contextlib import asynccontextmanager
from typing import Any, List, Mapping, cast
from aiogram import Bot 

from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Body, HTTPException, Request
from fastapi.responses import HTMLResponse, FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pathlib import Path
from datetime import datetime
from uuid import uuid4
from fastapi.templating import Jinja2Templates
from config import (
    Settings,
    PROJECT_ROOT,
    TICKERS_TO_TRADE,
    FINAM_TRADE_LOT_SIZES,
    LOT_SIZES,
    get_parameter,
)
from risk.risk_limits import validate_daily_loss_limit

# --- PILUITUS‑V3 modules ------------------------------------------------
from storage.db_manager import DBManager
from exchange.finam_client import FinamBrokerClient
from strategy.screener_funnel import HFTMemoryScreener
from execution.execution_layer import BaseExecutionEngine
from risk.risk_manager import RiskManager
from strategy.signal_guard import (
    validate_entry_evidence, validate_paper_market_quality,
    infer_candidate_direction, validate_atr_readiness,
    classify_direction_evidence, fresh_bar_pattern_direction,
    is_entry_candidate_trigger,
)
from strategy.candidate_runtime import CandidateRuntime
from strategy.signal_candidate_evaluation import refresh_and_validate_signal_candidate
from strategy.signal_candidate_admission import read_and_validate_queued_candidate_cohort
from strategy.market_evidence import classify_m1_evidence_state
from strategy.paper_queue_flow_policy import build_paper_queue_flow_conflict_reason
from strategy.bbo_resume_diagnostics import classify_bbo_resume_reason
from strategy.candidate_recovery import (
    coalesce_pending_bbo_entry,
    refresh_candidate_bbo_metrics,
    refresh_post_signal_evidence,
)
from strategy.scalping_strategy import has_queue_trade_flow_conflict
from strategy.signal_runtime import build_signal_runtime_result
from strategy.signal_engine import evaluate_stock_signal
from strategy.market_event_runtime import MarketEventRuntime
from strategy.market_event_normalizer import normalize_quote_event
from strategy.signal_input_context import build_signal_input_context
from strategy.signal_candidate_policy import resolve_signal_candidate_timing
from strategy.signal_verdict_compat import build_legacy_signal_verdict_aliases
from strategy.signal_verdict_diagnostics import build_signal_verdict_diagnostics
from strategy.signal_risk_block import build_risk_block_signal_verdict
from strategy.signal_verdict_history import (
    append_signal_verdict,
    update_signal_verdict_execution,
)
from strategy.signal_verdict_lifecycle import (
    link_signal_verdict_to_shadow,
    persist_signal_verdict_lifecycle,
)
from strategy.signal_verdict_contract import build_signal_verdict_contract
from strategy.signal_verdict_archive import SignalVerdictArchive
from strategy.signal_execution_sync import synchronize_signal_execution_update
from strategy.signal_shadow_recovery import restore_signal_shadow_lifecycle
from strategy.market_data_bridge_runtime import MarketDataBridgeRuntime
from strategy.market_event_queue import PriorityItem
from strategy.worker_pool import effective_market_worker_count
from strategy.shadow_outcomes import (
    SHADOW_COMPLETED_LABEL_JOURNAL_LIMIT,
    ShadowForwardTracker,
)
from strategy.shadow_persistence import ShadowOutcomeArchive
from strategy.bbo_replay import (
    BBOReplayRecorder,
    BBO_REPLAY_STORAGE_KEY,
    BBO_REPLAY_STORAGE_LIMIT,
)
from strategy.bbo_replay_simulator import replay_exit_batch, replay_exit_scenarios
from strategy.paper_reconciliation import build_shadow_reconciliation
from strategy.paper_execution_reconciliation import build_actual_vs_replay_reconciliation
from strategy.shadow_validation import (
    build_shadow_cost_sensitivity,
    build_shadow_walk_forward_validation,
)
from strategy.entry_calibration import (
    build_strategy_edge_calibration,
    evaluate_strategy_edge_calibration,
    strategy_edge_calibration_gate_enabled,
)
from strategy.paper_performance import (
    PAPER_CLOSED_TRADES_STORAGE_KEY,
    PAPER_CLOSED_TRADES_STORAGE_LIMIT,
    paper_performance_tracker,
)
from strategy.paper_startup_gate import (
    apply_paper_startup_integrity_gate,
    paper_session_resume_block_reasons,
)
from monitoring.trading_status import build_trading_status_snapshot
from monitoring.guardian_dashboard import read_guardian_dashboard
from guardian.supervisor import GuardianSupervisor
from monitoring.guardian_telemetry import (
    append_guardian_events, build_guardian_protection_events, build_guardian_snapshot, write_guardian_snapshot,
)
from monitoring.dashboard_verdicts import (
    build_verdict_explanation,
    finite_float,
    nonnegative_int,
    normalise_execution_status,
)
from strategy.decision_diagnostics import (
    build_signal_snapshot,
)
from strategy.signal_diagnostics import classify_guard_reason
from interface import tg_bot

# --------------------------------------------------------------
#  ENVIRONMENT & INITIALIZATION
# --------------------------------------------------------------

FINAM_TOKEN = Settings.FINAM_TOKEN
# PAPER orders are recorded against an internal simulator identity, never a Finam client/account ID.
CLIENT_ID = "PILUITUS_PAPER" if Settings.PAPER_TRADING else (Settings.FINAM_CLIENT_ID or "UNKNOWN_ACCOUNT")
DEPOSIT = float(Settings.TRADE_DEPOSIT)

# --------------------------------------------------------------
#  LOGGING REGIME
# --------------------------------------------------------------
from monitoring.logging_setup import (
    _parse_finite_float,
    RUN_ID,
    RUN_LOG_PATHS,
    logger,
)

from monitoring.terminal_status import terminal_status, update_numpy_impulse_status

# --------------------------------------------------------------
#  1️⃣  GLOBAL OBJECTS & PRIORITIZED CONTOUR
# --------------------------------------------------------------
db_manager = DBManager()
broker = FinamBrokerClient(token=FINAM_TOKEN, is_demo=Settings.FINAM_DEMO)
screener = HFTMemoryScreener(window_size=30)
execution_engine = BaseExecutionEngine(
    finam_broker_client=broker,
    screener=screener,
    initial_capital=DEPOSIT,
    max_open_stop_risk_pct=Settings.MAX_OPEN_STOP_RISK_PCT,
)
# Keep Finam ORDER_BOOK subscriptions for every active PAPER position, even
# when its ticker rotates out of the screener's Top-N list.
broker.open_positions_provider = execution_engine.get_open_position_tickers
risk_manager = RiskManager(
    max_risk_per_trade=Settings.MAX_RISK_PCT,
    daily_loss_limit=Settings.DAILY_LOSS_LIMIT_PCT,
    initial_deposit=DEPOSIT,
    drawdown_warning_pct=Settings.DRAWDOWN_WARNING_PCT,
    max_drawdown_pct=Settings.MAX_DRAWDOWN_PCT,
    loss_streak_3_pause_sec=(
        Settings.PAPER_LOSS_STREAK_3_PAUSE_SEC
        if Settings.PAPER_TRADING else Settings.LOSS_STREAK_3_PAUSE_SEC
    ),
    loss_streak_5_pause_sec=Settings.LOSS_STREAK_5_PAUSE_SEC,
    loss_streak_hard_stop=Settings.LOSS_STREAK_HARD_STOP,
)

if not math.isclose(
    float(execution_engine.initial_capital),
    float(risk_manager.initial_deposit),
    rel_tol=0.0,
    abs_tol=0.01,
):
    raise RuntimeError(
        "Несогласованный стартовый капитал: ExecutionLayer и RiskManager должны использовать единый Settings.TRADE_DEPOSIT."
    )
logger.info(
    "💰 [CAPITAL SYNC] source=%s; TRADE_DEPOSIT=%.2f ₽; ExecutionLayer=%.2f ₽; RiskManager=%.2f ₽.",
    Settings.TRADE_DEPOSIT_SOURCE,
    DEPOSIT, execution_engine.initial_capital, risk_manager.initial_deposit,
)


def _current_paper_open_pnl() -> float:
    """PnL of in-memory PAPER positions, updated on every monitored market tick."""
    if not getattr(execution_engine, "paper_mode", True):
        return 0.0
    total = 0.0
    for position in getattr(execution_engine, "paper_positions", {}).values():
        if not isinstance(position, dict) or str(position.get("status", "OPEN")).upper() != "OPEN":
            continue
        try:
            value = _parse_finite_float(position.get("pnl", 0.0))
            if value is not None:
                total += value
        except (TypeError, ValueError):
            continue
    return total


def _current_paper_assets_cost() -> float:
    """Cost basis of active and quarantined PAPER positions, never mark-to-market."""
    if not getattr(execution_engine, "paper_mode", True):
        return 0.0
    from portfolio.portfolio_metrics import calculate_assets_used

    positions = list(getattr(execution_engine, "paper_positions", {}).values())
    unresolved = getattr(execution_engine, "_unreconciled_paper_positions", {})
    if isinstance(unresolved, dict):
        positions.extend(unresolved.values())
    return calculate_assets_used(positions, lot_sizes=LOT_SIZES)


# In PAPER, in-memory positions are the live source of floating PnL and book cost.
# Avoid adding the same OPEN journal rows a second time from Redis.
if execution_engine.paper_mode:
    risk_manager.open_pnl_provider = _current_paper_open_pnl
    risk_manager.open_assets_cost_provider = _current_paper_assets_cost

# Глобальные кэши и лимиты ОЗУ под High-Load тики
last_signal_verdicts_cache: list[dict[str, Any]] = []
MAX_CACHE_SIZE = 100  # Защита ОЗУ от утечек памяти
signal_verdict_archive = SignalVerdictArchive(
    db_manager,
    storage_key="piluitus:verdicts:history",
    max_size=MAX_CACHE_SIZE,
    execution_key_prefix="piluitus:verdict:execution:",
    execution_ttl=7 * 24 * 60 * 60,
    logger=logger,
)
tick_counter = 0
spinner_frames = ["|", "/", "-", "\\"]

# Асинхронная очередь с приоритетами. Формирование стабильных элементов вынесено
# в отдельный модуль; очередь остаётся общей для worker-ов и команд управления.
market_event_runtime = MarketEventRuntime(maxsize=1000)
anomaly_queue = market_event_runtime.queue
_priority_command_lock = asyncio.Lock()
# Serializes order publication with PAPER maintenance; generation invalidates old queued/in-flight signal events.
_paper_session_lock = asyncio.Lock()
_paper_session_generation = 0
bg_market_task = None
_last_funnel_log_at = 0.0
_last_funnel_log_key: tuple[str, ...] | None = None
_last_funnel_ready = False

# Счётчики диагностируют, на каком этапе останавливаются сигналы. Окно — 60 секунд.
_trade_flow_lock = threading.Lock()
_trade_flow_counts: dict[str, int] = {}
_trade_flow_last_log_at = time_module.monotonic()
# Forward labels are research-only and bounded in memory; all observations are logged.
scalping_shadow_tracker = ShadowForwardTracker()
paper_bbo_replay_recorder = BBOReplayRecorder()
execution_engine.bbo_replay_session_id = paper_bbo_replay_recorder.session_id
execution_engine.paper_exit_event_recorder = paper_bbo_replay_recorder.record_exit_trigger
SHADOW_OUTCOMES_STORAGE_KEY = "piluitus:strategy:shadow:outcomes"
SHADOW_OUTCOMES_STORAGE_LIMIT = SHADOW_COMPLETED_LABEL_JOURNAL_LIMIT
shadow_outcome_archive = ShadowOutcomeArchive(
    db_manager, scalping_shadow_tracker,
    storage_key=SHADOW_OUTCOMES_STORAGE_KEY,
    capacity=SHADOW_OUTCOMES_STORAGE_LIMIT,
    logger=logger,
)
paper_shadow_labels = shadow_outcome_archive.labels


async def _persist_shadow_outcomes(labels: list[dict[str, Any]], *, source: str) -> None:
    """Persist completed labels through the bounded research-only archive."""
    await shadow_outcome_archive.persist(
        labels,
        session_id=str(getattr(execution_engine, "session_id", "unknown")),
        source=source,
    )


def _record_paper_bbo_replay(
    ticker: str,
    *,
    source: str,
    event_timestamp: object | None = None,
    received_monotonic: object | None = None,
    book_result: Mapping[str, Any] | None = None,
    sides_present: bool = True,
) -> None:
    """Capture the same shared BBO state used by PAPER execution, without blocking it."""
    if not execution_engine.paper_mode:
        return
    symbol = str(ticker or "").strip().upper().split("@")[0]
    if not symbol:
        return
    selected = symbol in getattr(screener, "selected_tickers", [])
    positioned = symbol in getattr(execution_engine, "paper_positions", {})
    if not (selected or positioned):
        return
    quote = getattr(screener, "quotes", {}).get(symbol)
    if not isinstance(quote, Mapping):
        return
    if book_result is not None:
        if not bool(book_result.get("updated")):
            return
        valid = bool(book_result.get("valid", False))
        reason = str(book_result.get("reason") or "")
    else:
        if not sides_present:
            return
        bid_number = finite_float(quote.get("bid"))
        ask_number = finite_float(quote.get("ask"))
        bid_value = bid_number if bid_number is not None else 0.0
        ask_value = ask_number if ask_number is not None else 0.0
        valid = (
            (bid_value > 0.0 or ask_value > 0.0)
            and not (bid_value > 0.0 and ask_value > 0.0 and ask_value < bid_value)
        )
        reason = str(quote.get("order_book_last_reason") or "")
    atr_snapshot: Mapping[str, Any] = {}
    try:
        raw_atr_snapshot = screener.minute_bar_patterns.get_atr_snapshot(
            symbol, period=14
        )
        if isinstance(raw_atr_snapshot, Mapping):
            atr_snapshot = raw_atr_snapshot
    except (TypeError, ValueError, AttributeError, OverflowError):
        atr_snapshot = {}
    atr_value = finite_float(atr_snapshot.get("atr"))
    atr_periods = finite_float(atr_snapshot.get("periods"))
    snapshot = {
        "updated": True,
        "valid": valid,
        "order_book_valid": bool(quote.get("order_book_valid", False)),
        "reason": reason,
        "bid": quote.get("bid", 0.0),
        "ask": quote.get("ask", 0.0),
        "bid_size": quote.get("bid_size", 0.0),
        "ask_size": quote.get("ask_size", 0.0),
        "atr_at_event": (
            atr_value
            if atr_value is not None and atr_value > 0.0
            and atr_periods is not None and atr_periods >= 5
            else None
        ),
        "atr_periods_at_event": int(atr_periods) if atr_periods is not None else 0,
    }
    event = {
        "source": str(source or "UNKNOWN").upper(),
        "timestamp": event_timestamp,
        "received_monotonic": received_monotonic,
        "bid_confirmed_monotonic": quote.get("last_bid_confirmed_seen", 0.0),
        "ask_confirmed_monotonic": quote.get("last_ask_confirmed_seen", 0.0),
        "max_age_sec": getattr(screener, "bbo_max_age_sec", 2.0),
    }
    paper_bbo_replay_recorder.record(symbol, snapshot, event)


async def _rotate_paper_bbo_replay_session() -> None:
    """Drain the previous replay writer and start a clean recorder session."""
    global paper_bbo_replay_recorder
    previous = paper_bbo_replay_recorder
    await previous.close()
    recorder = BBOReplayRecorder()
    paper_bbo_replay_recorder = recorder
    execution_engine.bbo_replay_session_id = recorder.session_id
    execution_engine.paper_exit_event_recorder = recorder.record_exit_trigger
    recorder.start(db_manager)
    logger.info(
        "[PAPER BBO REPLAY SESSION RESET] session_id=%s previous_session_id=%s",
        recorder.session_id, previous.session_id,
    )


async def _restore_paper_performance() -> None:
    """Restore realized PAPER trades; migrate the old short history only if needed."""
    try:
        stored = await db_manager.get_list(
            PAPER_CLOSED_TRADES_STORAGE_KEY,
            start=0,
            stop=PAPER_CLOSED_TRADES_STORAGE_LIMIT - 1,
        )
        source = "dedicated_journal"
        if not stored:
            stored = await db_manager.get_list("piluitus:trade_history", start=0, stop=99)
            source = "legacy_trade_history"
        restored = paper_performance_tracker.restore(stored)
        if source == "legacy_trade_history" and paper_performance_tracker.records:
            try:
                await db_manager.push_many_to_list(
                    PAPER_CLOSED_TRADES_STORAGE_KEY,
                    paper_performance_tracker.records,
                    max_len=PAPER_CLOSED_TRADES_STORAGE_LIMIT,
                )
                logger.info(
                    "[PAPER PERFORMANCE MIGRATION] legacy_rows=%d copied_to_dedicated_journal=true",
                    len(paper_performance_tracker.records),
                )
            except Exception as migration_exc:
                logger.error(
                    "[PAPER PERFORMANCE MIGRATION ERROR] legacy_rows=%d error=%s",
                    len(paper_performance_tracker.records), migration_exc, exc_info=True,
                )
        summary = paper_performance_tracker.scorecard(paper_shadow_labels)
        overall = summary["overall"]
        logger.info(
            "[PAPER PERFORMANCE RESTORE] source=%s loaded=%d restored=%d total=%d "
            "net=%+.2f RUB win_rate=%s PF=%s max_DD=%.2f RUB",
            source, len(stored), restored, overall["trades"],
            overall["net_pnl_rub"],
            f'{overall["win_rate_pct"]:.1f}%' if overall["win_rate_pct"] is not None else "N/A",
            f'{overall["profit_factor"]:.3f}' if overall["profit_factor"] is not None else "N/A",
            overall["max_drawdown_rub"],
        )
    except Exception as exc:
        logger.error("[PAPER PERFORMANCE RESTORE ERROR] %s", exc, exc_info=True)


# One outstanding signal event per ticker prevents repeated nearly identical
# anomaly events from filling the queue while signal evaluation is still running.
_m1_history_warmup_pending: set[str] = set()
_m1_history_warmed: set[str] = set()
_m1_history_last_attempt: dict[str, float] = {}
_m1_history_warmup_lock = threading.Lock()
_m1_history_warmup_task: asyncio.Task | None = None
_M1_HISTORY_RETRY_SEC = 30.0
_SIGNAL_CANDIDATE_COOLDOWN_SEC, _SIGNAL_CANDIDATE_TTL_SEC = (
    resolve_signal_candidate_timing({
        "SIGNAL_CANDIDATE_COOLDOWN_SEC": str(get_parameter("SIGNAL_CANDIDATE_COOLDOWN_SEC", 8.0)),
        "SIGNAL_CANDIDATE_TTL_SEC": str(get_parameter("SIGNAL_CANDIDATE_TTL_SEC", 5.0)),
    })
)
_candidate_runtime = CandidateRuntime(_SIGNAL_CANDIDATE_COOLDOWN_SEC)
_prefilter_last_logged: dict[tuple[str, str], float] = {}
_prefilter_log_lock = threading.Lock()
_pending_bbo_candidates: dict[str, dict[str, Any]] = {}
_pending_bbo_lock = threading.Lock()
try:
    _PENDING_BBO_CANDIDATE_TTL_SEC = min(5.0, max(0.25, float(get_parameter("PENDING_BBO_TTL_SEC", 1.5))))
except (TypeError, ValueError):
    _PENDING_BBO_CANDIDATE_TTL_SEC = 1.5


# Per-open-position ORDER_BOOK diagnostics are reported in the same 60-second
# windows as TRADE FLOW. These counters do not influence entries or exits.
_position_order_book_diag_lock = threading.Lock()
_position_order_book_diag: dict[str, dict[str, Any]] = {}


def _record_position_order_book_event(ticker: str, result: dict[str, Any]) -> None:
    engine = globals().get("execution_engine")
    positions = getattr(engine, "paper_positions", {}) if engine is not None else {}
    trade = positions.get(ticker) if isinstance(positions, dict) else None
    if not isinstance(trade, dict) or str(trade.get("status", "OPEN")).upper() not in {"OPEN", "ACTIVE"}:
        return

    reason = str(result.get("reason") or result.get("book_reason") or "").strip().upper()
    if not reason:
        reason = "OK" if result.get("valid", True) else "UNKNOWN"
    now = time_module.monotonic()
    with _position_order_book_diag_lock:
        item = _position_order_book_diag.setdefault(ticker, {
            "window_events": 0,
            "window_valid": 0,
            "window_invalid": 0,
            "window_out_of_order": 0,
            "window_unusable": 0,
            "window_invalid_reasons": {},
            "last_event_monotonic": 0.0,
            "last_result": "",
        })
        item["window_events"] += 1
        if result.get("updated") and result.get("valid", True):
            item["window_valid"] += 1
        elif result.get("updated"):
            item["window_invalid"] += 1
            reasons = item["window_invalid_reasons"]
            reasons[reason] = reasons.get(reason, 0) + 1
        elif result.get("out_of_order"):
            item["window_out_of_order"] += 1
        else:
            item["window_unusable"] += 1
        item["last_event_monotonic"] = now
        item["last_result"] = reason


def _log_open_position_bbo_diagnostics() -> None:
    engine = globals().get("execution_engine")
    current_screener = globals().get("screener")
    positions = getattr(engine, "paper_positions", {}) if engine is not None else {}
    quotes = getattr(current_screener, "quotes", {}) if current_screener is not None else {}
    if not isinstance(positions, dict) or not positions:
        return

    now = time_module.monotonic()
    for raw_ticker, trade in sorted(positions.items()):
        if not isinstance(trade, dict) or str(trade.get("status", "OPEN")).upper() not in {"OPEN", "ACTIVE"}:
            continue
        ticker = str(trade.get("ticker") or raw_ticker).strip().upper().split("@")[0]
        quote = quotes.get(ticker, {}) if isinstance(quotes, dict) else {}
        if not isinstance(quote, dict):
            quote = {}

        def age_text(field: str) -> str:
            observed = _parse_finite_float(quote.get(field))
            if observed is None or observed <= 0.0:
                return "нет"
            age = now - observed
            return f"{age:.2f}s" if math.isfinite(age) and age >= 0.0 else "будущее"

        side = str(trade.get("side", "")).strip().upper()
        executable_side = "ASK" if side == "SELL" else "BID"
        executable_age = age_text(
            "last_ask_confirmed_seen" if executable_side == "ASK" else "last_bid_confirmed_seen"
        )
        with _position_order_book_diag_lock:
            item = _position_order_book_diag.setdefault(ticker, {
                "window_events": 0,
                "window_valid": 0,
                "window_invalid": 0,
                "window_out_of_order": 0,
                "window_unusable": 0,
                "window_invalid_reasons": {},
                "last_event_monotonic": 0.0,
                "last_result": "",
            })
            window_events = item["window_events"]
            window_valid = item["window_valid"]
            window_invalid = item["window_invalid"]
            window_out_of_order = item["window_out_of_order"]
            window_unusable = item["window_unusable"]
            invalid_reasons = dict(item["window_invalid_reasons"])
            last_event_monotonic = float(item["last_event_monotonic"] or 0.0)
            last_result = str(item.get("last_result") or "-")
            item["window_events"] = 0
            item["window_valid"] = 0
            item["window_invalid"] = 0
            item["window_out_of_order"] = 0
            item["window_unusable"] = 0
            item["window_invalid_reasons"] = {}

        invalid_summary = ",".join(
            f"{reason}:{count}" for reason, count in sorted(invalid_reasons.items())
        ) or "-"
        last_event_age = (
            f"{now - last_event_monotonic:.2f}s"
            if last_event_monotonic > 0.0 and now >= last_event_monotonic else "нет"
        )
        logger.info(
            "📘 [OPEN POSITION BBO 60s] %s side=%s exec=%s exec_age=%s "
            "Bid=%.6f Ask=%.6f bid_age=%s ask_age=%s book_event_age=%s "
            "book_receive_age=%s book_valid=%s book_reason=%s last_position_event_age=%s "
            "last_position_result=%s events=%d valid=%d invalid=%d out_of_order=%d unusable=%d invalid_reasons=%s",
            ticker, side, executable_side, executable_age,
            _parse_finite_float(quote.get("bid")) or 0.0,
            _parse_finite_float(quote.get("ask")) or 0.0,
            age_text("last_bid_confirmed_seen"),
            age_text("last_ask_confirmed_seen"),
            age_text("last_order_book_event_seen"),
            age_text("last_order_book_received"),
            bool(quote.get("order_book_valid", False)),
            str(quote.get("order_book_last_reason", "NO_ORDER_BOOK")),
            last_event_age, last_result, window_events, window_valid, window_invalid,
            window_out_of_order, window_unusable, invalid_summary,
        )


def _trade_flow_inc(key: str, amount: int = 1) -> None:
    with _trade_flow_lock:
        _trade_flow_counts[key] = _trade_flow_counts.get(key, 0) + amount
    _trade_flow_maybe_log()


def _trade_flow_maybe_log(force: bool = False) -> None:
    global _trade_flow_last_log_at, _trade_flow_counts
    now = time_module.monotonic()
    with _trade_flow_lock:
        if not force and now - _trade_flow_last_log_at < 60.0:
            return
        counts = dict(_trade_flow_counts)
        _trade_flow_counts = {}
        _trade_flow_last_log_at = now

    names = (
        "quotes_received", "selected_quotes", "selected_anomalies", "m1_pattern_trigger_ticks", "anomalies_queued",
        "queue_dropped", "direction_prefilter_skipped", "prefilter_blocked", "candidate_deduplicated",
        "bbo_deferred", "bbo_resumed", "bbo_expired", "bbo_superseded", "bbo_coalesced", "bbo_cancelled",
        "bbo_resume_attempted", "bbo_resume_from_book", "bbo_resume_from_quotes", "bbo_resume_expired",
        "bbo_resume_session_cancelled", "bbo_resume_invalid_payload", "bbo_resume_funnel_not_ready",
        "bbo_resume_not_selected", "bbo_resume_active_position", "bbo_resume_quote_missing",
        "bbo_resume_book_unconfirmed", "bbo_resume_invalid_bbo", "bbo_resume_book_stale",
        "bbo_resume_confirmation_stale", "bbo_resume_other_book_failure",
        "bbo_resume_direction_changed", "bbo_resume_evidence_quotes", "bbo_resume_evidence_blocked",
        "bbo_resume_atr_blocked", "bbo_resume_payload_changed", "bbo_resume_deduplicated",
        "bbo_resume_queue_full",
        "local_candidate_buy", "local_candidate_sell",
        "prefilter_pass_buy", "prefilter_pass_sell",
        "signal_evaluated", "signal_eligible", "signal_hold",
        "signal_evidence_blocked", "signal_blocked", "risk_blocked",
        "orders_opened_buy", "orders_opened_sell", "guard_blocked",
        "guard_quotes", "guard_spread", "guard_cost", "guard_queue_flow", "guard_m1_pattern", "guard_atr",
        "guard_volume", "guard_direction", "guard_size", "guard_risk_reward",
        "guard_text", "guard_other", "signal_blocked", "risk_blocked", "zero_lot",
        "strategy_shadow_evaluated", "strategy_shadow_pass", "strategy_shadow_reject",
        "shadow_block_bbo_unavailable", "shadow_block_bbo_stale",
        "shadow_block_order_book_not_confirmed", "shadow_block_atr_not_ready",
        "shadow_block_spread", "shadow_block_other",
        "orders_scheduled", "orderbook_updates", "orderbook_unusable",
        "orderbook_side_touches", "orderbook_heartbeats", "orderbook_invalid",
        "orderbook_out_of_order", "active_position_skipped", "atr_unready_candidates",
        "execution_bbo_blocked", "execution_spread_atr_blocked", "atr_history_blocked", "portfolio_cap_blocked",
        "portfolio_size_reduced", "entry_session_blocked", "execution_other_blocked",
        "execution_stale_signal_blocked", "risk_final_gate_blocked",
        "candidate_expired", "candidate_expired_after_context", "finam_lot_unavailable",
    )
    values = {key: counts.get(key, 0) for key in names}
    with _pending_bbo_lock:
        values["bbo_pending"] = len(_pending_bbo_candidates)
    local_total = counts.get("local_candidate_buy", 0) + counts.get("local_candidate_sell", 0)
    pass_total = counts.get("prefilter_pass_buy", 0) + counts.get("prefilter_pass_sell", 0)
    values["prefilter_pass_pct"] = round(100.0 * pass_total / local_total, 1) if local_total else 0.0
    logger.info(
        "📊 [TRADE FLOW 60s] котировки=%(quotes_received)d, котировки_top15=%(selected_quotes)d, "
        "аномалии_top15=%(selected_anomalies)d, M1_pattern_trigger_ticks=%(m1_pattern_trigger_ticks)d, " 
        "в_очереди=%(anomalies_queued)d, очередь_потери=%(queue_dropped)d; "
        "направление_не_совпало=%(direction_prefilter_skipped)d, prefilter_block=%(prefilter_blocked)d, "
        "duplicate=%(candidate_deduplicated)d; локально(BUY=%(local_candidate_buy)d,SELL=%(local_candidate_sell)d), "
        "до_сигнала(BUY=%(prefilter_pass_buy)d,SELL=%(prefilter_pass_sell)d;доля=%(prefilter_pass_pct).1f%%); "
        "сигналы(evaluated=%(signal_evaluated)d,eligible=%(signal_eligible)d,HOLD=%(signal_hold)d, "
        "evidence_blocked=%(signal_evidence_blocked)d,other_blocked=%(signal_blocked)d); "
        "открыто(BUY=%(orders_opened_buy)d,SELL=%(orders_opened_sell)d); "
        "Guard=%(guard_blocked)d (BBO=%(guard_quotes)d, спред=%(guard_spread)d, издержки=%(guard_cost)d, "
        "queue_flow=%(guard_queue_flow)d, M1_pattern=%(guard_m1_pattern)d, ATR=%(guard_atr)d, объём=%(guard_volume)d, "
        "направление=%(guard_direction)d, размер=%(guard_size)d, RR=%(guard_risk_reward)d, "
        "текст=%(guard_text)d, прочее=%(guard_other)d); "
        "ORDER_BOOK: принятых_состояний=%(orderbook_updates)d, затронуто_сторон_BBO=%(orderbook_side_touches)d, "
        "heartbeat_без_движения_BBO=%(orderbook_heartbeats)d, некорректных_состояний=%(orderbook_invalid)d, "
        "событий_не_по_порядку=%(orderbook_out_of_order)d, ошибок_обработки=%(orderbook_unusable)d; "
        "повторные кандидаты по открытым позициям=%(active_position_skipped)d; "
        "ATR ожидание до оценки сигнала (кандидаты отложены)=%(atr_unready_candidates)d; "
        "блок ATR после сигнала=%(atr_history_blocked)d; "
        "Spread/ATR execution block=%(execution_spread_atr_blocked)d; "
        "BBO wait=%(bbo_deferred)d, resumed=%(bbo_resumed)d, expired=%(bbo_expired)d, "
        "superseded=%(bbo_superseded)d, coalesced=%(bbo_coalesced)d, cancelled=%(bbo_cancelled)d, pending_now=%(bbo_pending)d, candidate_expired_pre_signal=%(candidate_expired)d (after_context=%(candidate_expired_after_context)d); "
        "BBO resume: attempts=%(bbo_resume_attempted)d (ORDER_BOOK=%(bbo_resume_from_book)d, QUOTES=%(bbo_resume_from_quotes)d), "
        "expired=%(bbo_resume_expired)d, session_cancel=%(bbo_resume_session_cancelled)d, "
        "funnel_not_ready=%(bbo_resume_funnel_not_ready)d, not_selected=%(bbo_resume_not_selected)d, "
        "active_position=%(bbo_resume_active_position)d, invalid_payload=%(bbo_resume_invalid_payload)d, "
        "book_wait(missing=%(bbo_resume_quote_missing)d, unconfirmed=%(bbo_resume_book_unconfirmed)d, "
        "invalid=%(bbo_resume_invalid_bbo)d, stale=%(bbo_resume_book_stale)d, "
        "confirmation_stale=%(bbo_resume_confirmation_stale)d, other=%(bbo_resume_other_book_failure)d), "
        "direction_changed=%(bbo_resume_direction_changed)d, evidence(quotes=%(bbo_resume_evidence_quotes)d, "
        "blocked=%(bbo_resume_evidence_blocked)d), ATR=%(bbo_resume_atr_blocked)d, "
        "payload_changed=%(bbo_resume_payload_changed)d, deduplicated=%(bbo_resume_deduplicated)d, "
        "queue_full=%(bbo_resume_queue_full)d; "
        "после_сигнала_исполнение: portfolio_cap_block=%(portfolio_cap_blocked)d, "
        "portfolio_size_reduced=%(portfolio_size_reduced)d, entry_session_block=%(entry_session_blocked)d, "
        "other_block=%(execution_other_blocked)d, stale_signal_block=%(execution_stale_signal_blocked)d, "
        "risk_final_gate_block=%(risk_final_gate_blocked)d, finam_lot_unavailable=%(finam_lot_unavailable)d; "
        "strategy_shadow=%(strategy_shadow_pass)d/%(strategy_shadow_evaluated)d pass "
        "(reject=%(strategy_shadow_reject)d; hard_blocks: BBO_missing=%(shadow_block_bbo_unavailable)d, "
        "BBO_stale=%(shadow_block_bbo_stale)d, book_unconfirmed=%(shadow_block_order_book_not_confirmed)d, "
        "ATR=%(shadow_block_atr_not_ready)d, spread=%(shadow_block_spread)d, other=%(shadow_block_other)d); "
        "signal_guard_other=%(signal_blocked)d, RiskManager_pre_signal=%(risk_blocked)d, "
        "минимальный_лот_по_риску=%(zero_lot)d, BBO_entry_block=%(execution_bbo_blocked)d, "
        "ордеров_принято/открыто=%(orders_scheduled)d",
        values,
    )
    shadow = scalping_shadow_tracker.statistics_snapshot()
    eligible = shadow["eligible"]
    ineligible = shadow["ineligible"]
    cost_model = shadow.get("cost_model", {})
    logger.info(
        "[STRATEGY SHADOW SCORECARD] cost_status=%s costs=commission %.4f%%/side slippage %.2fbps; "
        "eligible labels=%d ok=%d ok_rate=%.1f%% late=%.1f%% no_fresh_bbo=%.1f%% "
        "positive=%.1f%% avg_gross=%+.5f%% avg_net=%+.5f%% "
        "MFE=%+.5f%%@%.1fs MAE=%+.5f%%@%.1fs BBO_obs=%.1f span=%.1fs; "
        "ineligible labels=%d ok=%d ok_rate=%.1f%% late=%.1f%% no_fresh_bbo=%.1f%% "
        "positive=%.1f%% avg_gross=%+.5f%% avg_net=%+.5f%% "
        "MFE=%+.5f%%@%.1fs MAE=%+.5f%%@%.1fs BBO_obs=%.1f span=%.1fs; "
        "pending=%d pending_tickers=%d; segment_groups=%d/%d (%.1f%%) "
        "segment_overflow_labels=%d omitted_segment_updates=%d; "
        "signal_attribution linked=%d pending=%d not_evaluated=%d legacy=%d invalid=%d "
        "execution_opened=%d accepted=%d blocked=%d failed=%d",
        str(cost_model.get("status", "UNKNOWN")),
        float(cost_model.get("commission_pct_per_side", 0.0)),
        float(cost_model.get("slippage_bps", 0.0)),
        eligible["labels"], eligible["ok"], eligible["ok_rate_pct"],
        eligible["late_rate_pct"], eligible["no_fresh_bbo_rate_pct"],
        eligible["positive_rate_pct"],
        eligible["average_gross_return_pct"], eligible["average_net_return_pct"],
        eligible["average_mfe_pct"], eligible["average_time_to_mfe_sec"],
        eligible["average_mae_pct"], eligible["average_time_to_mae_sec"],
        eligible["average_valid_bbo_observations"], eligible["average_bbo_observation_span_sec"],
        ineligible["labels"], ineligible["ok"], ineligible["ok_rate_pct"],
        ineligible["late_rate_pct"], ineligible["no_fresh_bbo_rate_pct"],
        ineligible["positive_rate_pct"],
        ineligible["average_gross_return_pct"], ineligible["average_net_return_pct"],
        ineligible["average_mfe_pct"], ineligible["average_time_to_mfe_sec"],
        ineligible["average_mae_pct"], ineligible["average_time_to_mae_sec"],
        ineligible["average_valid_bbo_observations"], ineligible["average_bbo_observation_span_sec"],
        shadow.get("operational", {}).get("pending_candidates", 0),
        shadow.get("operational", {}).get("pending_tickers", 0),
        shadow.get("segment_capacity", {}).get("groups_retained", 0),
        shadow.get("segment_capacity", {}).get("groups_limit", 0),
        shadow.get("segment_capacity", {}).get("capacity_utilization_pct", 0.0),
        shadow.get("segment_capacity", {}).get("labels_with_omitted_segments", 0),
        shadow.get("segment_capacity", {}).get("omitted_segment_key_updates", 0),
        shadow.get("signal_attribution", {}).get("states", {}).get("LINKED", 0),
        shadow.get("signal_attribution", {}).get("states", {}).get("PENDING", 0),
        shadow.get("signal_attribution", {}).get("states", {}).get("NOT_EVALUATED", 0),
        shadow.get("signal_attribution", {}).get("states", {}).get("LEGACY", 0),
        shadow.get("signal_attribution", {}).get("states", {}).get("INVALID", 0),
        shadow.get("signal_attribution", {}).get("linked_execution_statuses", {}).get("OPENED", 0),
        shadow.get("signal_attribution", {}).get("linked_execution_statuses", {}).get("ACCEPTED", 0),
        shadow.get("signal_attribution", {}).get("linked_execution_statuses", {}).get("BLOCKED", 0),
        shadow.get("signal_attribution", {}).get("linked_execution_statuses", {}).get("FAILED", 0),
    )
    segments = shadow.get("segments", {})
    for side in ("BUY", "SELL"):
        row = segments.get(f"side={side}")
        if row and int(row.get("labels", 0)) > 0:
            logger.info(
                "[STRATEGY SHADOW SIDE] side=%s labels=%d ok=%d positive=%.1f%% "
                "avg_gross=%+.5f%% avg_net=%+.5f%% MFE=%+.5f%% MAE=%+.5f%%",
                side, row["labels"], row["ok"], row["positive_rate_pct"],
                row["average_gross_return_pct"], row["average_net_return_pct"],
                row["average_mfe_pct"], row["average_mae_pct"],
            )
    ticker_rows = [
        (key, row) for key, row in segments.items()
        if key.startswith("ticker=") and int(row.get("ok", 0)) >= 5
    ]
    for key, row in sorted(ticker_rows, key=lambda item: int(item[1].get("ok", 0)), reverse=True)[:5]:
        logger.info(
            "[STRATEGY SHADOW TICKER] %s labels=%d ok=%d positive=%.1f%% avg_net=%+.5f%%",
            key, row["labels"], row["ok"], row["positive_rate_pct"], row["average_net_return_pct"],
        )
    for prefix in (
        "regime=", "market_regime=", "volatility_regime=", "liquidity_regime=",
        "component=", "horizon_component=",
        "directional_regime=", "cost_to_atr_bucket=", "cost_gate_band=", "spread_gate_band=",
        "score_band=", "horizon=",
        "hour_msk=", "hard_block=", "ofi_alignment_5s=", "side_ofi_alignment_5s=",
        "spread_atr_bucket=", "trade_count_bucket=", "flow_alignment=", "side_flow_alignment=",
        "market_regime_queue_alignment_5s=", "market_regime_flow_alignment_30s=",
        "market_regime_ofi_alignment_5s=", "market_regime_signal_confluence=",
        "signal_attribution_state=", "signal_engine=", "signal_candidate_decision=", "signal_candidate_vs_final=",
        "signal_verdict_status=", "signal_reason_code=", "signal_execution_status=",
        "signal_score_band=", "signal_block=", "horizon_signal_candidate_vs_final=",
        "horizon_signal_decision=", "horizon_signal_status=",
        "llm_model_decision=", "llm_final_decision=", "llm_signal_status=",
        "llm_execution_status=", "llm_confidence_bucket=",
    ):
        grouped = [
            (key, row) for key, row in segments.items()
            if key.startswith(prefix) and int(row.get("labels", 0)) >= 3
        ]
        for key, row in sorted(grouped, key=lambda item: int(item[1].get("labels", 0)), reverse=True)[:3]:
            logger.info(
                "[STRATEGY SHADOW SEGMENT] %s labels=%d ok=%d positive=%.1f%% "
                "avg_gross=%+.5f%% avg_net=%+.5f%% PF=%s sample=%s",
                key, row["labels"], row["ok"], row["positive_rate_pct"],
                row["average_gross_return_pct"], row["average_net_return_pct"],
                f'{row["profit_factor"]:.3f}' if row.get("profit_factor") is not None else "N/A",
                row.get("sample_quality", "UNKNOWN"),
            )
    _log_open_position_bbo_diagnostics()


def _trade_flow_guard_block(reason: str) -> None:
    """Increment a stable reason bucket; keep costs and queue/flow blocks distinct."""
    _trade_flow_inc("guard_blocked")
    _trade_flow_inc("guard_" + classify_guard_reason(reason))


def _guard_reason_bucket(reason: str) -> str:
    """Share the taxonomy while preserving the retryable quotes bucket."""
    return classify_guard_reason(reason)


def _mark_shadow_signal_not_evaluated(candidate_id: object, reason_code: str) -> None:
    """Record a candidate rejected before deterministic signal evaluation."""
    identifier = str(candidate_id or "").strip()
    if not identifier:
        return
    if scalping_shadow_tracker.mark_signal_not_evaluated(
        identifier, reason_code=reason_code,
    ):
        _trade_flow_inc("shadow_signal_not_evaluated")
        _trade_flow_inc("shadow_signal_not_evaluated_" + _guard_reason_bucket(reason_code))


def _log_prefilter_blocked(ticker: str, reason: str, *, interval_sec: float = 15.0) -> None:
    """Rate-limit identical prefilter warnings per ticker and reason category."""
    bucket = _guard_reason_bucket(reason)
    key = (str(ticker).upper(), bucket)
    now = time_module.monotonic()
    with _prefilter_log_lock:
        last = _prefilter_last_logged.get(key, 0.0)
        if now - last < interval_sec:
            return
        _prefilter_last_logged[key] = now
    logger.warning(
        "⏭️ [PRE-SIGNAL FILTER] %s пропущен до оценки сигнала (%s): %s",
        ticker, bucket, reason,
    )


def _paper_strategy_quality_gate_enabled() -> bool:
    if not bool(getattr(execution_engine, "paper_mode", False)):
        return False
    return str(get_parameter("PAPER_STRATEGY_QUALITY_GATE", True)).strip().lower() not in {
        "0", "false", "no", "off", "disabled",
    }


def _paper_strategy_edge_calibration_gate_enabled() -> bool:
    return strategy_edge_calibration_gate_enabled(
        paper_mode=bool(getattr(execution_engine, "paper_mode", False)),
        configured_value=get_parameter("PAPER_EDGE_CALIBRATION_GATE", None),
    )


def _log_scalping_shadow(ticker: str, direction: str, metrics: dict[str, Any]) -> dict[str, Any]:
    """Log a research-only strategy score; it never changes the baseline order path."""
    # PRE-SIGNAL validation can stop early on a missing/invalid M1 trigger.
    # Run the same pure economics calculation for the research record anyway,
    # without using its return value to alter the already-decided entry path.
    try:
        validate_paper_market_quality(
            direction, metrics,
            require_complete_cost_model=False,
            pre_signal_evaluation=True,
        )
    except Exception as exc:
        logger.debug(
            "[STRATEGY SHADOW ECONOMICS] %s %s: analytics unavailable (%s).",
            ticker, direction, type(exc).__name__,
        )
    prepared_at = scalping_shadow_tracker.prepare_candidate_metrics(ticker, metrics)
    result = evaluate_stock_signal(direction, metrics)
    observation_id = scalping_shadow_tracker.record_candidate(
        ticker, direction, metrics, result,
        market_context_prepared=prepared_at is not None,
        now_mono=prepared_at,
    )
    result["candidate_id"] = observation_id
    _trade_flow_inc("strategy_shadow_evaluated")
    _trade_flow_inc("strategy_shadow_pass" if result.get("eligible") else "strategy_shadow_reject")
    shadow_block_keys = {
        "bbo_unavailable": "shadow_block_bbo_unavailable",
        "bbo_stale": "shadow_block_bbo_stale",
        "order_book_not_confirmed": "shadow_block_order_book_not_confirmed",
        "atr_not_ready": "shadow_block_atr_not_ready",
        "spread_above_0.50_pct": "shadow_block_spread",
        "spread_unavailable_or_invalid": "shadow_block_spread_unavailable",
        "spread_atr_unavailable": "shadow_block_spread_atr_unavailable",
        "spread_to_atr_above_limit": "shadow_block_spread_atr_too_wide",
        "bbo_prices_invalid": "shadow_block_bbo_prices_invalid",
        "queue_trade_flow_conflict": "shadow_block_queue_trade_flow_conflict",
        "trade_flow_unavailable_or_stale": "shadow_block_trade_flow_unavailable",
    }
    observed_blocks = set(result.get("hard_blocks", []))
    counted_blocks = set()
    for block in observed_blocks:
        counter = shadow_block_keys.get(block)
        if counter:
            _trade_flow_inc(counter)
            counted_blocks.add(block)
    if observed_blocks - counted_blocks:
        _trade_flow_inc("shadow_block_other", len(observed_blocks - counted_blocks))
    raw_components = result.get("components", {})
    if isinstance(raw_components, dict):
        component_text = ",".join(
            f"{key}={float(value):.1f}"
            for key, value in sorted(raw_components.items())
            if isinstance(value, (int, float)) and math.isfinite(float(value))
        ) or "-"
    else:
        component_text = "-"
    logger.info(
        "🧪 [STRATEGY SHADOW] %s id=%s side=%s eligible=%s score=%.1f/%.0f regime=%s "
        "queue_now=%s queue_5s=%s trade_flow_30s=%s OFI_5s=%s/%s spread_ATR=%s components=%s hard_blocks=%s reasons=%s",
        ticker, observation_id or "-", direction, bool(result.get("eligible")), float(result.get("score", 0.0)),
        float(result.get("threshold", 70.0)), result.get("regime", "UNKNOWN"),
        result.get("queue_imbalance"), result.get("queue_imbalance_5s"),
        result.get("trade_flow_imbalance_30s"), result.get("ofi_5s"),
        result.get("ofi_directional_alignment"), result.get("spread_atr_ratio"), component_text,
        ",".join(result.get("hard_blocks", [])) or "-",
        ",".join(result.get("reasons", [])) or "-",
    )
    return result


def _paper_queue_flow_conflict_reason(direction: str, metrics: dict[str, Any]) -> str:
    """Apply the isolated PAPER queue/flow policy to current market evidence."""
    enabled = str(str(get_parameter("PAPER_QUEUE_FLOW_CONFLICT_GUARD", True))).strip().lower()
    guard_enabled = enabled not in {"0", "false", "no", "off", "disabled"}
    return build_paper_queue_flow_conflict_reason(
        paper_mode=bool(Settings.PAPER_TRADING),
        guard_enabled=guard_enabled,
        conflict_detected=has_queue_trade_flow_conflict(direction, metrics),
        queue_imbalance=metrics.get("queue_imbalance_5s"),
        trade_flow_imbalance=metrics.get("trade_flow_imbalance_30s"),
    )


def _reserve_ai_ticker(
    ticker: str,
    direction: str = "NONE",
    metrics: dict[str, Any] | None = None,
) -> bool:
    return _candidate_runtime.reserve(ticker, direction, metrics)


def _release_ai_ticker(ticker: str) -> None:
    _candidate_runtime.release(ticker)


async def _warmup_selected_m1_history(tickers: tuple[str, ...] | list[str]) -> None:
    """Warm selected symbols from completed Finam M1 bars without blocking the quote loop."""
    now = time_module.monotonic()
    due: list[str] = []
    with _m1_history_warmup_lock:
        for raw in tickers:
            ticker = str(raw or "").strip().upper().split("@")[0]
            if not ticker or ticker in _m1_history_warmup_pending:
                continue
            if ticker in _m1_history_warmed:
                engine = screener.minute_bar_patterns
                snapshot = engine.get_atr_snapshot(ticker)
                state = engine._states.get(ticker, {})
                last_closed = float(state.get("last_closed_bar_monotonic", 0.0) or 0.0)
                age = max(0.0, now - last_closed) if last_closed > 0.0 else -1.0
                still_ready, _ = validate_atr_readiness({
                    "bar_atr": snapshot.get("atr", 0.0),
                    "bar_atr_periods": snapshot.get("periods", 0.0),
                    "bar_atr_age_sec": age,
                })
                if still_ready:
                    continue
                _m1_history_warmed.discard(ticker)
            if now - _m1_history_last_attempt.get(ticker, 0.0) < _M1_HISTORY_RETRY_SEC:
                continue
            _m1_history_warmup_pending.add(ticker)
            _m1_history_last_attempt[ticker] = now
            due.append(ticker)

    for ticker in due:
        try:
            bars = await broker.get_historical_m1_bars(ticker, lookback_minutes=120)
            imported = screener.minute_bar_patterns.load_closed_bars(ticker, bars)
            if imported:
                engine = screener.minute_bar_patterns
                snapshot = engine.get_atr_snapshot(ticker)
                state = engine._states.get(ticker, {})
                last_closed = float(state.get("last_closed_bar_monotonic", 0.0) or 0.0)
                atr_age = max(0.0, time_module.monotonic() - last_closed) if last_closed > 0.0 else -1.0
                atr_ready, atr_reason = validate_atr_readiness({
                    "bar_atr": snapshot.get("atr", 0.0),
                    "bar_atr_periods": snapshot.get("periods", 0.0),
                    "bar_atr_age_sec": atr_age,
                })
                if atr_ready:
                    with _m1_history_warmup_lock:
                        _m1_history_warmed.add(ticker)
                load_diag = state.get("last_history_load", {})
                if not isinstance(load_diag, dict):
                    load_diag = {}
                logger.info(
                    "[M1 HISTORY WARMUP] %s: получено=%d, valid_closed=%d, new=%d, "
                    "merged_closed=%d, ATR_ranges=%.0f, contiguous_bars=%d, "
                    "invalid_ts=%d, invalid_ohlc=%d, open_bar=%d, age=%.1fs, ready=%s; %s",
                    ticker,
                    len(bars),
                    int(load_diag.get("valid_closed_unique", imported) or 0),
                    int(load_diag.get("new_history_bars", 0) or 0),
                    int(load_diag.get("merged_closed_total", imported) or 0),
                    float(snapshot.get("periods", 0.0)),
                    int(load_diag.get("atr_contiguous_bars", 0) or 0),
                    int(load_diag.get("invalid_timestamp_rows", 0) or 0),
                    int(load_diag.get("invalid_ohlc_rows", 0) or 0),
                    int(load_diag.get("current_or_future_rows", 0) or 0),
                    atr_age, atr_ready, atr_reason,
                )
            else:
                logger.warning(
                    "[M1 HISTORY WARMUP] %s: закрытые исторические бары не получены; "
                    "ATR будет прогреваться по live QUOTES.",
                    ticker,
                )
        except Exception as exc:
            logger.warning(
                "[M1 HISTORY WARMUP] %s failed (%s); live-built ATR remains active.",
                ticker, type(exc).__name__,
            )
        finally:
            with _m1_history_warmup_lock:
                _m1_history_warmup_pending.discard(ticker)
        try:
            request_interval = max(
                0.1, float(get_parameter("FINAM_METADATA_REQUEST_INTERVAL_SEC", 0.36))
            )
        except (TypeError, ValueError, OverflowError):
            request_interval = 0.36
        await asyncio.sleep(request_interval)


def _schedule_m1_history_warmup(tickers: tuple[str, ...] | list[str]) -> None:
    """Keep at most one warmup coroutine scheduled while quotes continue to arrive."""
    global _m1_history_warmup_task
    if _m1_history_warmup_task is None or _m1_history_warmup_task.done():
        _m1_history_warmup_task = asyncio.create_task(
            _warmup_selected_m1_history(tuple(tickers))
        )


def _drop_pending_bbo_candidate(ticker: str, expected: dict[str, Any] | None = None) -> bool:
    key = str(ticker or "").strip().upper()
    with _pending_bbo_lock:
        current = _pending_bbo_candidates.get(key)
        if current is not None and (expected is None or current is expected):
            _pending_bbo_candidates.pop(key, None)
            return True
    return False


def _cancel_pending_bbo_candidate(ticker: str, expected: dict[str, Any] | None = None) -> bool:
    removed = _drop_pending_bbo_candidate(ticker, expected)
    if removed:
        _trade_flow_inc("bbo_cancelled")
    return removed


def _expire_pending_bbo_candidates(now: float | None = None) -> None:
    current_time = time_module.monotonic() if now is None else now
    expired: list[str] = []
    with _pending_bbo_lock:
        for ticker, item in list(_pending_bbo_candidates.items()):
            created_at = float(item.get("created_at", 0.0) or 0.0)
            if created_at <= 0.0 or current_time - created_at > _PENDING_BBO_CANDIDATE_TTL_SEC:
                _pending_bbo_candidates.pop(ticker, None)
                expired.append(ticker)
    for ticker in expired:
        _trade_flow_inc("bbo_expired")
        logger.debug("⌛ Отложенный кандидат %s истёк: свежий BBO не поступил за %.2f сек.", ticker, _PENDING_BBO_CANDIDATE_TTL_SEC)


def _store_pending_bbo_candidate(
    ticker: str,
    payload: dict[str, Any],
    received_monotonic: object | None = None,
) -> None:
    # TTL starts when the candidate is actually stored. Repeated ticks for
    # the same ticker/side refresh evidence but do not restart the TTL or replace
    # the waiter object; this prevents the resume path from chasing a moving target.
    now = time_module.monotonic()
    key = str(ticker).strip().upper().split("@")[0]
    with _pending_bbo_lock:
        previous = _pending_bbo_candidates.get(key)
        entry, status = coalesce_pending_bbo_entry(
            previous, payload, now=now, ttl_sec=_PENDING_BBO_CANDIDATE_TTL_SEC
        )
        if status == "coalesced" and previous is not None:
            previous["payload"] = entry["payload"]
            _pending_bbo_candidates[key] = previous
        else:
            _pending_bbo_candidates[key] = entry
    if status == "expired":
        _trade_flow_inc("bbo_expired")
    elif status == "coalesced":
        _trade_flow_inc("bbo_coalesced")
        logger.debug("♻️ [PRE-SIGNAL COALESCE] %s: повторный сигнал обновил существующее ожидание.", key)
        return
    elif status == "superseded":
        _trade_flow_inc("bbo_superseded")
    _trade_flow_inc("bbo_deferred")
    logger.info(
        "⏳ [PRE-SIGNAL WAIT] %s: кандидат ожидает целостный свежий ORDER_BOOK (TTL=%.2fs; status=%s).",
        key, _PENDING_BBO_CANDIDATE_TTL_SEC, status,
    )


def _bbo_resume_reason_bucket(reason: object) -> str:
    """Delegate BBO recovery diagnostics to the isolated taxonomy."""
    return classify_bbo_resume_reason(reason)


async def _resume_pending_bbo_candidate(
    ticker: str,
    *,
    trigger: str = "ORDER_BOOK",
) -> None:
    """Revalidate a short-lived candidate after a coherent book or fresh quote event."""
    key = str(ticker or "").strip().upper().split("@")[0]
    with _pending_bbo_lock:
        pending = _pending_bbo_candidates.get(key)
    if pending is None:
        return

    normalized_trigger = str(trigger or "ORDER_BOOK").strip().upper()
    _trade_flow_inc("bbo_resume_attempted")
    _trade_flow_inc(
        "bbo_resume_from_quotes" if normalized_trigger == "QUOTES" else "bbo_resume_from_book"
    )

    now = time_module.monotonic()
    created_at = float(pending.get("created_at", 0.0) or 0.0)
    if created_at <= 0.0 or now - created_at > _PENDING_BBO_CANDIDATE_TTL_SEC:
        _drop_pending_bbo_candidate(key, pending)
        _trade_flow_inc("bbo_expired")
        _trade_flow_inc("bbo_resume_expired")
        return

    payload = pending.get("payload")
    if not isinstance(payload, dict):
        _trade_flow_inc("bbo_resume_invalid_payload")
        _cancel_pending_bbo_candidate(key, pending)
        return
    if (
        getattr(execution_engine, "_maintenance_active", False)
        or payload.get("paper_session_generation") != _paper_session_generation
    ):
        _mark_shadow_signal_not_evaluated(payload.get("shadow_candidate_id"), "PAPER_SESSION_CHANGED")
        _trade_flow_inc("bbo_resume_session_cancelled")
        _cancel_pending_bbo_candidate(key, pending)
        return

    funnel_status = screener.get_status()
    if not funnel_status.get("ready"):
        _mark_shadow_signal_not_evaluated(payload.get("shadow_candidate_id"), "FUNNEL_NOT_READY")
        _trade_flow_inc("bbo_resume_funnel_not_ready")
        _cancel_pending_bbo_candidate(key, pending)
        return
    if key not in set(funnel_status.get("selected_tickers", [])):
        _mark_shadow_signal_not_evaluated(payload.get("shadow_candidate_id"), "TOP15_DESELECTED")
        _trade_flow_inc("bbo_resume_not_selected")
        _cancel_pending_bbo_candidate(key, pending)
        return

    active_tickers = execution_engine.get_open_position_tickers()
    if key in active_tickers or key in getattr(execution_engine, "_opening_tickers", set()):
        _mark_shadow_signal_not_evaluated(payload.get("shadow_candidate_id"), "POSITION_ALREADY_OPEN")
        _trade_flow_inc("bbo_resume_active_position")
        _cancel_pending_bbo_candidate(key, pending)
        _trade_flow_inc("active_position_skipped")
        return

    metrics = payload.get("metrics")
    if not isinstance(metrics, dict):
        _mark_shadow_signal_not_evaluated(payload.get("shadow_candidate_id"), "INVALID_METRICS_PAYLOAD")
        _trade_flow_inc("bbo_resume_invalid_payload")
        _cancel_pending_bbo_candidate(key, pending)
        return

    book_ready, book_reason = refresh_candidate_bbo_metrics(screener, key, metrics, now=now)
    if not book_ready:
        _trade_flow_inc("bbo_resume_" + _bbo_resume_reason_bucket(book_reason))
        logger.debug(
            "[PRE-SIGNAL BBO RESUME WAIT] %s trigger=%s: %s",
            key, normalized_trigger, book_reason,
        )
        return

    direction = infer_candidate_direction(metrics)
    original_direction = str(payload.get("candidate_direction", "")).upper()
    if direction not in {"BUY", "SELL"} or direction != original_direction:
        _mark_shadow_signal_not_evaluated(payload.get("shadow_candidate_id"), "DIRECTION_CHANGED")
        _trade_flow_inc("bbo_resume_direction_changed")
        _cancel_pending_bbo_candidate(key, pending)
        _trade_flow_inc("direction_prefilter_skipped")
        return

    queue_flow_reason = _paper_queue_flow_conflict_reason(direction, metrics)
    evidence_ok, evidence_reason = validate_entry_evidence(
        direction, metrics,
        paper_mode=bool(getattr(execution_engine, "paper_mode", False)),
        # Do not suppress the signal verdict because a slippage estimate is uncalibrated.
        # The post-signal guard and ExecutionLayer still require a complete cost model.
        require_complete_cost_model=False,
        pre_signal_evaluation=True,
        # Strategy score remains a strict post-signal gate; PRE-SIGNAL is analytical only.
        require_strategy_quality=False,
    )
    if queue_flow_reason:
        evidence_ok, evidence_reason = False, queue_flow_reason

    # A resumed candidate is scored only after fresh BBO and PRE-SIGNAL economics
    # have been attached to its metrics. Reuse an existing shadow ID when present.
    if not payload.get("shadow_candidate_id"):
        shadow_result = _log_scalping_shadow(key, direction, metrics)
        payload["shadow_candidate_id"] = shadow_result.get("candidate_id")
    if not evidence_ok:
        if _guard_reason_bucket(evidence_reason) == "quotes":
            _trade_flow_inc("bbo_resume_evidence_quotes")
            return
        _mark_shadow_signal_not_evaluated(payload.get("shadow_candidate_id"), "SIGNAL_EVIDENCE_BLOCKED")
        _trade_flow_inc("bbo_resume_evidence_blocked")
        _cancel_pending_bbo_candidate(key, pending)
        _trade_flow_inc("prefilter_blocked")
        _trade_flow_guard_block(evidence_reason)
        _log_prefilter_blocked(key, evidence_reason)
        return

    atr_ready, atr_reason = validate_atr_readiness(metrics)
    if not atr_ready:
        _mark_shadow_signal_not_evaluated(payload.get("shadow_candidate_id"), "ATR_NOT_READY")
        _trade_flow_inc("bbo_resume_atr_blocked")
        _trade_flow_inc("atr_unready_candidates")
        _cancel_pending_bbo_candidate(key, pending)
        _log_prefilter_blocked(key, atr_reason, interval_sec=60.0)
        return

    # A same-side tick may have refreshed the pending payload while this
    # coroutine was validating the book. Never enqueue stale evidence or remove
    # the newer payload; a later event will revalidate that newer candidate.
    with _pending_bbo_lock:
        still_current = (
            _pending_bbo_candidates.get(key) is pending
            and pending.get("payload") is payload
        )
    if not still_current:
        _mark_shadow_signal_not_evaluated(payload.get("shadow_candidate_id"), "PAYLOAD_SUPERSEDED")
        _trade_flow_inc("bbo_resume_payload_changed")
        return

    if not _reserve_ai_ticker(key, payload.get("candidate_direction"), metrics):
        _mark_shadow_signal_not_evaluated(payload.get("shadow_candidate_id"), "AI_DEDUPLICATED")
        _trade_flow_inc("bbo_resume_deduplicated")
        _cancel_pending_bbo_candidate(key, pending)
        _trade_flow_inc("candidate_deduplicated")
        return

    payload["bid"] = metrics.get("bid", 0.0)
    payload["ask"] = metrics.get("ask", 0.0)
    payload["bid_size"] = metrics.get("bid_size", 0.0)
    payload["ask_size"] = metrics.get("ask_size", 0.0)
    try:
        anomaly_queue.put_nowait(_make_priority_item(1, "MARKET_TICK", payload))
        _drop_pending_bbo_candidate(key, pending)
        _trade_flow_inc("bbo_resumed")
        _trade_flow_inc("anomalies_queued")
        _trade_flow_inc("prefilter_pass_buy" if direction == "BUY" else "prefilter_pass_sell")
        logger.info(
            "✅ [PRE-SIGNAL RESUME] %s: свежий BBO и ORDER_BOOK подтверждены; "
            "кандидат %s передан в очередь Signal Engine (trigger=%s).",
            key, direction, normalized_trigger,
        )
        update_numpy_impulse_status(key)
    except asyncio.QueueFull:
        _mark_shadow_signal_not_evaluated(payload.get("shadow_candidate_id"), "AI_QUEUE_FULL")
        _release_ai_ticker(key)
        _drop_pending_bbo_candidate(key, pending)
        _trade_flow_inc("bbo_resume_queue_full")
        _trade_flow_inc("queue_dropped")
        logger.error("Очередь AI-сигналов заполнена; восстановленный кандидат %s отброшен.", key)


# Последний рассчитанный срез баланса для UI. Не изменяет внутреннюю риск-модель.
_dashboard_balance_snapshot = {
    "equity": round(DEPOSIT, 2),
    "initial_deposit": round(DEPOSIT, 2),
    "free_margin": round(DEPOSIT, 2),
    "margin_used": 0.0,
    "exposure_cap": round(DEPOSIT * 0.15, 2),
    "exposure_cap_pct": 0.15,
    "single_position_cap": round(DEPOSIT * 0.05, 2),
    "unreconciled_positions_count": 0,
    "pnl": 0.0,
    "realized_pnl": 0.0,
    "open_pnl": 0.0,
    "active_positions_count": 0,
}
_balance_guard_last_signature: tuple[int, bool] | None = None

def _latest_screener_prices() -> dict[str, float]:
    """Последние известные цены по инструментам из локального рыночного скринера."""
    prices: dict[str, float] = {}
    for ticker, data in getattr(screener, "history", {}).items():
        try:
            count = int(data.get("count", 0))
            values = data.get("prices")
            if count > 0 and values is not None:
                price = float(values[min(count, len(values)) - 1])
                if price > 0 and price == price and price != float("inf"):
                    prices[str(ticker).strip().upper().split("@")[0]] = price
        except (TypeError, ValueError, IndexError, AttributeError):
            continue
    return prices

async def _get_dashboard_open_positions() -> list[dict]:
    """Read open positions from the authoritative source for the current execution mode."""
    if getattr(execution_engine, "paper_mode", True):
        raw = getattr(execution_engine, "paper_positions", getattr(execution_engine, "_paper_positions", {}))
        values = list(raw.values()) if isinstance(raw, dict) else []
    else:
        # In LIVE mode, execute_order persists accepted orders in the trade journal.
        # Read this low-frequency snapshot here (one-second sync), not for every market tick.
        try:
            active = await db_manager.get_active_positions()
            values = list(active.values()) if isinstance(active, dict) else []
        except Exception as exc:
            logger.debug("Не удалось получить LIVE-позиции для расчёта капитала: %s", exc)
            values = []
    return [dict(item) for item in values if isinstance(item, dict) and str(item.get("status", "OPEN")).upper() == "OPEN"]

async def _refresh_dashboard_balance_snapshot(positions: list[dict] | None = None) -> dict:
    """Build a non-mark-to-market dashboard snapshot.

    Free cash = configured initial deposit + realized net PnL - acquisition cost
    of currently open assets. The assets field uses entry_price * quantity and
    therefore stays unchanged when market quotes move. Total PnL also includes
    floating PnL from open positions. The original deposit remains unchanged for
    risk limits; equity reports deposit plus total (realized + floating) PnL.
    """
    global _dashboard_balance_snapshot
    from portfolio.portfolio_metrics import calculate_assets_used, calculate_free_balance

    if positions is None:
        positions = await _get_dashboard_open_positions()

    try:
        initial_deposit = float(DEPOSIT)
        if not math.isfinite(initial_deposit) or initial_deposit < 0:
            raise ValueError("invalid configured deposit")
    except (TypeError, ValueError, OverflowError):
        initial_deposit = float(getattr(risk_manager, "initial_deposit", 0.0) or 0.0)

    try:
        pnl = float(getattr(risk_manager, "total_session_pnl", getattr(risk_manager, "session_pnl", 0.0)))
        if not math.isfinite(pnl):
            pnl = 0.0
    except (TypeError, ValueError, OverflowError):
        pnl = 0.0

    try:
        realized_pnl = float(getattr(risk_manager, "realized_pnl", 0.0) or 0.0)
        if not math.isfinite(realized_pnl):
            realized_pnl = 0.0
    except (TypeError, ValueError, OverflowError):
        realized_pnl = 0.0

    try:
        open_pnl = float(getattr(risk_manager, "open_pnl", pnl - realized_pnl) or 0.0)
        if not math.isfinite(open_pnl):
            open_pnl = pnl - realized_pnl
    except (TypeError, ValueError, OverflowError):
        open_pnl = pnl - realized_pnl

    # Old PAPER positions are not restored as live simulated positions after a
    # restart. Until an operator reviews them, their saved acquisition cost stays
    # reserved and all new entries are blocked by ExecutionLayer.
    unresolved_map = (
        getattr(execution_engine, "_unreconciled_paper_positions", {})
        if getattr(execution_engine, "paper_mode", True) else {}
    )
    unresolved_positions = list(unresolved_map.values()) if isinstance(unresolved_map, dict) else []
    capital_positions = list(positions)
    seen_ids = {str(p.get("id", "")) for p in capital_positions if isinstance(p, dict)}
    for unresolved in unresolved_positions:
        if isinstance(unresolved, dict) and str(unresolved.get("id", "")) not in seen_ids:
            capital_positions.append(unresolved)

    assets_used = calculate_assets_used(
        positions=capital_positions,
        # The helper intentionally ignores live prices and uses purchase price.
        latest_prices=None,
        lot_sizes=LOT_SIZES,
    )
    free_balance = calculate_free_balance(initial_deposit + realized_pnl, assets_used)
    max_gross_pct = min(max(0.0, float(getattr(execution_engine, "max_gross_exposure_pct", 0.15))), 0.15)
    max_single_pct = min(max(0.0, float(getattr(execution_engine, "max_single_position_pct", 0.05))), 0.05)
    exposure_cap = round(initial_deposit * max_gross_pct, 2)
    single_position_cap = round(initial_deposit * max_single_pct, 2)
    _dashboard_balance_snapshot = {
        "equity": round(initial_deposit + pnl, 2),
        "initial_deposit": round(initial_deposit, 2),
        "free_margin": free_balance,
        "margin_used": round(assets_used, 2),
        "exposure_cap": exposure_cap,
        "exposure_cap_pct": max_gross_pct,
        "single_position_cap": single_position_cap,
        "unreconciled_positions_count": len(unresolved_positions),
        "pnl": round(pnl, 2),
        "realized_pnl": round(realized_pnl, 2),
        "open_pnl": round(open_pnl, 2),
        "active_positions_count": len(positions),
    }

    global _balance_guard_last_signature
    over_cap = assets_used > exposure_cap
    signature = (len(unresolved_positions), over_cap)
    if signature != _balance_guard_last_signature:
        if unresolved_positions:
            logger.critical(
                "🛑 [PAPER RECONCILIATION GUARD] %d старых PAPER-позиций на сверке; их себестоимость %.2f ₽ учтена в активах. Новые входы заблокированы.",
                len(unresolved_positions), calculate_assets_used(unresolved_positions, lot_sizes=LOT_SIZES),
            )
        if over_cap:
            logger.error(
                "🚨 [BALANCE GUARD] Себестоимость активов %.2f ₽ превышает лимит задействования %.2f ₽ (%.0f%% депозита). Новые входы будут заблокированы.",
                assets_used, exposure_cap, max_gross_pct * 100,
            )
        _balance_guard_last_signature = signature
    return dict(_dashboard_balance_snapshot)


def _make_priority_item(priority: int, event_type: str, payload: dict[str, Any]) -> PriorityItem:
    """Совместимый фасад для общей фабрики событий с уникальным tie-breaker."""
    return market_event_runtime.build(priority, event_type, payload)



# Все 88 инструментов остаются подписанными для сбора сравнимой статистики.
# В Signal Engine допускаются только события от выбранного локальным рейтингом top-N.
screener.set_universe(TICKERS_TO_TRADE)

# --------------------------------------------------------------
#  2️⃣  НЕБЛОКИРУЮЩИЙ ДИСКОВЫЙ БОРТОВОЙ ЖУРНАЛ ТЕСТОВ
# --------------------------------------------------------------
_tracked_operation_tasks: set[asyncio.Task] = set()


def _spawn_tracked_operation(coro, *, name: str) -> asyncio.Task:
    """Keep a strong reference to critical fire-and-forget work until it completes."""
    task = asyncio.create_task(coro, name=name)
    _tracked_operation_tasks.add(task)

    def _on_done(completed: asyncio.Task) -> None:
        _tracked_operation_tasks.discard(completed)
        if completed.cancelled():
            return
        try:
            error = completed.exception()
        except asyncio.CancelledError:
            return
        if error is not None:
            logger.error(
                "[BACKGROUND OPERATION FAILED] task=%s error=%r",
                completed.get_name(),
                error,
                exc_info=(type(error), error, error.__traceback__),
            )

    task.add_done_callback(_on_done)
    return task


async def _drain_tracked_operations() -> None:
    """Wait for queued verdict-file writes and in-flight order publications at shutdown."""
    while _tracked_operation_tasks:
        pending = tuple(_tracked_operation_tasks)
        await asyncio.gather(*pending, return_exceptions=True)
        for task in pending:
            _tracked_operation_tasks.discard(task)
    logger.info("[BACKGROUND OPERATIONS] shutdown drain complete.")


def _sync_write_trading_log(log_line: str):
    """Write one complete verdict block through the durable 15 MiB log handler."""
    try:
        logging.getLogger("Piluitus.Verdicts").info("%s", log_line.rstrip("\n"))
    except Exception as exc:
        logger.error("Ошибка записи вердикта в тематический лог: %s", exc, exc_info=True)


async def log_trading_event_to_file(
    ticker: str,
    price: float,
    decision: str,
    confidence: float,
    tactic: str,
    critic: str,
    *,
    candidate_id: str | None = None,
    verdict_id: str | None = None,
    model_confidence: float | None = None,
    final_confidence: float | None = None,
):
    """Асинхронный неблокирующий регистратор вердиктов текущего запуска."""
    run_id = re.sub(r"[^A-Za-z0-9_-]", "_", str(RUN_ID or "unknown"))
    if not RUN_LOG_PATHS.get("verdicts"):
        logger.error("Файл verdicts недоступен; вердикт %s по %s не записан.", verdict_id, ticker)
        return

    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    model_confidence_value = confidence if model_confidence is None else model_confidence
    final_confidence_text = (
        f"{final_confidence:.1f}%" if final_confidence is not None else "N/A"
    )
    log_line = (
        f"========================================================================\n"
        f"⏰ ВРЕМЯ: {timestamp} | АКТИВ: {ticker} | ЦЕНА: {price} ₽\n"
        f"🧩 ЗАПУСК: {run_id} | candidate_id={candidate_id or 'NONE'} | verdict_id={verdict_id or 'NONE'}\n"
        f"🎯 РЕШЕНИЕ ИИ: {decision} (Модель: {model_confidence_value:.1f}% | "
        f"Финальный фильтр: {final_confidence_text})\n"
        f"------------------------------------------------------------------------\n"
        f"📝 ТАКТИКА: {tactic}\n"
        f"🧐 КРИТИКА: {critic}\n"
        f"========================================================================\n"
    )

    loop = asyncio.get_running_loop()
    await loop.run_in_executor(None, _sync_write_trading_log, log_line)
# --------------------------------------------------------------
#  3️⃣  CONNECTION MANAGER (WebSocket)
# --------------------------------------------------------------
class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)
            logger.info("🔌 WS‑клиент отключён")

    async def broadcast(self, message: str):
        # Iterate over a snapshot: disconnecting a failed socket must not skip
        # the next client. Dead sockets are removed immediately instead of being
        # retried on every dashboard update.
        for conn in tuple(self.active_connections):
            try:
                await conn.send_text(message)
            except Exception as exc:
                self.disconnect(conn)
                logger.debug(
                    "[FRONTEND WS] stale connection removed after send failure: %s",
                    type(exc).__name__,
                )

manager = ConnectionManager()

# --------------------------------------------------------------
#  4️⃣  ПОЛИМОРФНЫЙ ТИКЕРНЫЙ ОБРАБОТЧИК С АВТО-ЗАВЕРШЕНИЕМ ПОЗИЦИЙ
# --------------------------------------------------------------
async def process_market_event(event: Any):
    """Обновляет локальную воронку по каждой котировке и направляет в Signal Engine только top-N."""
    global tick_counter, _last_funnel_log_at, _last_funnel_log_key, _last_funnel_ready
    event_session_generation = _paper_session_generation
    # Keep consuming market events while maintenance is active: PAPER positions
    # still need LAST_TRADE/ORDER_BOOK updates for their existing exit monitor.
    # MarketWorker independently rejects every queued entry candidate under the
    # maintenance lock, so this path cannot authorize new positions.
    _expire_pending_bbo_candidates()
    try:
        # Instrument trades update the trade-flow accumulator independently of QUOTES.
        if isinstance(event, dict) and str(event.get("event_type", "")).upper() == "INSTRUMENT_TRADE":
            trade_ticker = str(event.get("ticker") or "").strip().upper().split("@")[0]
            if not trade_ticker:
                _trade_flow_inc("instrument_trades_invalid")
                return
            trade_result = screener.push_trade(
                ticker=trade_ticker, price=event.get("price", 0.0),
                size=event.get("size", 0.0), trade_id=event.get("trade_id"),
                side=event.get("side"), event_timestamp=event.get("timestamp"),
                received_monotonic=event.get("received_monotonic"),
            )
            if trade_result.get("accepted"):
                _trade_flow_inc("instrument_trades_received")
                # Real exchange prints must be checked for a PAPER SL/TP trigger
                # immediately. The monitor still requires a fresh executable BBO
                # before recording any simulated close price.
                if (
                    getattr(execution_engine, "paper_mode", False)
                    and trade_ticker in getattr(execution_engine, "paper_positions", {})
                ):
                    try:
                        execution_engine.schedule_paper_position_monitor(
                            trade_ticker,
                            event.get("price"),
                            db_manager,
                            event_source="LAST_TRADE",
                            event_timestamp=event.get("timestamp"),
                        )
                    except Exception as monitor_exc:
                        logger.error(
                            "[PAPER TRADE PRINT MONITOR] %s: не удалось передать принт в монитор выхода: %s",
                            trade_ticker, monitor_exc, exc_info=True,
                        )
            else:
                trade_reason = str(trade_result.get("reason") or "rejected")
                _trade_flow_inc("instrument_trades_" + trade_reason)
                # Rejected trade events never invalidate the independent QUOTES-driven M1 history.
            return

        # ORDER_BOOK events have no last-trade price. Route them before the QUOTES
        # normalizer, otherwise price<=0 would silently discard every book update.
        if isinstance(event, dict) and str(event.get("event_type", "")).upper() == "ORDER_BOOK":
            book_ticker = str(event.get("ticker") or event.get("security_code") or "").strip().upper().split("@")[0]
            if not book_ticker:
                _trade_flow_inc("orderbook_unusable")
                return
            try:
                book_result = await screener.push_order_book(
                    ticker=book_ticker,
                    bid=float(event.get("bid", 0.0) or 0.0),
                    ask=float(event.get("ask", 0.0) or 0.0),
                    bid_size=float(event.get("bid_size", 0.0) or 0.0),
                    ask_size=float(event.get("ask_size", 0.0) or 0.0),
                    bid_present=bool(event.get("bid_present", True)),
                    ask_present=bool(event.get("ask_present", True)),
                    bid_size_present=bool(event.get("bid_size_present", True)),
                    ask_size_present=bool(event.get("ask_size_present", True)),
                    bid_timestamp=event.get("bid_timestamp") or event.get("order_book_timestamp"),
                    ask_timestamp=event.get("ask_timestamp") or event.get("order_book_timestamp"),
                    order_book_timestamp=event.get("order_book_timestamp"),
                    received_monotonic=event.get("received_monotonic"),
                    book_valid=bool(event.get("book_valid", True)),
                    book_reason=str(event.get("book_reason") or ""),
                    bid_levels=event.get("bid_levels") if isinstance(event.get("bid_levels"), list) else None,
                    ask_levels=event.get("ask_levels") if isinstance(event.get("ask_levels"), list) else None,
                    bid_levels_present=bool(event.get("bid_levels_present", False)),
                    ask_levels_present=bool(event.get("ask_levels_present", False)),
                )
            except (TypeError, ValueError, KeyError):
                _trade_flow_inc("orderbook_unusable")
                return
            _record_position_order_book_event(book_ticker, book_result)
            _record_paper_bbo_replay(
                book_ticker,
                source="FINAM_ORDER_BOOK",
                event_timestamp=event.get("order_book_timestamp"),
                received_monotonic=event.get("received_monotonic"),
                book_result=book_result,
            )
            if book_result.get("updated") and book_result.get("valid", True):
                _trade_flow_inc("orderbook_updates")
                _trade_flow_inc("orderbook_side_touches", int(book_result.get("bbo_side_touch_count", 0) or 0))
                if book_result.get("heartbeat_only"):
                    _trade_flow_inc("orderbook_heartbeats")
                shadow_metrics: dict[str, Any] = {}
                shadow_bbo_ready, _shadow_bbo_reason = refresh_candidate_bbo_metrics(
                    screener, book_ticker, shadow_metrics, now=time_module.monotonic()
                )
                if shadow_bbo_ready:
                    shadow_labels = scalping_shadow_tracker.observe_market_tick(book_ticker, shadow_metrics)
                    if shadow_labels:
                        await _persist_shadow_outcomes(shadow_labels, source="ORDER_BOOK")
                await _resume_pending_bbo_candidate(book_ticker, trigger="ORDER_BOOK")
                # ORDER_BOOK can refresh BBO independently of QUOTES. Re-run the
                # PAPER exit monitor only after a coherent book confirmation.
                if execution_engine.paper_mode and book_ticker in execution_engine.paper_positions:
                    last_trade_price = execution_engine._latest_price(
                        book_ticker, execution_engine.paper_positions.get(book_ticker)
                    )
                    execution_engine.schedule_paper_position_monitor(
                        book_ticker,
                        last_trade_price if last_trade_price > 0.0 else None,
                        db_manager,
                        event_source="ORDER_BOOK",
                        event_timestamp=event.get("order_book_timestamp"),
                    )
            elif book_result.get("updated"):
                _trade_flow_inc("orderbook_invalid")
                logger.debug(
                    "ORDER_BOOK %s заблокирован: %s",
                    book_ticker, book_result.get("reason", book_result.get("book_reason", "invalid")),
                )
            elif book_result.get("out_of_order"):
                _trade_flow_inc("orderbook_out_of_order")
            else:
                _trade_flow_inc("orderbook_unusable")
                if book_result.get("reason"):
                    logger.debug("ORDER_BOOK %s не принят: %s", book_ticker, book_result["reason"])
            return

        normalized_event = normalize_quote_event(event)
        ticker = normalized_event["ticker"]
        price = normalized_event["price"]
        volume = normalized_event["volume"]
        bid = normalized_event["bid"]
        ask = normalized_event["ask"]
        bid_size = normalized_event["bid_size"]
        ask_size = normalized_event["ask_size"]
        bid_present = normalized_event["bid_present"]
        ask_present = normalized_event["ask_present"]
        bid_size_present = normalized_event["bid_size_present"]
        ask_size_present = normalized_event["ask_size_present"]
        day_volume = normalized_event["day_volume"]
        supplied_metrics = normalized_event["supplied_metrics"]
        event_timestamp = normalized_event["event_timestamp"]
        received_monotonic = normalized_event["received_monotonic"]

        if price <= 0.0 or not ticker or volume < 0.0:
            return
        # Quote ticks do not cancel deferred candidates. They may refresh the
        # two-sided quote confirmation clocks; a pending candidate can resume on
        # QUOTES only while a recently confirmed coherent ORDER_BOOK is still fresh.

        tick_counter += 1
        current_frame = spinner_frames[tick_counter % len(spinner_frames)]
        terminal_status.update(
            f"⚡ [WS ПОТОК ФИНАМ] {current_frame} "
            f"Тиков: {tick_counter:,} | {ticker} {price}₽"
        )

        # Учитываем каждый инструмент в рейтинге, а не только аномальные тики.
        analysis = await screener.push_tick(
            ticker=ticker,
            price=price,
            volume=volume,
            bid=bid,
            ask=ask,
            bid_size=bid_size,
            ask_size=ask_size,
            day_volume=day_volume,
            bid_present=bid_present,
            ask_present=ask_present,
            bid_size_present=bid_size_present,
            ask_size_present=ask_size_present,
            event_timestamp=event_timestamp,
            received_monotonic=received_monotonic,
        )

        _trade_flow_inc("quotes_received")
        accepted_quote_sides = analysis.get("quote_side_updates", {})
        _record_paper_bbo_replay(
            ticker,
            source="FINAM_QUOTES",
            event_timestamp=event_timestamp,
            received_monotonic=received_monotonic,
            sides_present=bool(
                isinstance(accepted_quote_sides, Mapping)
                and (
                    (bid_present and accepted_quote_sides.get("bid"))
                    or (ask_present and accepted_quote_sides.get("ask"))
                )
            ),
        )
        # ORDER_BOOK and QUOTES use independent provider streams. A valid recent
        # book can be confirmed by the newest two-sided QUOTES packet between
        # book deltas; this prevents a pending candidate from expiring merely
        # because no new best-level ORDER_BOOK event arrived within its 1.5s TTL.
        with _pending_bbo_lock:
            has_pending_bbo = ticker in _pending_bbo_candidates
        if has_pending_bbo:
            await _resume_pending_bbo_candidate(ticker, trigger="QUOTES")
        quote_metrics_for_shadow = analysis.get("metrics", {})
        if isinstance(quote_metrics_for_shadow, dict):
            shadow_labels = scalping_shadow_tracker.observe_market_tick(ticker, quote_metrics_for_shadow)
            if shadow_labels:
                await _persist_shadow_outcomes(shadow_labels, source="QUOTES")
        funnel_status = screener.get_status()
        terminal_status.update_funnel(screener.get_status_text())
        if analysis.get("selected") and analysis.get("selection_ready"):
            _trade_flow_inc("selected_quotes")
        now_mono = time_module.monotonic()
        selected_snapshot = tuple(funnel_status.get("selected_tickers", []))
        if funnel_status.get("ready") and selected_snapshot:
            _schedule_m1_history_warmup(selected_snapshot)
        if not funnel_status["ready"]:
            _last_funnel_ready = False
            if _last_funnel_log_at == 0.0 or now_mono - _last_funnel_log_at >= 30.0:
                logger.info(
                    "🎯 Воронка прогревается: котировки получены по %d/%d инструментам; пригодны для рейтинга %d; цель top-%d.",
                    funnel_status["observed_count"], funnel_status["universe_count"], funnel_status["eligible_count"], funnel_status["top_n"],
                )
                _last_funnel_log_at = now_mono
        elif selected_snapshot:
            first_ready = not _last_funnel_ready
            selection_changed = _last_funnel_log_key is None or selected_snapshot != _last_funnel_log_key
            cooldown_elapsed = _last_funnel_log_at == 0.0 or now_mono - _last_funnel_log_at >= 30.0
            if first_ready or (selection_changed and cooldown_elapsed):
                logger.info(
                    "🎯 ВОРОНКА ГОТОВА: %d → %d тикеров для Signal Engine: %s",
                    funnel_status["universe_count"], len(selected_snapshot), ", ".join(selected_snapshot),
                )
                _last_funnel_log_at = now_mono
                _last_funnel_log_key = selected_snapshot
            _last_funnel_ready = True

        logger.debug(
            "📥 [ВХОДЯЩИЙ ТИК] %s price=%s anomaly=%s selected=%s rank=%s score=%s",
            ticker, price, analysis["is_anomaly"], analysis.get("selected", False),
            analysis.get("metrics", {}).get("funnel_rank", 0),
            analysis.get("metrics", {}).get("funnel_score", 0.0),
        )

        # Candidate evaluation can start from either a selected HFT anomaly or
        # a fresh, confirmed closed-M1 pattern. The latter must not wait for an
        # unrelated anomaly that may arrive after the pattern has expired.
        metrics_payload = analysis.get(
            "metrics", supplied_metrics if isinstance(supplied_metrics, dict) else {}
        )
        if not isinstance(metrics_payload, dict):
            metrics_payload = {}
        anomaly_triggered = bool(analysis.get("is_anomaly"))
        pattern_trigger_direction = fresh_bar_pattern_direction(metrics_payload)
        pattern_triggered = pattern_trigger_direction in {"BUY", "SELL"}
        candidate_triggered = is_entry_candidate_trigger(
            metrics_payload,
            is_anomaly=anomaly_triggered,
            paper_mode=bool(getattr(execution_engine, "paper_mode", False)),
        )
        if candidate_triggered and analysis.get("selection_ready") and analysis.get("selected"):
            if anomaly_triggered:
                _trade_flow_inc("selected_anomalies")
            if pattern_triggered:
                _trade_flow_inc("m1_pattern_trigger_ticks")

            # Existing positions are monitored independently on every market event.
            # Do not spend another Signal Engine evaluation proposing a second entry in the same ticker.
            active_tickers = execution_engine.get_open_position_tickers()
            ticker_opening = ticker in getattr(execution_engine, "_opening_tickers", set())
            if ticker in active_tickers or ticker_opening:
                _trade_flow_inc("active_position_skipped")
            else:
                candidate_direction = infer_candidate_direction(metrics_payload)
                if candidate_direction is None:
                    _trade_flow_inc("direction_prefilter_skipped")
                    _log_prefilter_blocked(
                        ticker,
                        "Локальное направление не подтверждено: нет импульса цены либо VWAP показывает сильное встречное движение.",
                    )
                else:
                    direction_state = classify_direction_evidence(candidate_direction, metrics_payload)
                    metrics_payload["direction_evidence_state"] = direction_state
                    _trade_flow_inc("local_candidate_buy" if candidate_direction == "BUY" else "local_candidate_sell")
                    logger.debug(
                        "[DIRECTION GATE] %s side=%s state=%s price_change=%.5f%% vs_vwap=%.5f%%",
                        ticker, candidate_direction, direction_state,
                        float(metrics_payload.get("price_change_pct", 0.0) or 0.0),
                        float(metrics_payload.get("price_vs_vwap_pct", 0.0) or 0.0),
                    )
                    queue_flow_reason = _paper_queue_flow_conflict_reason(candidate_direction, metrics_payload)
                    evidence_ok, evidence_reason = validate_entry_evidence(
                        candidate_direction, metrics_payload,
                        paper_mode=bool(getattr(execution_engine, "paper_mode", False)),
                        # Cost calibration is an execution gate, not a reason to suppress a deterministic signal verdict.
                        require_complete_cost_model=False,
                        pre_signal_evaluation=True,
                        # Strategy score remains a strict post-signal gate; PRE-SIGNAL is analytical only.
                        require_strategy_quality=False,
                    )
                    if queue_flow_reason:
                        evidence_ok, evidence_reason = False, queue_flow_reason
                    # The shadow scorer must see the same point-in-time regime and
                    # full PRE-SIGNAL cost/target metrics as the subsequent entry gate.
                    shadow_result = _log_scalping_shadow(ticker, candidate_direction, metrics_payload)
                    shadow_candidate_id = shadow_result.get("candidate_id")
                    if not evidence_ok:
                        if _guard_reason_bucket(evidence_reason) == "quotes":
                            pending_payload = {
                                "ticker": ticker,
                                "candidate_created_monotonic": time_module.monotonic(),
                                "price": price,
                                "volume": volume,
                                "bid": bid,
                                "ask": ask,
                                "bid_size": bid_size,
                                "ask_size": ask_size,
                                "day_volume": day_volume,
                                "candidate_direction": candidate_direction,
                                "shadow_candidate_id": shadow_candidate_id,
                                "paper_session_generation": event_session_generation,
                                "metrics": {
                                    key: value
                                    for key, value in metrics_payload.items()
                                    if key not in {"selected_for_ai", "funnel_ready"}
                                },
                            }
                            _store_pending_bbo_candidate(ticker, pending_payload, received_monotonic)
                        else:
                            _mark_shadow_signal_not_evaluated(shadow_candidate_id, "SIGNAL_EVIDENCE_BLOCKED")
                            _trade_flow_inc("prefilter_blocked")
                            _trade_flow_guard_block(evidence_reason)
                            _log_prefilter_blocked(ticker, evidence_reason)
                    else:
                        atr_ready, atr_reason = validate_atr_readiness(metrics_payload)
                        if not atr_ready:
                            _mark_shadow_signal_not_evaluated(shadow_candidate_id, "ATR_NOT_READY")
                            # ATR is a hard pre-signal prerequisite. Re-evaluate on a
                            # later fresh tick instead of spending signal evaluation only to
                            # reject an APPROVE after the model has answered.
                            _trade_flow_inc("atr_unready_candidates")
                            _log_prefilter_blocked(ticker, atr_reason, interval_sec=60.0)
                        else:
                            preflight_atr_value = finite_float(metrics_payload.get("bar_atr")) or 0.0
                            preflight_atr_periods = nonnegative_int(metrics_payload.get("bar_atr_periods")) or 0
                            preflight_bbo_available = (finite_float(metrics_payload.get("spread_available")) or 0.0) >= 0.5
                            preflight_bid = (finite_float(metrics_payload.get("bid")) or 0.0) if preflight_bbo_available else 0.0
                            preflight_ask = (finite_float(metrics_payload.get("ask")) or 0.0) if preflight_bbo_available else 0.0
                            preflight_stop, preflight_target = execution_engine.calculate_atr_stop(
                                ticker,
                                price,
                                candidate_direction,
                                atr_value=preflight_atr_value,
                                atr_periods=preflight_atr_periods,
                                bid=preflight_bid,
                                ask=preflight_ask,
                            )
                            if preflight_stop <= 0.0 or preflight_target <= 0.0:
                                preflight_reason = (
                                    "ATR_STOP_UNAVAILABLE: не удалось построить положительные SL/TP "
                                    f"до Signal Engine (M1 periods={preflight_atr_periods})."
                                )
                                _mark_shadow_signal_not_evaluated(shadow_candidate_id, "ATR_STOP_UNAVAILABLE")
                                _trade_flow_inc("atr_stop_unavailable_prefilter")
                                _trade_flow_guard_block(preflight_reason)
                                _log_prefilter_blocked(ticker, preflight_reason, interval_sec=60.0)
                            else:
                                preflight_lots, preflight_size_reason = risk_manager.calculate_lot_size_with_reason(
                                    ticker, price, preflight_stop
                                )
                                if preflight_lots <= 0:
                                    if preflight_size_reason.startswith("LOT_SIZE_METADATA_MISSING"):
                                        shadow_reason_code = "LOT_SIZE_METADATA_UNAVAILABLE"
                                        _trade_flow_inc("finam_lot_metadata_prefiltered")
                                    elif preflight_size_reason.startswith("MIN_LOT_NOTIONAL_EXCEEDS_SINGLE_CAP"):
                                        shadow_reason_code = "MIN_LOT_NOTIONAL_UNTRADEABLE"
                                        _trade_flow_inc("min_lot_notional_prefiltered")
                                    elif preflight_size_reason.startswith("MIN_LOT_RISK_EXCEEDS_TRADE_RISK"):
                                        shadow_reason_code = "MIN_LOT_RISK_UNTRADEABLE"
                                        _trade_flow_inc("min_lot_risk_prefiltered")
                                    else:
                                        shadow_reason_code = "POSITION_SIZE_UNAVAILABLE"
                                    _mark_shadow_signal_not_evaluated(shadow_candidate_id, shadow_reason_code)
                                    _trade_flow_inc("position_size_prefiltered")
                                    _trade_flow_guard_block(preflight_size_reason)
                                    _log_prefilter_blocked(ticker, preflight_size_reason, interval_sec=120.0)
                                elif not _reserve_ai_ticker(ticker, candidate_direction, metrics_payload):
                                    _mark_shadow_signal_not_evaluated(shadow_candidate_id, "AI_DEDUPLICATED")
                                    _trade_flow_inc("candidate_deduplicated")
                                else:
                                    logger.debug(
                                        "[PRE-SIGNAL POSITION SIZE] %s %s lots=%d; %s",
                                        candidate_direction, ticker, preflight_lots, preflight_size_reason,
                                    )
                                    event_payload = {
                                        "ticker": ticker,
                                        "candidate_created_monotonic": time_module.monotonic(),
                                        "price": price,
                                        "volume": volume,
                                        "bid": bid,
                                        "ask": ask,
                                        "bid_size": bid_size,
                                        "ask_size": ask_size,
                                        "day_volume": day_volume,
                                        "candidate_direction": candidate_direction,
                                        "shadow_candidate_id": shadow_candidate_id,
                                        "paper_session_generation": event_session_generation,
                                        "metrics": {
                                            key: value
                                            for key, value in metrics_payload.items()
                                            if key not in {"selected_for_ai", "funnel_ready"}
                                        },
                                    }
                                    try:
                                        anomaly_queue.put_nowait(_make_priority_item(1, "MARKET_TICK", event_payload))
                                        _trade_flow_inc("anomalies_queued")
                                        _trade_flow_inc("prefilter_pass_buy" if candidate_direction == "BUY" else "prefilter_pass_sell")
                                        update_numpy_impulse_status(ticker)
                                    except asyncio.QueueFull:
                                        _mark_shadow_signal_not_evaluated(shadow_candidate_id, "AI_QUEUE_FULL")
                                        _release_ai_ticker(ticker)
                                        _trade_flow_inc("queue_dropped")
                                        logger.error("Очередь AI-сигналов заполнена; аномалия %s отброшена.", ticker)

        # Обновление позиции продолжается по всем 88 котировкам, а не только по top-N.
        execution_engine.schedule_paper_position_monitor(
            ticker,
            price,
            db_manager,
            event_source="LAST_TRADE",
            event_timestamp=event_timestamp,
        )

    except Exception as e:
        logger.error("💥 Ошибка в обработчике тиков: %s", e, exc_info=True)
# --------------------------------------------------------------
#  5️⃣  MARKET WORKER С ДЕТЕРМИНИРОВАННЫМ КОНТУРОМ СИГНАЛОВ
# --------------------------------------------------------------
class MarketWorker:
    def __init__(self, db: DBManager, broker_client):
        self.db = db
        self.broker = broker_client
        self.client_id = CLIENT_ID
        self._last_risk_block_verdict_at = 0.0

    async def _execute_and_publish(
        self,
        *,
        verdict_id: str,
        ticker: str,
        lots: int,
        side: str,
        price: float,
        ai_analysis: dict,
        session_generation: int,
        candidate_created_monotonic: object | None = None,
        shadow_candidate_id: str | None = None,
    ) -> None:
        """Serialize order execution with PAPER reset and reject stale/pre-reset signals."""
        async with _paper_session_lock:
            if (
                getattr(execution_engine, "_maintenance_active", False)
                or session_generation != _paper_session_generation
            ):
                logger.info("⏭️ Старый сигнал %s по %s отброшен: PAPER-сессия изменилась/на обслуживании.", verdict_id, ticker)
                return
            await self._execute_and_publish_locked(
                verdict_id=verdict_id, ticker=ticker, lots=lots, side=side,
                price=price, ai_analysis=ai_analysis,
                candidate_created_monotonic=candidate_created_monotonic,
                shadow_candidate_id=shadow_candidate_id,
            )

    async def _execute_and_publish_locked(
        self,
        *,
        verdict_id: str,
        ticker: str,
        lots: int,
        side: str,
        price: float,
        ai_analysis: dict,
        candidate_created_monotonic: object | None = None,
        shadow_candidate_id: str | None = None,
    ) -> None:
        """Execute only a fresh, risk-approved candidate and publish its final result."""
        try:
            # The pre-signal TTL check cannot protect against a slow signal evaluation.
            # Recheck the original market-evidence age immediately before execution.
            if _candidate_runtime.is_expired(
                candidate_created_monotonic,
                ttl_sec=_SIGNAL_CANDIDATE_TTL_SEC,
            ):
                try:
                    candidate_age_sec = max(
                        0.0,
                        time_module.monotonic() - float(candidate_created_monotonic),
                    )
                except (TypeError, ValueError, OverflowError):
                    candidate_age_sec = -1.0
                result = {
                    "status": "BLOCKED",
                    "message": (
                        "SIGNAL_EXPIRED: рыночные данные кандидата устарели во время Signal Engine/очереди; "
                        "вход отменён без исполнения."
                    ),
                }
                _trade_flow_inc("execution_stale_signal_blocked")
                logger.warning(
                    "[EXECUTION STALE SIGNAL BLOCK] %s %s: age=%.3fs ttl=%.3fs; "
                    "устаревший сигнал не передан исполнителю.",
                    side, ticker, candidate_age_sec, _SIGNAL_CANDIDATE_TTL_SEC,
                )
            # Re-read the complete risk state immediately before execution.
            # A candidate may have waited in an async task while another trade
            # closed and activated the session hard stop.
            elif not await risk_manager.is_trading_allowed(self.db, force_refresh=True):
                result = {
                    "status": "BLOCKED",
                    "message": (
                        "RISK_FINAL_GATE: RiskManager запретил исполнение после "
                        "повторной проверки; ранее одобренный сигнал отброшен."
                    ),
                }
                _trade_flow_inc("risk_final_gate_blocked")
                logger.warning(
                    "🛑 [RISK FINAL GATE] %s %s: отложенный сигнал %s заблокирован перед исполнением.",
                    side, ticker, verdict_id,
                )
            else:
                result = await execution_engine.execute_order(
                    ticker=ticker,
                    lots=lots,
                    side=side,
                    price=price,
                    client_id=self.client_id,
                    db=self.db,
                    ai_analysis=ai_analysis,
                )
            if not isinstance(result, dict):
                result = {"status": "FAILED", "message": "Исполнитель вернул некорректный ответ."}
        except Exception as exc:
            logger.error("Ошибка исполнения %s %s: %s", side, ticker, exc, exc_info=True)
            result = {"status": "FAILED", "message": str(exc)}

        raw_status = str(result.get("status", "FAILED")).upper()
        result_mode = str(result.get("mode") or ("PAPER" if getattr(execution_engine, "paper_mode", True) else "LIVE")).upper()
        execution_status = normalise_execution_status(raw_status, result_mode)
        result_message = str(result.get("message", ""))
        outcome_requested_lots = nonnegative_int(result.get("requested_lots"))
        if outcome_requested_lots is None or outcome_requested_lots <= 0:
            outcome_requested_lots = max(0, int(lots))
        outcome_filled_lots = nonnegative_int(result.get("lots"))
        if outcome_filled_lots is None:
            outcome_filled_lots = (
                outcome_requested_lots if execution_status in {"OPENED", "ACCEPTED"} else 0
            )
        logger.info(
            "[EXECUTION OUTCOME] %s %s: status=%s mode=%s requested_lots=%d filled_lots=%d message=%s",
            side, ticker, execution_status, result_mode, outcome_requested_lots, outcome_filled_lots,
            result_message.replace(chr(10), " ").replace(chr(13), " ")[:240] or "-",
        )
        if "BBO_ENTRY_BLOCK" in result_message:
            _trade_flow_inc("execution_bbo_blocked")
        if "SPREAD_ATR_ENTRY_BLOCK" in result_message:
            _trade_flow_inc("execution_spread_atr_blocked")
        if execution_status in {"OPENED", "ACCEPTED"}:
            # Count actual executor outcomes, not merely queued AI decisions.
            _trade_flow_inc("orders_scheduled")
            _trade_flow_inc("orders_opened_buy" if side == "BUY" else "orders_opened_sell")
        order_id = str(result.get("orderId") or result.get("order_id") or "")
        raw_actual_lots = result.get("lots")
        raw_actual_shares = result.get("shares")
        raw_actual_notional = result.get("notional_entry_rub")
        actual_lots = nonnegative_int(raw_actual_lots)
        actual_shares = nonnegative_int(raw_actual_shares)
        actual_notional = finite_float(raw_actual_notional)
        requested_lots_from_executor = nonnegative_int(result.get("requested_lots"))
        if execution_status in {"SKIPPED", "BLOCKED", "FAILED"}:
            if "Лимиты портфеля:" in result_message:
                _trade_flow_inc("portfolio_cap_blocked")
            elif "ENTRY_SESSION_BLOCK" in result_message:
                _trade_flow_inc("entry_session_blocked")
            elif "BBO_ENTRY_BLOCK" not in result_message and "SPREAD_ATR_ENTRY_BLOCK" not in result_message and "AI Decision is HOLD" not in result_message:
                _trade_flow_inc("execution_other_blocked")
        if (
            execution_status in {"OPENED", "ACCEPTED"}
            and requested_lots_from_executor is not None
            and actual_lots is not None
            and actual_lots < requested_lots_from_executor
        ):
            _trade_flow_inc("portfolio_size_reduced")
        if execution_status in {"OPENED", "ACCEPTED"} and raw_actual_lots is None:
            actual_lots = int(lots)
        if execution_status in {"OPENED", "ACCEPTED"}:
            logger.info(
                "📌 [EXECUTION RESULT] %s %s: requested=%s lots; actual=%s lots/%s shares; notional=%.2f ₽; status=%s",
                side, ticker, requested_lots_from_executor if requested_lots_from_executor is not None else lots,
                actual_lots if actual_lots is not None else lots,
                actual_shares if actual_shares is not None else 0,
                actual_notional if actual_notional is not None else 0.0, execution_status,
            )
        if (
            execution_status in {"OPENED", "ACCEPTED"}
            and raw_actual_shares is None
            and actual_lots is not None
        ):
            actual_shares = actual_lots * max(int(FINAM_TRADE_LOT_SIZES.get(ticker, 0) or 0), 0)
        if (
            execution_status in {"OPENED", "ACCEPTED"}
            and raw_actual_notional is None
            and actual_shares is not None
        ):
            actual_notional = round(actual_shares * price, 2)

        update = {
            "verdict_id": verdict_id,
            "ticker": ticker,
            "execution_status": execution_status,
            "execution_message": str(result.get("message") or (
                "PAPER-позиция зарегистрирована." if execution_status == "OPENED"
                else "Брокер принял заявку; факт исполнения должен быть подтверждён отдельно." if execution_status == "ACCEPTED"
                else "Заявка не открыта."
            )),
            "order_id": order_id or None,
            "executed_lots": actual_lots,
            "executed_shares": actual_shares,
            "actual_notional_rub": actual_notional,
            "execution_timestamp": datetime.now().astimezone().isoformat(timespec="milliseconds"),
        }

        # Synchronize one immutable execution outcome across the candidate,
        # retained verdict history and durable verdict archive.
        sync_result = await synchronize_signal_execution_update(
            candidate_id=shadow_candidate_id or None,
            verdict_id=verdict_id,
            update=update,
            verdict_history=last_signal_verdicts_cache,
            shadow_tracker=scalping_shadow_tracker,
            verdict_archive=signal_verdict_archive,
            shadow_archive=shadow_outcome_archive,
        )
        if not sync_result["consistent"]:
            logger.warning(
                "[SIGNAL EXECUTION SYNC PARTIAL] candidate_id=%s verdict_id=%s "
                "shadow=%s history=%s persisted=%s",
                shadow_candidate_id or "NONE",
                verdict_id,
                sync_result["shadow_updated"],
                sync_result["history_updated"],
                sync_result["persisted"],
            )

        try:
            positions = await _get_dashboard_open_positions()
            balance = await _refresh_dashboard_balance_snapshot(positions)
            update["active_positions"] = positions
            update["balance"] = balance
            await manager.broadcast(json.dumps({"type": "EXECUTION_UPDATE", **update}, ensure_ascii=False))
            await manager.broadcast(json.dumps({
                "type": "TABLES_UPDATE",
                "active_positions": positions,
                "closed_trades": getattr(execution_engine, "closed_trades", [])[-30:],
                "balance": balance,
            }, ensure_ascii=False))
        except Exception as broadcast_exc:
            logger.error("Не удалось отправить статус исполнения в веб-интерфейс: %s", broadcast_exc, exc_info=True)

        if execution_status in {"OPENED", "ACCEPTED"}:
            logger.info(
                "📡 [DASHBOARD EXECUTION] %s %s %s: %s лот(а), %s ₽, order=%s",
                side, ticker, execution_status, actual_lots, actual_notional, order_id or "N/A",
            )
        else:
            logger.warning(
                "📡 [DASHBOARD EXECUTION] %s %s: %s — %s",
                side, ticker, execution_status, update["execution_message"],
            )

    async def _publish_pre_signal_risk_block(self, event_payload: dict, session_generation: int) -> None:
        """Publish a local candidate rejected by RiskManager if its PAPER session is still current."""
        async with _paper_session_lock:
            if (
                getattr(execution_engine, "_maintenance_active", False)
                or session_generation != _paper_session_generation
            ):
                return
            await self._publish_pre_signal_risk_block_locked(event_payload)

    async def _publish_pre_signal_risk_block_locked(self, event_payload: dict) -> None:
        """Persist and broadcast the pre-signal risk block."""
        now_mono = time_module.monotonic()
        # RiskManager is a global gate. Avoid filling the verdict panel with one
        # identical card per ticker while the same global stop remains active.
        if now_mono - self._last_risk_block_verdict_at < 10.0:
            return
        self._last_risk_block_verdict_at = now_mono
        ticker = str(event_payload.get("ticker", "UNKNOWN")).strip().upper()
        price = event_payload.get("price", 0.0)
        metrics = event_payload.get("metrics", {})
        if not isinstance(metrics, dict):
            metrics = {}
        candidate = str(event_payload.get("candidate_direction", "HOLD")).upper()
        reason = "RiskManager остановил торговлю до оценки детерминированного сигнала; исполнитель не вызывался."
        tactic, critic = build_verdict_explanation("HOLD", candidate, metrics, reason)
        now_local = datetime.now().astimezone()
        verdict_id = uuid4().hex
        verdict = build_risk_block_signal_verdict(
            verdict_id=verdict_id,
            timestamp=now_local.strftime("%H:%M:%S"),
            timestamp_iso=now_local.isoformat(timespec="milliseconds"),
            ticker=ticker,
            price=price,
            candidate_direction=candidate,
            reason=reason,
            tactic_opinion=tactic,
            critic_opinion=critic,
        )
        append_signal_verdict(last_signal_verdicts_cache, verdict, max_size=MAX_CACHE_SIZE)
        persisted = await signal_verdict_archive.persist_verdict(verdict)
        if not persisted:
            logger.warning("Не удалось сохранить RiskManager-вердикт %s", ticker)
        try:
            payload = {"type": "MARKET_UPDATE", **verdict, "balance": dict(_dashboard_balance_snapshot)}
            await manager.broadcast(json.dumps(payload, ensure_ascii=False))
        except Exception as broadcast_exc:
            logger.error("Не удалось отправить RiskManager-вердикт в веб-интерфейс: %s", broadcast_exc)

    async def start_processing(self, *, worker_id: int = 1):
        global last_signal_verdicts_cache
        logger.info("🤖 Детерминированный Signal Engine Piluitus v35.2 запущен: worker=%d.", worker_id)

        while True:
            queue_item_acquired = False
            pending_ticker = ""
            try:
                queue_wait_sec = 0.0
                candidate_created_at = None
                priority, _sequence_id, _timestamp_id, event_type, event_payload = await anomaly_queue.get()
                queue_item_acquired = True
                if event_type == "MARKET_TICK" and isinstance(event_payload, dict):
                    pending_ticker = str(event_payload.get("ticker", "")).strip().upper()
                    if (
                        getattr(execution_engine, "_maintenance_active", False)
                        or event_payload.get("paper_session_generation") != _paper_session_generation
                    ):
                        continue
                    candidate_created_at = event_payload.get("candidate_created_monotonic")
                    if candidate_created_at is not None:
                        try:
                            queue_wait_sec = max(
                                0.0, time_module.monotonic() - float(candidate_created_at)
                            )
                        except (TypeError, ValueError, OverflowError):
                            queue_wait_sec = 0.0
                        logger.info(
                            "[SIGNAL QUEUE] worker=%d ticker=%s side=%s queue_wait_ms=%.1f "
                            "depth_after_dequeue=%d ttl_sec=%.1f",
                            worker_id, pending_ticker,
                            event_payload.get("candidate_direction", "NONE"),
                            queue_wait_sec * 1000.0, anomaly_queue.qsize(),
                            _SIGNAL_CANDIDATE_TTL_SEC,
                        )
                    if candidate_created_at is not None and _candidate_runtime.is_expired(
                        candidate_created_at, ttl_sec=_SIGNAL_CANDIDATE_TTL_SEC
                    ):
                        _trade_flow_inc("candidate_expired")
                        _mark_shadow_signal_not_evaluated(
                            event_payload.get("shadow_candidate_id"), "CANDIDATE_EXPIRED_QUEUE"
                        )
                        logger.info(
                            "[CANDIDATE TTL] %s side=%s expired in signal queue; "
                            "queue_wait_ms=%.1f ttl_sec=%.1f; signal evaluation skipped.",
                            pending_ticker,
                            event_payload.get("candidate_direction", "NONE"),
                            queue_wait_sec * 1000.0, _SIGNAL_CANDIDATE_TTL_SEC,
                        )
                        continue

                    cohort_admission = read_and_validate_queued_candidate_cohort(
                        pending_ticker, screener.get_status
                    )
                    if not cohort_admission["eligible"]:
                        admission_reason = str(cohort_admission["reason"])
                        _mark_shadow_signal_not_evaluated(
                            event_payload.get("shadow_candidate_id"), admission_reason
                        )
                        _trade_flow_inc("candidate_not_active_before_signal")
                        logger.info(
                            "[CANDIDATE COHORT] %s rejected before Signal Engine: "
                            "reason=%s active_count=%d; signal evaluation skipped.",
                            pending_ticker,
                            admission_reason,
                            int(cohort_admission.get("active_count", 0)),
                        )
                        continue

                if priority == 0:
                    async with _priority_command_lock:
                        logger.warning(f"🚨 [ПРИОРИТЕТНЫЙ ПЕРЕХВАТ] Выполнение экстренной команды: {event_type}")
                        if event_type == "CMD_CLOSE_ALL":
                            await execution_engine.close_all_positions(db=self.db)
                        elif event_type == "CMD_SET_RISK_LIMIT":
                            try:
                                risk_manager.daily_loss_limit = validate_daily_loss_limit(
                                    event_payload.get("value", Settings.DAILY_LOSS_LIMIT_PCT)
                                )
                            except ValueError as exc:
                                logger.error("[RISK LIMIT] Некорректное значение в очереди: %s", exc)
                    continue

                ticker   = event_payload.get("ticker") or event_payload.get("security_code") or "UNKNOWN"
                price    = event_payload.get("price") or 0.0
                metrics  = event_payload.get("metrics", {})
                if not isinstance(metrics, dict):
                    metrics = {}
                candidate_direction_for_diag = str(event_payload.get("candidate_direction") or "").upper()
                signal_input_context = build_signal_input_context(
                    metrics, candidate_direction_for_diag
                )
                signal_input_features = signal_input_context["features"]
                volume_spike = _parse_finite_float(metrics.get("volume_spike"))
                volume_5s = _parse_finite_float(metrics.get("trade_volume_5s"))
                volume_baseline_5s = _parse_finite_float(metrics.get("trade_volume_baseline_5s"))
                trade_count_60s = _parse_finite_float(metrics.get("trade_count_60s"))
                trade_data_ready = (_parse_finite_float(metrics.get("trade_data_ready")) or 0.0) >= 0.5
                volume_spike_text = f"{volume_spike:.2f}×" if volume_spike is not None else "Н/Д"
                if trade_data_ready and volume_5s is not None and volume_baseline_5s is not None:
                    baseline_buckets = int(_parse_finite_float(metrics.get("trade_baseline_bucket_count")) or 0)
                    trades_5s = int(_parse_finite_float(metrics.get("trade_count_5s")) or 0)
                    volume_text = (
                        f"Всплеск объёма: {volume_spike_text}; "
                        f"5с={volume_5s:.3f} ед. провайдера, медианная база={volume_baseline_5s:.3f}; "
                        f"сделок 5с={trades_5s}, сделок 60с={int(trade_count_60s or 0)}, "
                        f"активных 5с-интервалов базы={baseline_buckets}."
                    )
                else:
                    volume_text = f"Объём сделок: Н/Д — история потока не готова; spike={volume_spike_text}."

                trade_realized_volatility = _parse_finite_float(
                    metrics.get("trade_realized_volatility_60s_pct")
                )
                m1_atr_pct = _parse_finite_float(metrics.get("bar_atr_pct"))
                m1_atr_periods = _parse_finite_float(metrics.get("bar_atr_periods")) or 0.0
                if trade_data_ready and trade_realized_volatility is not None:
                    volatility_text = (
                        f"Реализованная волатильность по сделкам за 60с: "
                        f"{trade_realized_volatility:.5f}%."
                    )
                elif m1_atr_pct is not None and m1_atr_pct > 0.0 and m1_atr_periods >= 5.0:
                    volatility_text = f"M1 ATR ({int(m1_atr_periods)} закрытых баров): {m1_atr_pct:.5f}%."
                else:
                    volatility_text = "Волатильность: Н/Д — нет подтверждённой истории."

                _spawn_tracked_operation(
                    log_trading_event_to_file(
                        ticker=ticker,
                        price=price,
                        decision="В ОЧЕРЕДИ (ПРОВЕРКА РИСКОВ)",
                        confidence=0.0,
                        tactic=volume_text,
                        critic=volatility_text,
                        candidate_id=str(event_payload.get("shadow_candidate_id") or "") or None,
                    ),
                    name=f"trading-log-queue:{ticker}",
                )

                trading_allowed = await risk_manager.is_trading_allowed(self.db)
                if (
                    getattr(execution_engine, "_maintenance_active", False)
                    or event_payload.get("paper_session_generation") != _paper_session_generation
                ):
                    continue
                if not trading_allowed:
                    _trade_flow_inc("risk_blocked")
                    _spawn_tracked_operation(
                        log_trading_event_to_file(
                            ticker,
                            price,
                            "RISK_BLOCK",
                            0.0,
                            "Торговля заблокирована.",
                            "RiskManager запретил торговлю до оценки детерминированного сигнала.",
                            candidate_id=str(event_payload.get("shadow_candidate_id") or "") or None,
                        ),
                        name=f"trading-log-risk-block:{ticker}",
                    )
                    await self._publish_pre_signal_risk_block(
                        event_payload, int(event_payload.get("paper_session_generation", -1))
                    )
                    continue

                signal_started_at = time_module.monotonic()
                if (
                    event_type == "MARKET_TICK"
                    and candidate_created_at is not None
                    and _candidate_runtime.is_expired(candidate_created_at, ttl_sec=_SIGNAL_CANDIDATE_TTL_SEC)
                ):
                    _trade_flow_inc("candidate_expired")
                    _trade_flow_inc("candidate_expired_before_signal")
                    _mark_shadow_signal_not_evaluated(event_payload.get("shadow_candidate_id"), "CANDIDATE_EXPIRED")
                    logger.info("[CANDIDATE TTL] %s expired before deterministic signal evaluation.", ticker)
                    continue

                candidate_direction = str(event_payload.get("candidate_direction", "")).strip().upper()
                candidate_decision = candidate_direction if candidate_direction in {"BUY", "SELL"} else "HOLD"
                signal_runtime = build_signal_runtime_result(candidate_direction, metrics)
                signal_evaluation = signal_runtime["evaluation"]
                decision = signal_runtime["decision"]
                signal_reason_code = signal_runtime["reason_code"]
                signal_score = signal_runtime["score"]
                signal_block_reasons = signal_runtime["block_reasons"]
                model_decision = decision
                model_reason_code = signal_reason_code
                model_contract_violation = False
                confidence_valid = False
                confidence = 0.0
                candidate_confidence = None
                ai_analysis = signal_runtime["analysis"]
                signal_elapsed_ms = max(0.0, time_module.monotonic() - signal_started_at) * 1000.0
                candidate_total_age_ms = (
                    max(0.0, time_module.monotonic() - float(candidate_created_at)) * 1000.0
                    if candidate_created_at is not None else -1.0
                )
                logger.info(
                    "[SIGNAL ENGINE] worker=%d ticker=%s candidate=%s decision=%s status=%s score=%s reason=%s blocks=%s eval_ms=%.2f candidate_age_ms=%.1f",
                    worker_id, ticker, candidate_direction or "NONE", decision,
                    signal_evaluation.get("signal_status", "UNKNOWN"), signal_score,
                    signal_reason_code, ",".join(str(item) for item in signal_block_reasons) or "NONE",
                    signal_elapsed_ms, candidate_total_age_ms,
                )
                _trade_flow_inc("signal_evaluated")
                _trade_flow_inc("signal_eligible" if decision in {"BUY", "SELL"} else "signal_hold")
                signal_reason = (
                    "Детерминированная стратегия не подтвердила сигнал: "
                    + (", ".join(signal_block_reasons) or signal_reason_code)
                    if decision == "HOLD" and candidate_decision in {"BUY", "SELL"} else ""
                )
                candidate_evaluation = refresh_and_validate_signal_candidate(
                    ticker=ticker,
                    candidate_direction=candidate_direction,
                    evidence=metrics,
                    price=price,
                    signal_runtime=signal_runtime,
                    paper_mode=bool(getattr(execution_engine, "paper_mode", False)),
                    require_strategy_quality=_paper_strategy_quality_gate_enabled(),
                    queue_flow_conflict_reason=_paper_queue_flow_conflict_reason,
                    refresh_evidence=lambda current_ticker, current_evidence: (
                        refresh_post_signal_evidence(screener, current_ticker, current_evidence)
                    ),
                    classify_m1=classify_m1_evidence_state,
                    classify_direction=classify_direction_evidence,
                )
                evidence = candidate_evaluation["evidence"]
                post_signal_refresh = candidate_evaluation["post_signal_refresh"]
                price = candidate_evaluation["price"]
                signal_runtime = candidate_evaluation["signal_runtime"]
                signal_evaluation = signal_runtime["evaluation"]
                decision = signal_runtime["decision"]
                signal_reason_code = signal_runtime["reason_code"]
                signal_score = signal_runtime["score"]
                signal_block_reasons = signal_runtime["block_reasons"]
                model_decision = decision
                model_reason_code = signal_reason_code
                ai_analysis.update(signal_runtime["analysis"])
                entry_validation = candidate_evaluation["entry_validation"]
                valid_evidence = entry_validation["valid"]
                block_reason = entry_validation["reason"]
                signal_reason = candidate_evaluation["signal_reason"]
                if (
                    valid_evidence
                    and decision in {"BUY", "SELL"}
                    and bool(getattr(execution_engine, "paper_mode", False))
                ):
                    edge_gate_enabled = _paper_strategy_edge_calibration_gate_enabled()
                    evidence["entry_edge_calibration_gate_enabled"] = edge_gate_enabled
                    evidence["entry_edge_calibration_mode"] = (
                        "ENFORCED" if edge_gate_enabled else "SHADOW_ONLY"
                    )
                    if edge_gate_enabled:
                        edge_calibration = evaluate_strategy_edge_calibration(
                            paper_shadow_labels,
                            side=decision,
                            market_regime=str(evidence.get("market_regime") or ""),
                            strategy_variant=str(evidence.get("strategy_variant") or ""),
                        )
                        evidence["entry_edge_calibration_status"] = (
                            "PASS" if edge_calibration.get("eligible") else "BLOCKED"
                        )
                        evidence["entry_edge_calibration_cohort"] = edge_calibration.get("cohort_key")
                        evidence["entry_edge_calibration_reason"] = edge_calibration.get("reason")
                        if not edge_calibration.get("eligible"):
                            valid_evidence = False
                            block_reason = str(edge_calibration.get("message") or (
                                "PAPER-вход заблокирован: положительное net expectancy стратегии "
                                "не подтверждено на отдельной проверочной выборке."
                            ))
                            logger.warning(
                                "🧪 [STRATEGY EDGE CALIBRATION] %s %s blocked: cohort=%s reason=%s",
                                ticker, decision, edge_calibration.get("cohort_key") or "UNKNOWN",
                                edge_calibration.get("reason") or "NOT_QUALIFIED",
                            )
                        else:
                            logger.info(
                                "🧪 [STRATEGY EDGE CALIBRATION] %s %s PASS: cohort=%s",
                                ticker, decision, edge_calibration.get("cohort_key") or "UNKNOWN",
                            )
                    else:
                        evidence["entry_edge_calibration_status"] = "SHADOW_ONLY"
                        evidence["entry_edge_calibration_reason"] = "GATE_DISABLED_BY_DEFAULT"
                        logger.info(
                            "🧪 [STRATEGY EDGE CALIBRATION] %s %s SHADOW_ONLY: строгий PAPER-фильтр отключён; "
                            "результаты продолжают собираться в research report.",
                            ticker, decision,
                        )
                post_signal_features = build_signal_snapshot(evidence)
                post_signal_evidence_validation = (
                    "NOT_APPLICABLE"
                    if decision not in {"BUY", "SELL"}
                    else "PASS" if valid_evidence else "BLOCKED"
                )
                post_signal_evidence_reason = (
                    block_reason if block_reason
                    else "PASS" if decision in {"BUY", "SELL"}
                    else "NOT_APPLICABLE"
                )
                if decision in {"BUY", "SELL"} and not valid_evidence:
                    requested_decision = decision
                    signal_reason = block_reason or "Измеряемые условия входа не пройдены."
                    _trade_flow_inc("signal_evidence_blocked")
                    _trade_flow_guard_block(signal_reason)
                    logger.warning(
                        "🛑 [SIGNAL GUARD] Заблокирован кандидат %s по %s: %s",
                        requested_decision, ticker, signal_reason,
                    )
                    decision = "HOLD"
                    confidence = 0.0
                    ai_analysis["final_decision"] = decision
                    ai_analysis["confidence_score"] = 0.0

                execution_status = "NOT_REQUESTED"
                execution_message = "Новая позиция не запрашивалась."
                requested_lots = 0
                requested_notional = 0.0
                lot_multiplier = max(int(FINAM_TRADE_LOT_SIZES.get(ticker, 0) or 0), 0)
                verdict_id = uuid4().hex

                if decision in ("BUY", "SELL"):
                    logger.info("[SIGNAL APPROVED] %s -> %s (strategy_score=%s; diagnostic only)", ticker, decision, signal_score)
                    atr_value = finite_float(metrics.get("bar_atr")) or 0.0
                    atr_periods = nonnegative_int(metrics.get("bar_atr_periods")) or 0
                    entry_bbo_available = (finite_float(metrics.get("spread_available")) or 0.0) >= 0.5
                    entry_bid = (finite_float(metrics.get("bid")) or 0.0) if entry_bbo_available else 0.0
                    entry_ask = (finite_float(metrics.get("ask")) or 0.0) if entry_bbo_available else 0.0
                    entry_spread_pct = (finite_float(metrics.get("spread_pct")) or 0.0) if entry_bbo_available else 0.0
                    entry_bbo_age_sec = (finite_float(metrics.get("bbo_age_sec")) or 0.0) if entry_bbo_available else 0.0
                    stop_loss, take_profit = execution_engine.calculate_atr_stop(
                        ticker,
                        price,
                        decision,
                        atr_value=atr_value,
                        atr_periods=atr_periods,
                        bid=entry_bid,
                        ask=entry_ask,
                    )
                    if stop_loss <= 0.0 or take_profit <= 0.0:
                        try:
                            min_atr_periods = min(14, max(2, int(get_parameter("ATR_MIN_PERIODS", 5))))
                        except (TypeError, ValueError):
                            min_atr_periods = 5
                        execution_status = "BLOCKED"
                        execution_message = (
                            f"Недостаточно закрытых M1-диапазонов для ATR: {atr_periods}/{min_atr_periods}; "
                            "новая позиция не открыта."
                        )
                        _trade_flow_inc("atr_history_blocked")
                        ai_analysis["atr_entry_ready"] = False
                        logger.warning("Сигнал %s по %s заблокирован после проверки сигнала: %s", decision, ticker, execution_message)
                    else:
                        ai_analysis["atr_entry_ready"] = True
                        ai_analysis["stop_loss"] = stop_loss
                        ai_analysis["take_profit"] = take_profit
                        ai_analysis["atr_at_entry"] = atr_value
                        ai_analysis["atr_periods_at_entry"] = atr_periods
                        ai_analysis["atr_age_sec_at_entry"] = finite_float(metrics.get("bar_atr_age_sec")) if isinstance(metrics, dict) else None
                        ai_analysis["atr_multiplier"] = finite_float(str(get_parameter("ATR_MULTIPLIER", 1.5))) or 1.5
                        ai_analysis["entry_bid"] = entry_bid
                        ai_analysis["entry_ask"] = entry_ask
                        ai_analysis["entry_spread_pct"] = entry_spread_pct
                        ai_analysis["entry_bbo_age_sec"] = entry_bbo_age_sec
                        requested_lots, sizing_reason = risk_manager.calculate_lot_size_with_reason(
                            ticker, price, stop_loss
                        )
                        ai_analysis["position_size_reason"] = sizing_reason
                        if requested_lots <= 0:
                            _trade_flow_inc("zero_lot")
                            _trade_flow_inc("position_size_blocked")
                            execution_status = "BLOCKED"
                            execution_message = sizing_reason or "POSITION_SIZE_UNAVAILABLE: размер позиции не прошёл лимиты риска."
                            if lot_multiplier <= 0:
                                _trade_flow_inc("finam_lot_unavailable")
                            logger.warning(
                                "Сигнал %s по %s заблокирован при расчёте размера позиции: %s",
                                decision, ticker, execution_message,
                            )
                        else:
                            requested_notional = requested_lots * lot_multiplier * price
                            logger.info(
                                "🧮 [POSITION SIZE] %s %s: lots=%d shares=%d price=%.4f notional=%.2f ₽ planned_risk=%.2f ₽ ATR=%.6f (%d M1 ranges) stop=%.4f%%",
                                decision, ticker, requested_lots, requested_lots * lot_multiplier, price, requested_notional,
                                abs(price - stop_loss) * requested_lots * lot_multiplier,
                                atr_value, atr_periods, abs(price - stop_loss) / price * 100.0,
                            )
                            execution_status = "PENDING"
                            execution_message = "Заявка передана в контур исполнения; ожидается результат."

                # Do not expose free-form generated reasoning as evidence. User-facing text
                # is generated only from locally measured values and guard outcomes.
                if decision == "HOLD" and not signal_reason:
                    if candidate_decision in {"BUY", "SELL"}:
                        hold_reason_labels = {
                            "HOLD_WEAK_DIRECTION": "направленное подтверждение недостаточно",
                            "HOLD_M1_CONTRADICTION": "закрытый M1-паттерн противоречит кандидату",
                            "HOLD_STALE_BBO": "Bid/Ask устарели или не подтверждены",
                            "HOLD_WEAK_VOLUME": "всплеск объёма недостаточен",
                            "HOLD_WIDE_SPREAD": "спред слишком велик относительно допустимого диапазона",
                            "HOLD_INSUFFICIENT_SUPPORT": "совокупных подтверждений недостаточно",
                        }
                        hold_reason_text = hold_reason_labels.get(
                            signal_reason_code, "детерминированный сигнал не подтвердил вход"
                        )
                        signal_reason = (
                            f"Сигнал HOLD: {hold_reason_text} ({signal_reason_code}). "
                            "Локальный кандидат не изменён."
                        )
                    else:
                        signal_reason = "Нет направленного кандидата для входа."
                tactic_text, critic_text = build_verdict_explanation(
                    decision, candidate_decision, evidence, signal_reason
                )
                if (
                    decision in {"BUY", "SELL"}
                    and execution_status in {"BLOCKED", "SKIPPED", "FAILED"}
                ):
                    signal_reason = execution_message or "Исполнение не прошло заключительную проверку."
                    critic_text = signal_reason
                if block_reason:
                    local_evidence_diagnostic = block_reason
                elif candidate_direction not in {"BUY", "SELL"}:
                    local_evidence_diagnostic = "NO_DIRECTIONAL_CANDIDATE"
                elif decision == "HOLD":
                    local_evidence_diagnostic = f"SIGNAL_BLOCKED:{signal_reason_code}"
                else:
                    local_evidence_diagnostic = "DETERMINISTIC_SIGNAL_VALIDATED"
                logger.info(
                    "[SIGNAL DECISION] %s candidate=%s candidate_id=%s verdict_id=%s engine_decision=%s final=%s "
                    "signal_score=%s "
                    "legacy_contract_flag=%s signal_reason_code=%s legacy_reason_raw=%s "
                    "legacy_reason_validation=%s m1=%s direction_gate=%s legacy_prompt_chars=%s legacy_prompt_fingerprint=%s "
                    "reason=%s local_evidence=%s pre_signal_features=%s post_signal_features=%s "
                    "post_signal_evidence_validation=%s post_signal_evidence_reason=%s post_signal_refresh=%s",
                    ticker,
                    candidate_direction or "NONE",
                    str(event_payload.get("shadow_candidate_id") or "NONE"),
                    verdict_id,
                    model_decision,
                    decision,
                    f"{signal_score:.2f}" if isinstance(signal_score, (int, float)) else "unavailable",
                    model_contract_violation,
                    model_reason_code,
                    ai_analysis.get("model_reason_code_raw", "NOT_PROVIDED"),
                    ai_analysis.get("model_reason_validation", "UNKNOWN"),
                    ai_analysis.get("m1_evidence_state", "UNAVAILABLE"),
                    metrics.get("direction_evidence_state", "UNAVAILABLE"),
                    ai_analysis.get("prompt_chars", "N/A"),
                    ai_analysis.get("prompt_fingerprint", "N/A"),
                    signal_reason or ("APPROVED" if decision in {"BUY", "SELL"} else "SIGNAL_HOLD"),
                    local_evidence_diagnostic,
                    json.dumps(signal_input_features, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
                    json.dumps(post_signal_features, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
                    post_signal_evidence_validation,
                    post_signal_evidence_reason,
                    json.dumps(post_signal_refresh, ensure_ascii=False, sort_keys=True, separators=(",", ":")),
                )

                signal_status = (
                    "APPROVED" if decision in {"BUY", "SELL"}
                    else "BLOCKED" if candidate_decision in {"BUY", "SELL"}
                    else "NO_ENTRY"
                )
                now_local = datetime.now().astimezone()
                verdict_data = {
                    "verdict_id": verdict_id,
                    "shadow_candidate_id": event_payload.get("shadow_candidate_id"),
                    "timestamp": now_local.strftime("%H:%M:%S"),
                    "timestamp_iso": now_local.isoformat(timespec="milliseconds"),
                    "ticker": ticker,
                    "price": price,
                    "decision": decision,
                    "candidate_decision": candidate_decision,
                    "model_decision": model_decision,
                    # Deterministic signal score is diagnostic only; it is not confidence.
                    "confidence": round(candidate_confidence, 1) if candidate_confidence is not None else None,
                    "model_confidence": round(candidate_confidence, 1) if candidate_confidence is not None else None,
                    "final_confidence": round(confidence, 1) if confidence_valid else None,
                    "signal_status": signal_status,
                    "signal_engine_version": ai_analysis.get("signal_engine_version", "stock-signal-v1"),
                    "signal_decision": decision,
                    "signal_score": signal_score,
                    "signal_block_reasons": signal_block_reasons,
                    "signal_reason_code": signal_reason_code,
                    "signal_reason": signal_reason,
                    "execution_status": execution_status,
                    "execution_message": execution_message,
                    "requested_lots": requested_lots or None,
                    "requested_notional_rub": round(requested_notional, 2) if requested_notional else None,
                    "executed_lots": None,
                    "executed_shares": None,
                    "actual_notional_rub": None,
                    "order_id": None,
                    "tactic_opinion": tactic_text,
                    "critic_opinion": critic_text,
                    "local_evidence_reason": local_evidence_diagnostic,
                    **build_signal_verdict_diagnostics(
                        signal_input_features=signal_input_features,
                        pre_signal_features=signal_input_features,
                        post_signal_features=post_signal_features,
                        post_signal_evidence_validation=post_signal_evidence_validation,
                        post_signal_evidence_reason=post_signal_evidence_reason,
                        post_signal_refresh=post_signal_refresh,
                        candidate_direction=candidate_decision,
                        signal_decision=decision,
                        signal_reason_code=model_reason_code,
                        reason_code_raw=ai_analysis.get("model_reason_code_raw", "NOT_PROVIDED"),
                        reason_validation=ai_analysis.get("model_reason_validation", "UNKNOWN"),
                        m1_evidence_state=ai_analysis.get("m1_evidence_state", "UNAVAILABLE"),
                        legacy_prompt_chars=ai_analysis.get("prompt_chars"),
                        legacy_prompt_fingerprint=ai_analysis.get("prompt_fingerprint"),
                    ),
                }
                verdict_data = build_signal_verdict_contract(verdict_data)
                shadow_candidate_id = str(event_payload.get("shadow_candidate_id") or "")
                linked = link_signal_verdict_to_shadow(
                    verdict_data,
                    candidate_id=shadow_candidate_id or None,
                    shadow_tracker=scalping_shadow_tracker,
                )
                if shadow_candidate_id and not linked:
                    logger.warning(
                        "[STRATEGY SHADOW LINK MISS] candidate_id=%s verdict_id=%s ticker=%s",
                        shadow_candidate_id, verdict_id, ticker,
                    )

                ai_analysis["final_decision"] = decision
                ai_analysis["confidence_score"] = (confidence / 100.0) if confidence_valid else 0.0
                ai_analysis.update({
                    "shadow_candidate_id": shadow_candidate_id or None,
                    **build_legacy_signal_verdict_aliases(
                        verdict_id=verdict_id,
                        model_decision=model_decision,
                        final_decision=decision,
                        model_confidence_pct=candidate_confidence,
                        final_confidence_pct=(
                            round(confidence, 1) if confidence_valid else None
                        ),
                        signal_status=signal_status,
                        reason_code=model_reason_code,
                        local_guard=local_evidence_diagnostic,
                        shadow_linked=verdict_data.get("shadow_linked", False),
                    ),
                    "candidate_direction": candidate_decision,
                    "pre_signal_features": signal_input_features,
                    "post_signal_features": post_signal_features,
                    "post_signal_evidence_validation": post_signal_evidence_validation,
                    "post_signal_evidence_reason": post_signal_evidence_reason,
                    "post_signal_refresh": post_signal_refresh,
                    # Persist point-in-time regime labels with the trade. Missing
                    # source fields remain UNKNOWN rather than being inferred later.
                    "market_regime": metrics.get("market_regime", metrics.get("regime", "UNKNOWN")),
                    "volatility_regime": metrics.get("volatility_regime", "UNKNOWN"),
                    "liquidity_regime": metrics.get("liquidity_regime", "UNKNOWN"),
                    "directional_regime": metrics.get("directional_regime", "UNKNOWN"),
                })
                ai_analysis["tactic_opinion"] = tactic_text
                ai_analysis["critic_opinion"] = critic_text

                session_reason = (
                    execution_message
                    if execution_status in {"BLOCKED", "SKIPPED", "FAILED"} and execution_message
                    else signal_reason or local_evidence_diagnostic or model_reason_code
                )
                session_reason = " ".join(str(session_reason).replace("\r", " ").replace("\n", " ").split())[:180]
                _spawn_tracked_operation(
                    log_trading_event_to_file(
                        ticker=ticker,
                        price=price,
                        decision=(
                            f"СИГНАЛ СТРАТЕГИИ: {decision} (кандидат={candidate_decision}, "
                            f"исполнение={execution_status}; причина={session_reason}; "
                            f"signal_reason={signal_reason_code}; guard={local_evidence_diagnostic}; "
                            f"evaluation_ms={signal_elapsed_ms:.2f})"
                        ),
                        confidence=round(candidate_confidence, 1) if candidate_confidence is not None else 0.0,
                        tactic=tactic_text,
                        critic=critic_text,
                        candidate_id=shadow_candidate_id or None,
                        verdict_id=verdict_id,
                        model_confidence=candidate_confidence,
                        final_confidence=round(confidence, 1) if confidence_valid else None,
                    ),
                    name=f"trading-log-verdict:{ticker}:{verdict_id}",
                )

                async with _paper_session_lock:
                    if (
                        getattr(execution_engine, "_maintenance_active", False)
                        or event_payload.get("paper_session_generation") != _paper_session_generation
                    ):
                        continue
                    persistence_result = await persist_signal_verdict_lifecycle(
                        verdict_data,
                        history=last_signal_verdicts_cache,
                        max_size=MAX_CACHE_SIZE,
                        archive=signal_verdict_archive,
                    )
                    persisted = persistence_result["persisted"]
                    if not persisted:
                        logger.error(
                            "[SIGNAL VERDICT PERSIST ERROR] verdict_id=%s candidate_id=%s ticker=%s; "
                            "verdict remains only in memory.",
                            verdict_id,
                            str(event_payload.get("shadow_candidate_id") or "NONE"),
                            ticker,
                        )

                    current_balance = dict(_dashboard_balance_snapshot)
                    payload_for_ws = {
                        "type": "MARKET_UPDATE",
                        **verdict_data,
                        "balance": current_balance,
                    }

                    async def _safe_broadcast(payload: dict):
                        try:
                            json_str = json.dumps(payload, ensure_ascii=False)
                            await manager.broadcast(json_str)
                        except Exception as broadcast_err:
                            logger.error(f"Ошибка WebSocket бродкаста: {broadcast_err}")

                    await _safe_broadcast(payload_for_ws)

                    if execution_status == "PENDING":
                        _spawn_tracked_operation(
                            self._execute_and_publish(
                                verdict_id=verdict_id,
                                ticker=ticker,
                                lots=requested_lots,
                                side=decision,
                                price=price,
                                ai_analysis=dict(ai_analysis),
                                session_generation=int(event_payload.get("paper_session_generation", -1)),
                                candidate_created_monotonic=event_payload.get("candidate_created_monotonic"),
                                shadow_candidate_id=shadow_candidate_id or None,
                            ),
                            name=f"paper-execution:{ticker}:{verdict_id}",
                        )

            except Exception as outer_exc:
                logger.error("[MarketWorker] КРИТИЧЕСКИЙ СБОЙ КОНВЕЙЕРА: %r", outer_exc, exc_info=True)

            finally:
                # Подтверждаем только элемент, который worker действительно извлёк.
                # ACK выполняется ровно один раз на всех путях (включая continue).
                if queue_item_acquired:
                    anomaly_queue.task_done()
                if pending_ticker:
                    _release_ai_ticker(pending_ticker)
                await asyncio.sleep(0.001)
# --------------------------------------------------------------
#  6️⃣  ФОНОВЫЕ ЦИКЛЫ ОБНОВЛЕНИЯ И СИНХРОНИЗАЦИИ ТАБЛИЦ
# --------------------------------------------------------------
async def background_broker_init():
    """
    Поддерживает Finam market-data stream независимо от дня недели.
    Торговые интервалы каждого инструмента проверяются отдельно через Finam schedule API;
    это также позволяет получать данные в предусмотренные MOEX сессии выходного дня.
    """
    logger.info("🔌 Проверка брокерского соединения Finam; календарь сессий будет проверяться по каждому инструменту...")
    try:
        await broker.connect()
        if bool(getattr(execution_engine, "paper_mode", True)):
            logger.info(
                "🧪 [FINAM ACCOUNT] PAPER работает на внутреннем псевдосчёте; "
                "Finam используется только для авторизации и рыночных данных. Account discovery не требуется."
            )
        else:
            selected_account_id = await broker.discover_accounts()
            if selected_account_id:
                logger.info(
                    "🏦 [FINAM ACCOUNT] account_id успешно определён из текущей сессии; "
                    "source=%s; account_id=%s.",
                    getattr(broker, "account_id_source", "session"),
                    broker._mask_account_id(selected_account_id),
                )
            else:
                logger.error(
                    "⛔ [FINAM ACCOUNT] LIVE-счёт не определён; LIVE-входы заблокированы."
                )

        # Verify both the authenticated endpoint and the schedule parser before
        # the first candidate reaches the executor. SBER is used only as a probe;
        # every actual order is checked against its own instrument schedule.
        try:
            schedule_probe = await execution_engine._market_session_status("SBER")
            logger.info(
                "📅 [SESSION CALENDAR PROBE] SBER@MISX: known=%s, open=%s, entry_allowed=%s, "
                "reason=%s, next_session=%s; actual entries are checked per instrument.",
                schedule_probe.get("known"),
                schedule_probe.get("is_open"),
                schedule_probe.get("entry_allowed"),
                schedule_probe.get("reason"),
                schedule_probe.get("next_session_start", "-"),
            )
            if not schedule_probe.get("known"):
                logger.warning(
                    "⛔ [SESSION CALENDAR] расписание Finam не подтверждено; "
                    "новые входы останутся заблокированы до успешной проверки."
                )
        except Exception as schedule_probe_exc:
            logger.error(
                "❌ [SESSION CALENDAR PROBE] ошибка проверки расписания Finam: %s",
                type(schedule_probe_exc).__name__,
                exc_info=True,
            )

        bridge_runtime = MarketDataBridgeRuntime(maxsize=50000)

        async def _run_market_stream(queue: asyncio.Queue[Any]):
            await broker.start_market_data_stream(
                tickers=TICKERS_TO_TRADE,
                queue=queue,
                screener=screener,
            )

        logger.info("⏳ Задача Finam WebSocket запущена; ожидаем HANDSHAKE_SUCCESS.")
        await bridge_runtime.run(
            _run_market_stream,
            process_market_event,
            logger,
        )
    except Exception as exc:
        logger.error("❌ Ошибка инициализации API Finam: %s", exc, exc_info=True)

    while True:
        await asyncio.sleep(3600)

# --------------------------------------------------------------
#  6️⃣.5️⃣ ВСПОМОГАТЕЛЬНЫЕ ФОНОВЫЕ ИНИЦИАЛИЗАТОРЫ (Перемещены вверх для линтера)
# --------------------------------------------------------------
async def _finam_metadata_refresh_loop() -> None:
    """Refresh exchange lots for PAPER or account-specific lots for LIVE."""

    try:
        refresh_sec = max(300.0, float(str(get_parameter("FINAM_METADATA_REFRESH_SEC", 900))))
    except (TypeError, ValueError, OverflowError):
        refresh_sec = 900.0
    try:
        account_retry_sec = min(
            300.0,
            max(15.0, float(str(get_parameter("FINAM_ACCOUNT_DISCOVERY_RETRY_SEC", 60)))),
        )
    except (TypeError, ValueError, OverflowError):
        account_retry_sec = 60.0
    while True:
        # background_broker_init owns authentication. Do not send REST requests
        # until a JWT has been obtained successfully.
        if not str(getattr(broker, "jwt_token", "") or "").strip():
            await asyncio.sleep(1.0)
            continue
        paper_mode = bool(getattr(execution_engine, "paper_mode", True))
        account_id = str(getattr(broker, "account_id", "") or "").strip()
        if paper_mode:
            # PAPER sizing is authorized by Finam GetAssetParams.trade_lot_size;
            # GetAsset supplies price-step metadata. LOT_SIZES is a reference
            # universe only and never authorizes an order by itself.
            logger.info(
                "[FINAM METADATA WORKER] PAPER lots require confirmed "
                "GetAssetParams.trade_lot_size; GetAsset refreshes price-step metadata. "
                "No MOEX ISS fallback is used."
            )
        elif not account_id:
            discover = getattr(broker, "discover_accounts", None)
            if callable(discover):
                try:
                    account_id = str(
                        await discover() or getattr(broker, "account_id", "") or ""
                    ).strip()
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning(
                        "[FINAM METADATA WORKER] account discovery failed: %s",
                        type(exc).__name__,
                    )
        if not paper_mode and (not account_id or account_id.upper() == "UNKNOWN_ACCOUNT"):
            logger.warning(
                "⛔ [FINAM METADATA WORKER] LIVE account_id не получен; LIVE-входы остаются заблокированы."
            )
            await asyncio.sleep(account_retry_sec)
            continue
        try:
            await RiskManager.update_finam_lot_sizes(
                finam_broker_client=broker, paper_mode=paper_mode
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error(
                "❌ [FINAM METADATA WORKER] refresh failed: %s",
                type(exc).__name__, exc_info=True,
            )
        confirmed = sum(
            1 for ticker in TICKERS_TO_TRADE
            if int(FINAM_TRADE_LOT_SIZES.get(str(ticker).strip().upper(), 0) or 0) > 0
        )
        # Avoid repeating 88 requests every 180 seconds after persistent provider-side HTTP 400.
        retry_delay = refresh_sec
        if confirmed:
            logger.info(
                "📦 [FINAM METADATA WORKER] confirmed %s lots=%d/%d; next refresh in %.0fs.",
                "PAPER exchange" if paper_mode else "LIVE account",
                confirmed, len(TICKERS_TO_TRADE), refresh_sec,
            )
        await asyncio.sleep(retry_delay)


async def _paper_exit_watchdog_loop() -> None:
    """Periodically retry PAPER exits independently of market-event delivery."""
    if not bool(getattr(execution_engine, "paper_mode", True)):
        return

    try:
        interval_sec = float(
            str(get_parameter("PAPER_EXIT_WATCHDOG_INTERVAL_SEC", 1.0))
        )
    except (TypeError, ValueError, OverflowError):
        interval_sec = 1.0
    if not math.isfinite(interval_sec) or interval_sec <= 0.0:
        interval_sec = 1.0
    interval_sec = min(5.0, max(0.25, interval_sec))

    logger.info(
        "[PAPER EXIT WATCHDOG] active; interval=%.2fs; retries require a fresh executable BBO.",
        interval_sec,
    )
    while True:
        try:
            scheduled = execution_engine.monitor_open_paper_positions_once(db_manager)
            if scheduled:
                logger.debug(
                    "[PAPER EXIT WATCHDOG] fresh executable BBO rechecked for %d open position(s).",
                    scheduled,
                )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.error(
                "[PAPER EXIT WATCHDOG] retry cycle failed: %s",
                type(exc).__name__,
                exc_info=True,
            )
        await asyncio.sleep(interval_sec)


async def _start_tables_sync_loop():
    """Периодически обновляет позиции и фактическую оценку задействованного капитала."""
    logger.info("📊 Воркер синхронизации таблиц и капитала запущен.")
    while True:
        try:
            await asyncio.sleep(1.0)

            # PAPER position PnL is maintained in ExecutionLayer, while the
            # dashboard balance/equity fields are owned by RiskManager.
            # Refresh the risk snapshot here as well as on candidate checks:
            # quiet markets must not leave the displayed floating PnL stale.
            # is_trading_allowed has its own one-second cache and keeps all
            # existing loss/drawdown guards active; its bool is an entry decision,
            # not a reason to suppress dashboard synchronization.
            if bool(getattr(execution_engine, "paper_mode", False)):
                await risk_manager.is_trading_allowed(db_manager)

            active_positions = await _get_dashboard_open_positions()
            balance = await _refresh_dashboard_balance_snapshot(active_positions)
            raw_closed = getattr(execution_engine, "closed_trades", getattr(execution_engine, "_closed_trades", []))

            payload = {
                "type": "TABLES_UPDATE",
                "active_positions": active_positions,
                "closed_trades": raw_closed[-30:] if isinstance(raw_closed, list) else [],
                "balance": balance,
            }
            await manager.broadcast(json.dumps(payload, ensure_ascii=False))
        except Exception as e:
            logger.error("❌ Ошибка воркера синхронизации таблиц/капитала: %s", e, exc_info=True)
# --------------------------------------------------------------
#  7️⃣  FastAPI LIFESPAN
# --------------------------------------------------------------
@asynccontextmanager
async def lifespan(app: FastAPI):
    global bg_market_task, last_signal_verdicts_cache
    background_tasks: set[asyncio.Task] = set()
    paper_mode_enabled = bool(getattr(execution_engine, "paper_mode", True))
    paper_startup_integrity_failures: list[str] = []

    def _spawn_background(coro, *, name: str) -> asyncio.Task:
        task = asyncio.create_task(coro, name=name)
        background_tasks.add(task)
        task.add_done_callback(background_tasks.discard)
        return task

    async def _guardian_telemetry_loop() -> None:
        """Publish a passive PAPER snapshot for the separate local Guardian process."""
        configured_path = Path(
            str(get_parameter("GUARDIAN_TELEMETRY_PATH", "guardian_data/telemetry.json"))
        ).expanduser()
        telemetry_path = (
            configured_path if configured_path.is_absolute()
            else PROJECT_ROOT / configured_path
        )
        event_path = telemetry_path.with_name("events.jsonl")
        seen_signal_ids: set[str] = set()
        seen_trade_ids: set[str] = set()
        active_protection_signatures: dict[str, str] = {}
        last_balance_fingerprint: str | None = None
        last_error_log_at = 0.0
        while True:
            try:
                if not bool(getattr(execution_engine, "paper_mode", True)):
                    return
                positions = await _get_dashboard_open_positions()
                balance = await _refresh_dashboard_balance_snapshot(positions)
                with _trade_flow_lock:
                    trade_flow_window = dict(_trade_flow_counts)
                raw_closed = getattr(
                    execution_engine, "closed_trades",
                    getattr(execution_engine, "_closed_trades", []),
                )
                closed_trades = raw_closed if isinstance(raw_closed, list) else []
                queue = market_event_runtime.queue
                diagnostic_events: list[dict[str, Any]] = []
                new_signal_ids: list[str] = []
                new_trade_ids: list[str] = []
                pending_balance_fingerprint: str | None = None
                trading_status = build_trading_status_snapshot(
                    risk_manager=risk_manager, execution_engine=execution_engine,
                )
                risk_state = {
                    "loss_streak": getattr(risk_manager, "_loss_streak_count", None),
                    "daily_loss_limit": getattr(risk_manager, "daily_loss_limit", None),
                    "daily_pnl": getattr(risk_manager, "_guardian_daily_pnl_rub", None),
                    "current_drawdown_pct": getattr(risk_manager, "current_drawdown_pct", None),
                    "max_drawdown_pct": getattr(risk_manager, "max_drawdown_pct", None),
                }
                current_protection_signatures: dict[str, str] = {}
                for protection_event in build_guardian_protection_events(
                    risk_state, trading_status,
                ):
                    protection = str(protection_event.get("protection") or "unknown")
                    signature = json.dumps(
                        {
                            "protection": protection,
                            "threshold": protection_event.get("threshold"),
                            "runtime_block_reason": protection_event.get("runtime_block_reason"),
                        },
                        sort_keys=True, ensure_ascii=False, default=str,
                    )
                    current_protection_signatures[protection] = signature
                    if active_protection_signatures.get(protection) != signature:
                        diagnostic_events.append(protection_event)
                for verdict in list(last_signal_verdicts_cache)[-MAX_CACHE_SIZE:]:
                    if not isinstance(verdict, dict):
                        continue
                    verdict_id = verdict.get("verdict_id")
                    if not isinstance(verdict_id, str) or not verdict_id or verdict_id in seen_signal_ids:
                        continue
                    new_signal_ids.append(verdict_id)
                    diagnostic_events.append({
                        "event_type": "signal_verdict",
                        "occurred_at": verdict.get("timestamp_iso") or verdict.get("timestamp"),
                        "verdict_id": verdict_id,
                        "ticker": verdict.get("ticker"),
                        "decision": verdict.get("decision"),
                        "candidate_decision": verdict.get("candidate_decision"),
                        "signal_status": verdict.get("signal_status"),
                        "execution_status": verdict.get("execution_status"),
                        "signal_score": verdict.get("signal_score"),
                        "block_reasons": verdict.get("signal_block_reasons", []),
                        "reason_code": verdict.get("signal_reason_code"),
                    })
                for trade in closed_trades[-100:]:
                    if not isinstance(trade, dict):
                        continue
                    trade_id = str(trade.get("trade_id") or trade.get("id") or "")
                    if not trade_id or trade_id in seen_trade_ids:
                        continue
                    new_trade_ids.append(trade_id)
                    diagnostic_events.append({
                        "event_type": "closed_trade",
                        "trade_id": trade_id,
                        "ticker": trade.get("ticker"),
                        "side": trade.get("side") or trade.get("direction"),
                        "entry_timestamp": trade.get("entry_timestamp"),
                        "exit_timestamp": trade.get("exit_timestamp"),
                        "entry_price": trade.get("entry_price"),
                        "exit_price": trade.get("exit_price"),
                        "quantity": trade.get("quantity") or trade.get("qty"),
                        "gross_pnl": trade.get("gross_pnl"),
                        "net_pnl": trade.get("net_pnl") or trade.get("pnl"),
                        "commission": trade.get("commission") or trade.get("total_commission"),
                        "slippage": trade.get("slippage"),
                        "exit_reason": trade.get("exit_reason") or trade.get("close_reason"),
                    })
                balance_fingerprint = json.dumps(balance, sort_keys=True, ensure_ascii=False, default=str)
                if balance_fingerprint != last_balance_fingerprint:
                    diagnostic_events.append({
                        "event_type": "balance_snapshot",
                        "occurred_at": datetime.now().astimezone().isoformat(),
                        "balance": balance,
                    })
                    pending_balance_fingerprint = balance_fingerprint
                if diagnostic_events:
                    await asyncio.to_thread(append_guardian_events, event_path, diagnostic_events)
                    seen_signal_ids.update(new_signal_ids)
                    seen_trade_ids.update(new_trade_ids)
                    # Only records still present in the bounded runtime histories
                    # can be encountered again; prune dedupe state to prevent session growth.
                    retained_signal_ids = {
                        item.get("verdict_id")
                        for item in last_signal_verdicts_cache[-MAX_CACHE_SIZE:]
                        if isinstance(item, dict) and isinstance(item.get("verdict_id"), str)
                    }
                    retained_trade_ids = {
                        str(item.get("trade_id") or item.get("id"))
                        for item in closed_trades[-100:]
                        if isinstance(item, dict) and (item.get("trade_id") or item.get("id"))
                    }
                    seen_signal_ids.intersection_update(retained_signal_ids)
                    seen_trade_ids.intersection_update(retained_trade_ids)
                    if pending_balance_fingerprint is not None:
                        last_balance_fingerprint = pending_balance_fingerprint
                    active_protection_signatures = current_protection_signatures
                else:
                    active_protection_signatures = current_protection_signatures
                snapshot = build_guardian_snapshot(
                    pid=os.getpid(),
                    mode="PAPER",
                    session_id=getattr(execution_engine, "session_id", None),
                    session_started_at=getattr(execution_engine, "session_started_at", None),
                    trading_status=trading_status,
                    broker=broker,
                    screener=screener,
                    risk_manager=risk_manager,
                    maintenance_active=bool(
                        getattr(execution_engine, "_maintenance_active", False)
                    ),
                    run_id=RUN_ID,
                    log_paths=RUN_LOG_PATHS,
                    queue_depth=queue.qsize(),
                    queue_capacity=getattr(queue, "maxsize", None),
                    trade_flow_window=trade_flow_window,
                    active_positions=positions,
                    closed_trades=closed_trades[-30:],
                    balance=balance,
                    monotonic_now=time_module.monotonic(),
                )
                snapshot["diagnostics"] = {"events_path": str(event_path)}
                await asyncio.to_thread(
                    write_guardian_snapshot, telemetry_path, snapshot
                )
            except asyncio.CancelledError:
                raise
            except Exception as telemetry_exc:
                now = time_module.monotonic()
                if now - last_error_log_at >= 30.0:
                    logger.warning(
                        "[GUARDIAN TELEMETRY] snapshot export failed: %s",
                        type(telemetry_exc).__name__,
                        exc_info=True,
                    )
                    last_error_log_at = now
            await asyncio.sleep(2.0)
    gross_exposure_pct = execution_engine.max_gross_exposure_pct * 100.0
    single_position_pct = execution_engine.max_single_position_pct * 100.0
    logger.info(
        "🚀 Запуск PILUITUS v35.2 | депозит=%.2f ₽ | общий лимит активов=%.1f%% (%.2f ₽), "
        "одна позиция=%.1f%% (%.2f ₽).",
        DEPOSIT, gross_exposure_pct, DEPOSIT * gross_exposure_pct / 100.0,
        single_position_pct, DEPOSIT * single_position_pct / 100.0,
    )
    logger.info(
        "[ENTRY COST POLICY] commission=%s%%/side slippage=%s bps/side "
        "execution_cost_ATR_limit=%s pre_signal_analytical_cost_ATR_limit=%s "
        "execution_spread_ATR_limit=%s pre_signal_analytical_spread_ATR_limit=%s "
        "pre_signal_analysis_volume_min=%s known_trades_min=%s opposing_flow_veto=%s "
        "strategy_gate=POST_SIGNAL; pre-signal limits qualify candidates and never authorize execution.",
        str(get_parameter("PAPER_COMMISSION_PCT", 0.0354)),
        str(get_parameter("PAPER_SLIPPAGE_BPS", 0.0)),
        str(get_parameter("MAX_ENTRY_COST_TO_ATR_RATIO", 0.50)),
        str(get_parameter("PRE_SIGNAL_ANALYSIS_MAX_COST_TO_ATR_RATIO", 1.25)),
        str(get_parameter("MAX_SPREAD_TO_ATR_RATIO", 0.50)),
        str(get_parameter("PRE_SIGNAL_ANALYSIS_MAX_SPREAD_TO_ATR_RATIO", 1.0)),
        str(get_parameter("PRE_SIGNAL_ANALYSIS_MIN_VOLUME_SPIKE", 0.50)),
        str(get_parameter("PRE_SIGNAL_MIN_KNOWN_TRADES_30S", 5)),
        str(get_parameter("PRE_SIGNAL_MAX_OPPOSING_FLOW_IMBALANCE", 0.15)),
    )

    try:
        await db_manager.connect()
        if getattr(execution_engine, "paper_mode", True):
            # Every process start is a new PAPER measurement session. Remove only
            # PAPER execution/risk journals; DBManager refuses to proceed if LIVE
            # records are present in the shared store.
            try:
                reset_result = await db_manager.clear_paper_session()
                # Unresolved OPEN positions are archived by the reset, not discarded.
                # Restore only complete, directionally valid PAPER journals before the
                # execution layer reconciles them into its position monitor.
                restore_result = await db_manager.restore_archived_paper_positions()
                logger.warning(
                    "[PAPER POSITION RESTORE] restored_open=%d review_required=%d "
                    "malformed_archives=%d scanned=%d",
                    int(restore_result.get("restored_open_positions", 0) or 0),
                    int(restore_result.get("positions_requiring_review", 0) or 0),
                    int(restore_result.get("malformed_archives", 0) or 0),
                    int(restore_result.get("archive_keys_scanned", 0) or 0),
                )
                review_required = int(restore_result.get("positions_requiring_review", 0) or 0)
                malformed_archives = int(restore_result.get("malformed_archives", 0) or 0)
                if review_required:
                    paper_startup_integrity_failures.append(
                        f"Архив содержит {review_required} PAPER-позиций, требующих ручной проверки."
                    )
                if malformed_archives:
                    paper_startup_integrity_failures.append(
                        f"Архив содержит {malformed_archives} повреждённых или неидентифицируемых записей."
                    )
                if int(restore_result.get("malformed_archives", 0) or 0) > 0:
                    execution_engine._maintenance_active = True
                    execution_engine._maintenance_reason = (
                        "Архив содержит повреждённые или неидентифицируемые PAPER-позиции. "
                        "Новые входы заблокированы до ручной сверки журнала."
                    )
                    logger.critical(
                        "[PAPER POSITION RESTORE] malformed archives detected; "
                        "maintenance lock enabled; unresolved_ids=%s",
                        restore_result.get("unresolved_position_ids", []),
                    )
                session_started_at = datetime.now().astimezone()
                execution_engine.session_started_at = session_started_at
                execution_engine.session_id = session_started_at.strftime("%Y%m%d-%H%M%S-%f")
                paper_performance_tracker.clear()
                scalping_shadow_tracker.clear()
                paper_shadow_labels.clear()
                risk_manager._balance_initialized = False
                risk_manager.block_trading = False
                risk_manager._blocked_date = None
                risk_manager.total_session_pnl = 0.0
                risk_manager.realized_pnl = 0.0
                risk_manager.open_pnl = 0.0
                risk_manager.current_equity = DEPOSIT
                risk_manager.free_margin = DEPOSIT
                risk_manager.high_water_mark = DEPOSIT
                risk_manager.current_drawdown_pct = 0.0
                risk_manager._drawdown_warning_active = False
                risk_manager._loss_streak_count = 0
                risk_manager._loss_pause_signature = None
                risk_manager._cached_trading_allowed = None
                risk_manager._last_risk_snapshot_monotonic = 0.0
                logger.warning(
                    "🧹 [PAPER SESSION START] previous PAPER execution/risk data cleared; "
                    "fresh session_id=%s; storage=%s",
                    getattr(execution_engine, "session_id", "unknown"),
                    reset_result,
                )
            except Exception as paper_reset_exc:
                paper_startup_integrity_failures.append(
                    f"Не удалось безопасно сбросить/восстановить PAPER-сессию: {type(paper_reset_exc).__name__}."
                )
                execution_engine._maintenance_active = True
                execution_engine._maintenance_reason = (
                    "Автоматическая очистка предыдущей PAPER-сессии не завершилась. "
                    "Новые входы заблокированы до устранения причины."
                )
                logger.critical(
                    "⛔ [PAPER SESSION START] reset failed; trading remains paused to avoid "
                    "mixing old and new session statistics.",
                    exc_info=True,
                )
        paper_bbo_replay_recorder.start(db_manager)
        logger.info(
            "[PAPER BBO REPLAY] recorder started; selected Top-N + open positions, "
            "queue_limit=%d batch_size=%d storage_limit=%d",
            paper_bbo_replay_recorder.queue_limit,
            paper_bbo_replay_recorder.batch_size,
            paper_bbo_replay_recorder.storage_limit,
        )
        if not getattr(execution_engine, "paper_mode", True):
            await _restore_paper_performance()
        maintenance_state = await db_manager.get_json("piluitus:paper:maintenance")
        if isinstance(maintenance_state, dict) and bool(maintenance_state.get("active")):
            execution_engine._maintenance_active = True
            execution_engine._maintenance_reason = str(maintenance_state.get("reason") or "PAPER-сессия приостановлена для обслуживания.")
            paper_startup_integrity_failures.append(
                execution_engine._maintenance_reason or "Восстановлена ранее установленная блокировка PAPER."
            )
            logger.warning("⏸️ Восстановлена сохранённая пауза PAPER-сессии. Нажмите «Возобновить PAPER» на странице обслуживания.")
    except Exception as exc:
        if paper_mode_enabled:
            paper_startup_integrity_failures.append(
                f"Критическая ошибка инициализации PAPER-хранилища: {type(exc).__name__}."
            )
        logger.critical(f"❌ Критическая ошибка старта БД в Lifespan: {exc}")

    # Prime the risk gate before market candidates arrive. The dashboard reads
    # _cached_trading_allowed; without this preflight it can remain CHECKING forever
    # when pre-signal filters reject every candidate before the normal risk gate.
    risk_preflight_started = time_module.monotonic()
    logger.info("[INITIAL RISK PREFLIGHT] Проверяем риск-ограничения независимо от торговых сигналов.")
    try:
        initial_risk_allowed = await risk_manager.is_trading_allowed(
            db_manager, force_refresh=True
        )
        logger.info(
            "[INITIAL RISK PREFLIGHT] completed allowed=%s reason=%s duration=%.3fs.",
            bool(initial_risk_allowed),
            getattr(risk_manager, "_trading_block_reason", None) or "NONE",
            max(0.0, time_module.monotonic() - risk_preflight_started),
        )
    except asyncio.CancelledError:
        raise
    except Exception as risk_preflight_exc:
        # Keep the dashboard explicit and fail closed, but do not permanently
        # latch block_trading here: the next normal risk evaluation may recover.
        risk_manager._cached_trading_allowed = False
        risk_manager._trading_block_reason = "RISK_CHECK_ERROR"
        risk_manager._loss_streak_pause_until = None
        risk_manager._last_risk_snapshot_monotonic = time_module.monotonic()
        logger.critical(
            "[INITIAL RISK PREFLIGHT] failed; new entries remain blocked: %s",
            type(risk_preflight_exc).__name__,
            exc_info=True,
        )

    try:
        # Normal PAPER startup archives prior-session positions during reset.
        # This is a defensive fail-closed check for residual records if reset was
        # interrupted or a nonstandard PAPER record escaped the reset inventory.
        quarantined = await execution_engine.quarantine_unreconciled_paper_positions(db_manager)
        if quarantined:
            paper_startup_integrity_failures.append(
                f"Полный PAPER-журнал содержит {quarantined} позиций, переведённых в карантин."
            )
            logger.warning("В старом PAPER-журнале найдено позиций для ручной проверки: %d", quarantined)
    except Exception as stale_paper_err:
        paper_startup_integrity_failures.append(
            f"Не удалось выполнить полную сверку PAPER-журнала: {type(stale_paper_err).__name__}."
        )
        logger.error("Не удалось проверить старые PAPER-позиции: %s", stale_paper_err, exc_info=True)

    try:
        recovery = await restore_signal_shadow_lifecycle(
            verdict_archive=signal_verdict_archive,
            shadow_archive=shadow_outcome_archive,
            verdict_history=last_signal_verdicts_cache,
            mode="PAPER" if getattr(execution_engine, "paper_mode", True) else "LIVE",
            active_session=str(getattr(execution_engine, "session_id", "unknown")),
        )
        shadow_stats = recovery["shadow_restore"]
        verdict_stats = recovery["verdict_restore"]
        shadow_reconcile = recovery["reconciliation"]
        logger.info(
            "[SIGNAL/SHADOW STARTUP RESTORE] shadow_loaded=%d shadow_restored=%d "
            "pending_discarded=%d verdicts=%d execution_updates=%d malformed=%d",
            shadow_stats["loaded"], shadow_stats["restored"],
            shadow_stats["pending_discarded"], verdict_stats["verdicts"],
            verdict_stats["execution_updates"], verdict_stats["malformed"],
        )
        logger.info(
            "[SHADOW EXECUTION RECONCILIATION] scanned=%d reconciled=%d missing=%d invalid=%d",
            shadow_reconcile["scanned"], shadow_reconcile["reconciled"],
            shadow_reconcile["missing"], shadow_reconcile["invalid"],
        )
    except Exception as verdict_restore_err:
        logger.error(
            "⚠️ Не удалось восстановить согласованное состояние Signal/Shadow: %s",
            verdict_restore_err, exc_info=True,
        )

    if paper_mode_enabled:
        startup_gate = apply_paper_startup_integrity_gate(
            execution_engine, paper_startup_integrity_failures
        )
        if not startup_gate["ready"]:
            logger.critical(
                "[PAPER STARTUP INTEGRITY GATE] BLOCKED; new entries disabled; reasons=%s",
                startup_gate["reasons"],
            )
        else:
            logger.info("[PAPER STARTUP INTEGRITY GATE] READY; journal and session checks passed.")

    worker_count = effective_market_worker_count(
        str(get_parameter("MARKET_WORKERS", 3))
    )
    logger.info(
        "[MARKET WORKER POOL] workers=%d queue_maxsize=%d; "
        "deterministic signal evaluation and serialized PAPER execution active.",
        worker_count, anomaly_queue.maxsize,
    )

    worker = MarketWorker(db=db_manager, broker_client=broker)

    async def _run_worker_safely(worker_id: int):
        try:
            await worker.start_processing(worker_id=worker_id)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            logger.critical(
                "❌ КРИТИЧЕСКОЕ ПАДЕНИЕ MarketWorker #%d В ЦИКЛЕ ТОРГОВЛИ: %s",
                worker_id, e, exc_info=True,
            )

    for worker_id in range(1, worker_count + 1):
        _spawn_background(
            _run_worker_safely(worker_id),
            name=f"market-worker-{worker_id}",
        )
    _spawn_background(_finam_metadata_refresh_loop(), name="finam-metadata-refresh")
    _spawn_background(_start_tables_sync_loop(), name="tables-sync")
    if bool(getattr(execution_engine, "paper_mode", True)):
        _spawn_background(_paper_exit_watchdog_loop(), name="paper-exit-watchdog")

    tg_bot.global_broker_ref = broker
    tg_bot.global_execution_engine_ref = execution_engine

    if tg_bot.bot and tg_bot.dp:
        logger.info("🤖 Подключаем Telegram‑бот к API...")
        bot: Bot = cast(Bot, tg_bot.bot)          
        dp = tg_bot.dp                             

        from interface.telegram_runtime import run_polling_with_retry

        async def _start_bot_safely() -> None:
            await run_polling_with_retry(
                lambda: dp.start_polling(bot, skip_updates=True),
                logger=logger,
            )

        _spawn_background(_start_bot_safely(), name="telegram-polling")
        logger.info(
            "🤖 Telegram polling запланирован; доступность API проверяется в фоновой задаче."
        )
    else:
        logger.warning("⚠️ Токен Telegram не найден – режим управления отключён.")

    bg_market_task = _spawn_background(background_broker_init(), name="broker-init-and-streams")
    if paper_mode_enabled:
        _spawn_background(_guardian_telemetry_loop(), name="guardian-telemetry-export")

    try:
        yield
    finally:
        logger.info("🛑 Начинаем штатную остановку фоновых задач PILUITUS...")
        for task in tuple(background_tasks):
            if not task.done():
                task.cancel()
        if background_tasks:
            results = await asyncio.gather(*tuple(background_tasks), return_exceptions=True)
            for result in results:
                if isinstance(result, BaseException) and not isinstance(result, asyncio.CancelledError):
                    logger.warning("Ошибка при завершении фоновой задачи: %r", result)

        # Producers are stopped; finish all retained verdict writes and order publications
        # before closing the replay writer or the event loop.
        try:
            await _drain_tracked_operations()
        except Exception as operation_drain_err:
            logger.error(
                "[BACKGROUND OPERATIONS] shutdown drain failed: %s",
                operation_drain_err,
                exc_info=True,
            )

        # Stop producers first (broker/market workers), then drain the replay writer.
        try:
            await paper_bbo_replay_recorder.close()
            logger.info("[PAPER BBO REPLAY] shutdown drain: %s", paper_bbo_replay_recorder.status())
        except Exception as replay_close_err:
            logger.error("[PAPER BBO REPLAY] shutdown drain failed: %s", replay_close_err, exc_info=True)

        _trade_flow_maybe_log(force=True)
        logger.info("🛑 Фоновые задачи остановлены; торговый контур остановлен.")


app = FastAPI(title="PILUITUS v35.2 — Deterministic Stock Trading Core", lifespan=lifespan)
guardian_supervisor = GuardianSupervisor(PROJECT_ROOT)
uvicorn_server: Any = None

# 🔥 HTTP-ЭНДПОИНТ ДЛЯ ПЕРЕХВАТА ИНТЕРАКТИВНЫХ КОМАНД С ВЫСШИМ ПРИОРИТЕТОМ (Priority 0)
@app.post("/api/v1/control/close_all")
async def http_emergency_close_all():
    """Экстренное принудительное закрытие всех открытых позиций фронтендом с обходом HFT-очереди."""
    await anomaly_queue.put(_make_priority_item(0, "CMD_CLOSE_ALL", {}))
    return {"status": "queued", "priority": "high_emergency"}

@app.post("/api/v1/control/risk_limit")
async def http_update_risk_limit(payload: dict = Body(...)):
    """Динамическое изменение лимитов просадки робота с высшим приоритетом обработки."""
    try:
        new_limit = validate_daily_loss_limit(payload.get("value", Settings.DAILY_LOSS_LIMIT_PCT))
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    await anomaly_queue.put(_make_priority_item(0, "CMD_SET_RISK_LIMIT", {"value": new_limit}))
    return {"status": "queued", "priority": "high_emergency", "new_target_limit": new_limit}

# --------------------------------------------------------------
#  8️⃣  FastAPI ROUTING & WEBSOCKET ENDPOINT
# --------------------------------------------------------------
BASE_DIR = PROJECT_ROOT
TEMPLATE_DIR = BASE_DIR / "interface" / "templates"
templates = Jinja2Templates(directory=str(TEMPLATE_DIR))
PAPER_CLEAR_CONFIRMATION = "ОЧИСТИТЬ PAPER-СЕССИЮ"


def _require_paper_mode() -> None:
    if not getattr(execution_engine, "paper_mode", True):
        raise HTTPException(status_code=403, detail="Операция доступна только в PAPER_TRADING=True.")


def _paper_trade_rows(snapshot: dict) -> list[dict]:
    rows = snapshot.get("paper_trades", [])
    return [dict(row) for row in rows if isinstance(row, dict)] if isinstance(rows, list) else []


async def _broadcast_paper_tables() -> None:
    positions = await _get_dashboard_open_positions()
    balance = await _refresh_dashboard_balance_snapshot(positions)
    raw_closed = getattr(execution_engine, "closed_trades", [])
    await manager.broadcast(json.dumps({
        "type": "TABLES_UPDATE",
        "active_positions": positions,
        "closed_trades": raw_closed[-30:] if isinstance(raw_closed, list) else [],
        "balance": balance,
    }, ensure_ascii=False))


@app.get("/maintenance", response_class=HTMLResponse)
async def read_maintenance_page():
    page_path = TEMPLATE_DIR / "maintenance.html"
    if not page_path.is_file():
        return HTMLResponse("<h1>maintenance.html не найден</h1>", status_code=404)
    return FileResponse(page_path)


@app.get("/api/v1/guardian/dashboard")
async def get_guardian_dashboard():
    """Expose a bounded, read-only view of the separate Guardian telemetry."""
    configured_path = Path(
        str(get_parameter("GUARDIAN_TELEMETRY_PATH", "guardian_data/telemetry.json"))
    ).expanduser()
    telemetry_path = (
        configured_path if configured_path.is_absolute()
        else PROJECT_ROOT / configured_path
    )
    result = read_guardian_dashboard(telemetry_path)
    result["supervisor"] = guardian_supervisor.status()
    return result


def _require_same_origin_control(request: Request) -> None:
    """Reject cross-origin browser requests to local process-control endpoints."""
    origin = request.headers.get("origin")
    expected = f"{request.url.scheme}://{request.url.netloc}"
    if not origin or origin.rstrip("/") != expected.rstrip("/"):
        raise HTTPException(status_code=403, detail="Guardian control requires a same-origin browser request.")


@app.post("/api/v1/guardian/start")
async def start_guardian(request: Request):
    _require_same_origin_control(request)
    try:
        return guardian_supervisor.start("guardian.toml")
    except (OSError, ValueError, RuntimeError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@app.post("/api/v1/guardian/stop")
async def stop_guardian(request: Request):
    _require_same_origin_control(request)
    try:
        return guardian_supervisor.stop()
    except (OSError, subprocess.SubprocessError) as exc:
        raise HTTPException(status_code=500, detail=f"Guardian stop failed: {exc}") from exc


@app.post("/api/v1/guardian/paper/stop")
async def guardian_request_paper_stop(request: Request, payload: dict[str, Any] = Body(...)):
    """Pause entries, then gracefully stop only this identity-matched PAPER server."""
    client_host = request.client.host if request.client else ""
    try:
        if not ipaddress.ip_address(client_host).is_loopback:
            raise HTTPException(status_code=403, detail="Guardian PAPER control is loopback-only.")
    except ValueError as exc:
        raise HTTPException(status_code=403, detail="Guardian PAPER control is loopback-only.") from exc

    configured_token = os.environ.get("PILUITUS_GUARDIAN_CONTROL_TOKEN", "").strip()
    supplied_token = request.headers.get("X-Guardian-Control-Token", "")
    if not configured_token or not supplied_token or not hmac.compare_digest(configured_token, supplied_token):
        raise HTTPException(status_code=403, detail="Guardian PAPER control token is missing or invalid.")
    if not getattr(execution_engine, "paper_mode", False):
        raise HTTPException(status_code=403, detail="Guardian can stop PAPER mode only.")

    expected_pid = payload.get("pid")
    expected_run_id = payload.get("run_id")
    expected_session_id = payload.get("session_id")
    if (
        isinstance(expected_pid, bool) or expected_pid != os.getpid()
        or not isinstance(expected_run_id, str) or expected_run_id != str(RUN_ID)
        or not isinstance(expected_session_id, str)
        or expected_session_id != str(getattr(execution_engine, "session_id", ""))
    ):
        raise HTTPException(status_code=409, detail="PAPER process identity does not match the telemetry snapshot.")
    if uvicorn_server is None:
        raise HTTPException(status_code=503, detail="Graceful shutdown requires starting Piluitus with python main.py.")

    global _paper_session_generation
    async with _paper_session_lock:
        execution_engine._maintenance_active = True
        execution_engine._maintenance_reason = "Guardian запросил безопасную остановку PAPER; новые входы заблокированы."
        _paper_session_generation += 1
        await db_manager.set_json("piluitus:paper:maintenance", {
            "active": True,
            "reason": execution_engine._maintenance_reason,
            "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
            "source": "guardian",
        })
        market_event_runtime.discard_non_emergency()
        _candidate_runtime.clear()

        open_positions = len(getattr(execution_engine, "paper_positions", {}) or {})
        unresolved_positions = len(getattr(execution_engine, "_unreconciled_paper_positions", {}) or {})
        in_flight = bool(
            getattr(execution_engine, "_opening_tickers", set())
            or getattr(execution_engine, "_lock_closing", False)
        )
        if open_positions or unresolved_positions or in_flight:
            return JSONResponse(status_code=409, content={
                "state": "draining",
                "maintenance_active": True,
                "open_positions": open_positions,
                "unresolved_positions": unresolved_positions,
                "in_flight_execution": in_flight,
                "message": "PAPER переведён в безопасную паузу. Открытые позиции и незавершённые операции должны завершиться до остановки процесса.",
            })

        pending_operations = tuple(_tracked_operation_tasks)
        if pending_operations:
            _done, pending = await asyncio.wait(pending_operations, timeout=5.0)
            if pending:
                return JSONResponse(status_code=409, content={
                    "state": "draining",
                    "maintenance_active": True,
                    "pending_operations": len(pending),
                    "message": "Ожидается завершение фоновых операций; повторите запрос позже.",
                })

        uvicorn_server.should_exit = True
        logger.warning("[GUARDIAN] identity-checked graceful PAPER shutdown requested; pid=%s run_id=%s", os.getpid(), RUN_ID)
        return JSONResponse(status_code=202, content={
            "state": "stop_requested",
            "maintenance_active": True,
            "pid": os.getpid(),
            "run_id": str(RUN_ID),
            "message": "PAPER безопасно приостановлен; Uvicorn выполняет штатное завершение.",
        })


@app.get("/api/v1/paper/performance")
async def get_paper_performance():
    """Return realized PAPER trade statistics and exact-ID Shadow comparisons."""
    _require_paper_mode()
    return {
        "paper_mode": True,
        "retained_trade_limit": PAPER_CLOSED_TRADES_STORAGE_LIMIT,
        "scorecard": paper_performance_tracker.scorecard(paper_shadow_labels),
    }


@app.get("/api/v1/paper/replay/batch")
async def replay_paper_exit_batch(
    limit: int = 30,
    ticker: str | None = None,
    session_id: str | None = None,
    portfolio_capital_rub: float | None = None,
    max_allocation_pct: float = 15.0,
):
    """Read-only batch replay of recent closed PAPER positions."""
    _require_paper_mode()
    if limit < 1 or limit > 100:
        raise HTTPException(status_code=422, detail="limit должен быть от 1 до 100.")
    if portfolio_capital_rub is not None and (
        not math.isfinite(portfolio_capital_rub) or portfolio_capital_rub <= 0.0
    ):
        raise HTTPException(status_code=422, detail="portfolio_capital_rub должен быть положительным числом.")
    if not math.isfinite(max_allocation_pct) or not 0.0 < max_allocation_pct <= 100.0:
        raise HTTPException(status_code=422, detail="max_allocation_pct должен быть в диапазоне (0, 100].")

    all_trades = await db_manager.get_all_daily_trades()
    if not isinstance(all_trades, Mapping):
        all_trades = {}
    normalized_ticker = str(ticker or "").strip().upper().split("@")[0]
    normalized_session = str(session_id or "").strip()
    candidates: list[dict[str, Any]] = []
    skipped = {"NOT_CLOSED_PAPER": 0, "NO_REPLAY_SESSION": 0, "TICKER_FILTERED": 0, "SESSION_FILTERED": 0}
    for order_id, raw in all_trades.items():
        if not isinstance(raw, Mapping) or not DBManager.is_paper_trade(raw, str(order_id)):
            skipped["NOT_CLOSED_PAPER"] += 1
            continue
        if str(raw.get("status") or "").upper() != "CLOSED":
            skipped["NOT_CLOSED_PAPER"] += 1
            continue
        trade_ticker = str(raw.get("ticker") or "").strip().upper().split("@")[0]
        trade_session = str(raw.get("bbo_replay_session_id") or "").strip()
        if normalized_ticker and trade_ticker != normalized_ticker:
            skipped["TICKER_FILTERED"] += 1
            continue
        if normalized_session and trade_session != normalized_session:
            skipped["SESSION_FILTERED"] += 1
            continue
        if not trade_session:
            skipped["NO_REPLAY_SESSION"] += 1
            continue
        candidates.append(dict(raw, id=str(raw.get("id") or order_id)))

    candidates.sort(
        key=lambda row: str(row.get("exit_timestamp") or row.get("exit_time") or ""),
        reverse=True,
    )
    selected = candidates[:limit]
    if not selected:
        return {
            "paper_mode": True,
            "selected_positions": 0,
            "skipped": skipped,
            "replay": {
                "schema_version": 1,
                "engine": "PAPER_EXIT_REPLAY_V1",
                "positions": 0,
                "trades": [],
                "summary_by_scenario": {},
                "matched_cohort_comparison": {
                    "available": False,
                    "reason": "NO_REPLAYED_POSITIONS",
                    "comparisons_vs_baseline": {},
                    "all_scenarios_common_cohort": None,
                },
            },
            "execution_reconciliation": build_actual_vs_replay_reconciliation(
                [], {"trades": []}, limit=limit
            ),
            "note": "Нет закрытых PAPER-сделок с bbo_replay_session_id, подходящих под фильтры.",
        }

    required_sessions = {str(row["bbo_replay_session_id"]) for row in selected}
    stored_events = await db_manager.get_list(
        BBO_REPLAY_STORAGE_KEY,
        start=0,
        stop=BBO_REPLAY_STORAGE_LIMIT - 1,
    )
    replay_events = [
        row for row in stored_events
        if isinstance(row, Mapping)
        and str(row.get("session_id") or "") in required_sessions
    ]
    if not replay_events:
        raise HTTPException(
            status_code=409,
            detail="В журнале BBO нет событий для выбранных replay-сессий.",
        )

    configured_age = getattr(screener, "bbo_max_age_sec", None)
    if configured_age is None:
        configured_age = get_parameter("BBO_MAX_AGE_SEC", get_parameter("BBO_EXIT_MAX_AGE_SEC", 2.0))
    try:
        max_age = float(configured_age)
    except (TypeError, ValueError, OverflowError):
        max_age = 2.0
    if not math.isfinite(max_age) or max_age <= 0.0:
        max_age = 2.0
    max_age = min(5.0, max(0.25, max_age))

    try:
        replay = replay_exit_batch(
            replay_events,
            selected,
            max_bbo_age_sec=max_age,
            portfolio_capital_rub=portfolio_capital_rub,
            max_allocation_pct=max_allocation_pct,
        )
    except ValueError as replay_error:
        raise HTTPException(status_code=422, detail=str(replay_error)) from replay_error

    return {
        "paper_mode": True,
        "selected_positions": len(selected),
        "candidate_positions": len(candidates),
        "limit": limit,
        "skipped": skipped,
        "journal_events_loaded": len(replay_events),
        "retained_event_limit": BBO_REPLAY_STORAGE_LIMIT,
        "replay": replay,
        "execution_reconciliation": build_actual_vs_replay_reconciliation(
            selected, replay, scenario_name="BASELINE_SL_TP", limit=limit
        ),
        "note": "Replay является исследовательской симуляцией; открытые в конце сценария позиции не включены в реализованный PnL.",
    }


@app.get("/api/v1/paper/reconciliation/shadow")
async def get_paper_shadow_reconciliation(limit: int = 100):
    """Reconcile realized closed PAPER trades to Shadow candidates by exact ID."""
    _require_paper_mode()
    if limit < 1 or limit > 500:
        raise HTTPException(status_code=422, detail="limit должен быть от 1 до 500.")
    result = build_shadow_reconciliation(
        paper_performance_tracker.records,
        paper_shadow_labels,
        limit=limit,
    )
    return {"paper_mode": True, **result}


@app.get("/api/v1/paper/shadow/walk-forward")
async def get_paper_shadow_walk_forward(
    folds: int = 5,
    embargo_seconds: float = 30.0,
    limit: int = 20000,
):
    """Read-only chronological, candidate-grouped Shadow validation."""
    _require_paper_mode()
    if folds < 3 or folds > 10:
        raise HTTPException(status_code=422, detail="folds должен быть от 3 до 10.")
    if not math.isfinite(embargo_seconds) or embargo_seconds < 0.0 or embargo_seconds > 3600.0:
        raise HTTPException(status_code=422, detail="embargo_seconds должен быть от 0 до 3600.")
    if limit < 1 or limit > SHADOW_OUTCOMES_STORAGE_LIMIT:
        raise HTTPException(
            status_code=422,
            detail=f"limit должен быть от 1 до {SHADOW_OUTCOMES_STORAGE_LIMIT}.",
        )
    return {
        "paper_mode": True,
        **build_shadow_walk_forward_validation(
            paper_shadow_labels,
            folds=folds,
            embargo_seconds=embargo_seconds,
            max_horizon_seconds=600,
            limit=limit,
        ),
    }


@app.get("/api/v1/paper/shadow/cost-sensitivity")
async def get_paper_shadow_cost_sensitivity(limit: int = 20000):
    """Read-only Shadow net-return stress test for 0/1/2/5 bps extra slippage per side."""
    _require_paper_mode()
    if limit < 1 or limit > SHADOW_OUTCOMES_STORAGE_LIMIT:
        raise HTTPException(
            status_code=422,
            detail=f"limit должен быть от 1 до {SHADOW_OUTCOMES_STORAGE_LIMIT}.",
        )
    return {
        "paper_mode": True,
        **build_shadow_cost_sensitivity(
            paper_shadow_labels,
            scenarios_bps=(0.0, 1.0, 2.0, 5.0),
            limit=limit,
        ),
    }


@app.get("/api/v1/paper/strategy/edge-calibration")
async def get_paper_strategy_edge_calibration():
    """Read-only side/regime/variant calibration using a purged chronological holdout."""
    _require_paper_mode()
    return {
        "paper_mode": True,
        **build_strategy_edge_calibration(paper_shadow_labels),
    }


@app.get("/api/v1/paper/research/report")
async def get_paper_research_report(limit: int = 30):
    """Return a read-only consolidated PAPER research snapshot."""
    _require_paper_mode()
    if limit < 1 or limit > 100:
        raise HTTPException(status_code=422, detail="limit должен быть от 1 до 100.")

    scorecard = paper_performance_tracker.scorecard(paper_shadow_labels)
    reconciliation = build_shadow_reconciliation(
        paper_performance_tracker.records,
        paper_shadow_labels,
        limit=limit,
    )
    try:
        exit_replay = await replay_paper_exit_batch(limit=limit)
    except HTTPException as replay_exc:
        if replay_exc.status_code != 409:
            raise
        exit_replay = {
            "available": False,
            "status_code": replay_exc.status_code,
            "detail": replay_exc.detail,
        }

    return {
        "paper_mode": True,
        "generated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "limit": limit,
        "realized_scorecard": scorecard,
        "shadow_reconciliation": reconciliation,
        "shadow_walk_forward": build_shadow_walk_forward_validation(
            paper_shadow_labels,
            folds=5,
            embargo_seconds=30.0,
            max_horizon_seconds=600,
            limit=SHADOW_OUTCOMES_STORAGE_LIMIT,
        ),
        "strategy_edge_calibration": build_strategy_edge_calibration(paper_shadow_labels),
        "shadow_cost_sensitivity": build_shadow_cost_sensitivity(
            paper_shadow_labels,
            scenarios_bps=(0.0, 1.0, 2.0, 5.0),
            limit=SHADOW_OUTCOMES_STORAGE_LIMIT,
        ),
        "exit_replay": exit_replay,
        "interpretation": (
            "Read-only research snapshot. Realized PAPER PnL, hypothetical Shadow "
            "labels and replay scenarios are separate evidence sets; replay is not "
            "portfolio-level and none of these diagnostics changes active trading rules."
        ),
    }


@app.get("/api/v1/paper/replay/{order_id}")
async def replay_paper_exit_scenarios(order_id: str):
    """Read-only BBO replay for one persisted PAPER position."""
    _require_paper_mode()
    all_trades = await db_manager.get_all_daily_trades()
    trade = all_trades.get(order_id) if isinstance(all_trades, Mapping) else None
    if not isinstance(trade, Mapping) or not DBManager.is_paper_trade(trade, order_id):
        raise HTTPException(status_code=404, detail="PAPER-сделка не найдена в постоянном журнале.")
    replay_session_id = str(trade.get("bbo_replay_session_id") or "").strip()
    if not replay_session_id:
        raise HTTPException(
            status_code=409,
            detail="У сделки нет bbo_replay_session_id. Старые сделки до включения replay связать нельзя.",
        )

    stored_events = await db_manager.get_list(
        BBO_REPLAY_STORAGE_KEY,
        start=0,
        stop=BBO_REPLAY_STORAGE_LIMIT - 1,
    )
    session_events = [
        row for row in stored_events
        if isinstance(row, Mapping)
        and str(row.get("session_id") or "") == replay_session_id
    ]
    if not session_events:
        raise HTTPException(
            status_code=409,
            detail="В журнале BBO нет событий для replay-сессии этой сделки.",
        )

    configured_age = getattr(screener, "bbo_max_age_sec", None)
    if configured_age is None:
        configured_age = get_parameter("BBO_MAX_AGE_SEC", get_parameter("BBO_EXIT_MAX_AGE_SEC", 2.0))
    try:
        max_age = float(configured_age)
    except (TypeError, ValueError, OverflowError):
        max_age = 2.0
    if not math.isfinite(max_age) or max_age <= 0.0:
        max_age = 2.0
    max_age = min(5.0, max(0.25, max_age))

    try:
        replay = replay_exit_scenarios(
            session_events,
            trade,
            max_bbo_age_sec=max_age,
        )
    except ValueError as replay_error:
        raise HTTPException(status_code=422, detail=str(replay_error)) from replay_error

    execution_reconciliation = build_actual_vs_replay_reconciliation(
        [trade] if str(trade.get("status") or "").upper() == "CLOSED" else [],
        {"trades": [replay]},
        scenario_name="BASELINE_SL_TP",
        limit=1,
    )
    return {
        "paper_mode": True,
        "trade_id": order_id,
        "journal_events_for_session": len(session_events),
        "retained_event_limit": BBO_REPLAY_STORAGE_LIMIT,
        "replay": replay,
        "execution_reconciliation": execution_reconciliation,
    }


@app.get("/api/v1/paper/reconciliation")
async def get_paper_reconciliation():
    _require_paper_mode()
    snapshot = await db_manager.get_paper_session_snapshot()
    paper_rows = _paper_trade_rows(snapshot)
    stale_rows = [
        row for row in paper_rows
        if str(row.get("status", "")).upper() == "STALE_REVIEW"
        and str(row.get("reconciliation_status", "")).upper() == "REVIEW_REQUIRED"
    ]
    stale_rows.sort(key=lambda row: str(row.get("entry_timestamp") or row.get("entry_time") or ""))
    summary = {key: value for key, value in snapshot.items() if key != "paper_trades"}
    return {
        "paper_mode": True,
        "maintenance_active": bool(getattr(execution_engine, "_maintenance_active", False)),
        "summary": summary,
        "stale_positions": stale_rows,
        "memory_open_positions": [
            dict(row) for row in getattr(execution_engine, "paper_positions", {}).values()
            if isinstance(row, dict)
        ],
    }


@app.post("/api/v1/paper/reconciliation/{order_id}")
async def reconcile_paper_position(order_id: str, payload: dict[str, object] = Body(...)):
    _require_paper_mode()
    action = str(payload.get("action", "")).strip().lower()
    if action not in {"restore_open", "close", "void"}:
        raise HTTPException(status_code=400, detail="Неизвестное действие сверки.")

    async with _paper_session_lock:
        if execution_engine._opening_tickers or execution_engine._lock_closing:
            raise HTTPException(status_code=409, detail="Есть незавершённая операция исполнения. Повторите сверку после её завершения.")

        all_trades = await db_manager.get_all_daily_trades()
        trade = all_trades.get(order_id)
        if not isinstance(trade, dict) or not DBManager.is_paper_trade(trade, order_id):
            raise HTTPException(status_code=404, detail="PAPER-запись не найдена в постоянном журнале.")
        trade = dict(trade)
        if str(trade.get("status", "")).upper() != "STALE_REVIEW" or str(trade.get("reconciliation_status", "")).upper() != "REVIEW_REQUIRED":
            raise HTTPException(status_code=409, detail="Запись уже не находится в статусе STALE_REVIEW.")

        ticker = str(trade.get("ticker", "")).strip().upper().split("@")[0]
        side = str(trade.get("side", "")).strip().upper()
        try:
            entry_price = float(trade.get("entry_price", 0.0))
            volume = int(float(trade.get("volume") or 0))
            if volume <= 0:
                lots = int(float(trade.get("lots") or 0))
                lot_size = int(float(trade.get("lot_size") or LOT_SIZES.get(ticker, 1) or 1))
                volume = lots * lot_size
        except (TypeError, ValueError, OverflowError):
            entry_price = 0.0
            volume = 0
        if not ticker or side not in {"BUY", "SELL"} or not math.isfinite(entry_price) or entry_price <= 0 or volume <= 0:
            raise HTTPException(status_code=422, detail="В журнале недостаточно корректных данных для безопасной сверки.")

        now = datetime.now().astimezone()
        note = str(payload.get("note", "")).strip()
        if action in {"close", "void"} and len(note) < 3:
            raise HTTPException(status_code=422, detail="Добавьте короткое пояснение к ручной операции.")

        if action == "restore_open":
            if ticker in execution_engine.paper_positions:
                raise HTTPException(status_code=409, detail=f"По {ticker} уже есть активная PAPER-позиция.")
            trade.update({
                "status": "OPEN",
                "mode": "PAPER",
                "current_price": float(trade.get("current_price") or entry_price),
                "volume": volume,
                "reconciliation_status": "CONFIRMED_OPEN",
                "reconciled_at": now.isoformat(timespec="seconds"),
                "reconciliation_note": note or "Оператор подтвердил, что PAPER-позиция остаётся открытой.",
            })
            await db_manager.set_json(f"piluitus:trade:{order_id}", trade)
            execution_engine.paper_positions[ticker] = trade
            execution_engine._unreconciled_paper_positions.pop(order_id, None)
            message = f"Позиция {ticker} возвращена в активный PAPER-мониторинг. После следующего перезапуска потребуется повторная сверка."

        elif action == "close":
            raw_exit_price: object = payload.get("exit_price")
            exit_price = _parse_finite_float(raw_exit_price)
            if exit_price is None or exit_price <= 0.0:
                raise HTTPException(
                    status_code=422,
                    detail="Укажите корректную положительную цену выхода.",
                )
            sign = 1 if side == "BUY" else -1
            pnl = (exit_price - entry_price) * volume * sign
            pnl_pct = ((exit_price - entry_price) / entry_price) * 100.0 * sign
            trade.update({
                "status": "CLOSED",
                "mode": "PAPER",
                "volume": volume,
                "current_price": exit_price,
                "exit_price": exit_price,
                "exit_time": now.strftime("%H:%M:%S"),
                "exit_timestamp": now.isoformat(timespec="milliseconds"),
                "exit_reason": "MANUAL_RECONCILIATION",
                "pnl": round(pnl, 2),
                "pnl_percent": round(pnl_pct, 4),
                "final_outcome": "MANUALLY_RECONCILED",
                "reconciliation_status": "CLOSED_CONFIRMED",
                "reconciled_at": now.isoformat(timespec="seconds"),
                "reconciliation_note": note,
            })
            await db_manager.set_json(f"piluitus:trade:{order_id}", trade)
            await db_manager.push_to_list("piluitus:trade_history", trade, max_len=100)
            execution_engine._unreconciled_paper_positions.pop(order_id, None)
            execution_engine.closed_trades.append(dict(trade))
            message = f"Закрытие {ticker} зафиксировано по {exit_price:.4f} ₽; расчётный PnL {pnl:+.2f} ₽."

        else:  # void
            trade.update({
                "status": "VOIDED",
                "mode": "PAPER",
                "final_outcome": "VOIDED",
                "reconciliation_status": "VOIDED_CONFIRMED",
                "reconciled_at": now.isoformat(timespec="seconds"),
                "reconciliation_note": note,
            })
            await db_manager.set_json(f"piluitus:trade:{order_id}", trade)
            execution_engine._unreconciled_paper_positions.pop(order_id, None)
            message = f"Запись {order_id} помечена VOIDED. Она сохранена в журнале для аудита, но больше не блокирует торговлю и капитал."

    await _broadcast_paper_tables()
    return {"status": "ok", "message": message, "trade": trade}


@app.post("/api/v1/paper/session/clear")
async def clear_paper_session(payload: dict[str, object] = Body(...)):
    global _paper_session_generation, last_signal_verdicts_cache, _balance_guard_last_signature
    global _trade_flow_last_log_at
    _require_paper_mode()
    if str(payload.get("confirmation", "")).strip() != PAPER_CLEAR_CONFIRMATION:
        raise HTTPException(status_code=400, detail=f"Для подтверждения введите точную фразу: {PAPER_CLEAR_CONFIRMATION}")

    async with _paper_session_lock:
        execution_engine._maintenance_active = True
        execution_engine._maintenance_reason = "PAPER-сессия приостановлена для полной очистки. Проверьте результат и вручную возобновите PAPER."
        _paper_session_generation += 1
        # Persist the pause first. Any later failure must leave the bot paused
        # across process restarts rather than silently resuming a partial reset.
        await db_manager.set_json("piluitus:paper:maintenance", {
            "active": True,
            "reason": execution_engine._maintenance_reason,
            "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        })

        # Purge queued market events but retain emergency priority-zero commands.
        market_event_runtime.discard_non_emergency()


        _candidate_runtime.clear()

        if execution_engine._opening_tickers or execution_engine._lock_closing:
            raise HTTPException(
                status_code=409,
                detail="PAPER-операция ещё выполняется. Торговля оставлена на паузе; обновите страницу и повторите очистку.",
            )

        monitor_task = execution_engine._monitor_worker_task
        if monitor_task is not None and not monitor_task.done():
            monitor_task.cancel()
            await asyncio.gather(monitor_task, return_exceptions=True)
        execution_engine._monitor_worker_task = None
        execution_engine._pending_monitor_prices.clear()

        try:
            storage_result = await db_manager.clear_paper_session()
            session_started_at = datetime.now().astimezone()
            execution_engine.session_started_at = session_started_at
            execution_engine.session_id = session_started_at.strftime("%Y%m%d-%H%M%S-%f")
        except RuntimeError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

        removed_memory_positions = len(execution_engine.paper_positions)
        removed_memory_closed = len(execution_engine.closed_trades)
        removed_memory_performance = paper_performance_tracker.clear()
        removed_memory_shadow_pending = scalping_shadow_tracker.clear()
        removed_memory_shadow_labels = len(paper_shadow_labels)
        paper_shadow_labels.clear()
        removed_memory_stale = len(execution_engine._unreconciled_paper_positions)
        execution_engine.paper_positions.clear()
        execution_engine.closed_trades.clear()
        execution_engine._unreconciled_paper_positions.clear()
        execution_engine._ticker_cooldowns.clear()
        execution_engine._recent_stop_losses.clear()
        execution_engine._hydrated_stop_loss_keys.clear()
        execution_engine._reserved_notional.clear()
        execution_engine._reserved_stop_risk.clear()

        risk_manager._balance_initialized = False
        risk_manager.block_trading = False
        risk_manager._blocked_date = None
        risk_manager.total_session_pnl = 0.0
        risk_manager.realized_pnl = 0.0
        risk_manager.open_pnl = 0.0
        risk_manager.current_equity = DEPOSIT
        risk_manager.free_margin = DEPOSIT
        risk_manager.high_water_mark = DEPOSIT
        risk_manager.current_drawdown_pct = 0.0
        risk_manager._drawdown_warning_active = False
        risk_manager._loss_streak_count = 0
        risk_manager._loss_pause_signature = None
        risk_manager._cached_trading_allowed = None
        risk_manager._last_risk_snapshot_monotonic = 0.0

        last_signal_verdicts_cache.clear()
        with _trade_flow_lock:
            _trade_flow_counts.clear()
            _trade_flow_last_log_at = time_module.monotonic()
        with _pending_bbo_lock:
            _pending_bbo_candidates.clear()
        with _position_order_book_diag_lock:
            _position_order_book_diag.clear()
        try:
            await _rotate_paper_bbo_replay_session()
        except Exception as replay_exc:
            execution_engine._maintenance_active = True
            execution_engine._maintenance_reason = (
                "PAPER-сессия очищена, но новый BBO replay-сеанс не запустился; торговля оставлена на паузе."
            )
            logger.critical(
                "[PAPER BBO REPLAY SESSION RESET ERROR] trading remains paused: %s",
                replay_exc, exc_info=True,
            )
            raise HTTPException(status_code=500, detail=execution_engine._maintenance_reason) from replay_exc
        _balance_guard_last_signature = None
        balance = await _refresh_dashboard_balance_snapshot([])

        await manager.broadcast(json.dumps({
            "type": "PAPER_SESSION_RESET",
            "balance": balance,
            "active_positions": [],
            "closed_trades": [],
        }, ensure_ascii=False))

        result = {
            "status": "ok",
            "maintenance_active": True,
            "message": "PAPER-сессия очищена. Для защиты от старых сигналов торговый конвейер оставлен на паузе.",
            "shadow_pending_discarded": removed_memory_shadow_pending,
            "shadow_labels_discarded": removed_memory_shadow_labels,
            "bbo_replay_session_id": paper_bbo_replay_recorder.session_id,
            "storage": storage_result,
            "memory": {
                "removed_open_positions": removed_memory_positions,
                "removed_closed_trades": removed_memory_closed,
                "removed_performance_records": removed_memory_performance,
                "removed_stale_positions": removed_memory_stale,
            },
            "balance": balance,
        }
        logger.warning("🧹 Полная очистка PAPER-сессии завершена; торговля приостановлена до ручного возобновления.")
        return result


@app.post("/api/v1/paper/session/cleanup-stale-and-resume")
async def cleanup_stale_and_resume_paper_session():
    """Remove only quarantined STALE_REVIEW PAPER rows, then resume PAPER atomically."""
    global _paper_session_generation, _balance_guard_last_signature
    _require_paper_mode()

    async with _paper_session_lock:
        if execution_engine._opening_tickers or execution_engine._lock_closing:
            raise HTTPException(
                status_code=409,
                detail="Есть незавершённая операция исполнения. Очистка и запуск отменены.",
            )

        snapshot_before = await db_manager.get_paper_session_snapshot()
        if (
            snapshot_before.get("live_trade_count", 0)
            or snapshot_before.get("live_history_count", 0)
            or snapshot_before.get("live_active_order_count", 0)
        ):
            raise HTTPException(
                status_code=409,
                detail="В хранилище обнаружены LIVE-записи. Автоматический запуск PAPER заблокирован; данные не изменены.",
            )

        execution_engine._maintenance_active = True
        execution_engine._maintenance_reason = (
            "PAPER приостановлен на время удаления только STALE_REVIEW-записей."
        )
        _paper_session_generation += 1
        await db_manager.set_json("piluitus:paper:maintenance", {
            "active": True,
            "reason": execution_engine._maintenance_reason,
            "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        })

        # Drop queued market events so old candidates cannot run immediately after resume.
        # Priority-zero emergency commands are retained.
        market_event_runtime.discard_non_emergency()


        _candidate_runtime.clear()

        try:
            storage_result = await db_manager.clear_unreconciled_paper_positions()
        except RuntimeError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

        removed_ids = {
            str(order_id) for order_id in storage_result.get("position_ids", [])
        }
        removed_memory_stale = sum(
            1 for order_id in removed_ids
            if order_id in execution_engine._unreconciled_paper_positions
        )
        for order_id in removed_ids:
            execution_engine._unreconciled_paper_positions.pop(order_id, None)

        snapshot_after = await db_manager.get_paper_session_snapshot()
        resume_block_reasons = paper_session_resume_block_reasons(snapshot_after)
        if resume_block_reasons:
            raise HTTPException(
                status_code=409,
                detail=(
                    "PAPER оставлен на паузе: "
                    + " ".join(resume_block_reasons)
                ),
            )

        # No unresolved PAPER records remain in persistent storage. Clear any
        # matching in-memory quarantine remnants but preserve current open positions,
        # closed history, verdicts and risk state.
        removed_memory_stale += len(execution_engine._unreconciled_paper_positions)
        execution_engine._unreconciled_paper_positions.clear()
        # Persist the resume before lifting the in-memory maintenance lock.
        # If storage fails, this process must remain paused.
        await db_manager.set_json("piluitus:paper:maintenance", {
            "active": False,
            "reason": "",
            "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        })
        execution_engine._maintenance_active = False
        execution_engine._maintenance_reason = ""

        _balance_guard_last_signature = None
        await _broadcast_paper_tables()
        result = {
            "status": "ok",
            "maintenance_active": False,
            "message": (
                "STALE_REVIEW-записи удалены. PAPER-конвейер автоматически возобновлён; "
                "закрытая история, вердикты, риск-состояние и текущие позиции в памяти сохранены."
            ),
            "storage": storage_result,
            "memory": {"removed_stale_positions": removed_memory_stale},
            "preserved": {
                "paper_history_rows": snapshot_after.get("paper_history_count", 0),
                "verdict_history_rows": snapshot_after.get("verdict_history_count", 0),
                "verdict_execution_keys": snapshot_after.get("verdict_execution_count", 0),
                "active_memory_positions": len(execution_engine.paper_positions),
            },
        }
        logger.warning(
            "🧹 [PAPER STALE CLEANUP + RESUME] deleted=%d; memory_stale=%d; PAPER resumed.",
            storage_result.get("deleted_stale_positions", 0), removed_memory_stale,
        )
        return result


@app.post("/api/v1/paper/session/resume")
async def resume_paper_session():
    _require_paper_mode()
    async with _paper_session_lock:
        if execution_engine._opening_tickers or execution_engine._lock_closing:
            raise HTTPException(status_code=409, detail="Выполняется операция исполнения; PAPER пока нельзя возобновить.")
        snapshot = await db_manager.get_paper_session_snapshot()
        unresolved_memory = getattr(execution_engine, "_unreconciled_paper_positions", {})
        try:
            unresolved_memory_count = len(unresolved_memory)
        except TypeError:
            unresolved_memory_count = 1
        resume_block_reasons = paper_session_resume_block_reasons(
            snapshot, unresolved_memory_positions=unresolved_memory_count
        )
        if resume_block_reasons:
            raise HTTPException(
                status_code=409,
                detail=(
                    "Возобновление PAPER запрещено: "
                    + " ".join(resume_block_reasons)
                ),
            )
        await db_manager.set_json("piluitus:paper:maintenance", {
            "active": False,
            "reason": "",
            "updated_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        })
        execution_engine._maintenance_active = False
        execution_engine._maintenance_reason = ""
        logger.warning("▶️ PAPER-сессия вручную возобновлена оператором.")
        await _broadcast_paper_tables()
        return {"status": "ok", "maintenance_active": False, "message": "PAPER-торговля возобновлена. Новые сигналы будут приниматься."}


@app.get("/", response_class=HTMLResponse)
async def read_root():
    index_path = TEMPLATE_DIR / "index.html"          
    if not index_path.is_file():
        return HTMLResponse(
            content="<h1>404 – index.html не найден</h1><p>Поместите файл в папку interface/templates.</p>",
            status_code=404,
        )
    return FileResponse(index_path)

STATIC_DIR = BASE_DIR / "static"
if STATIC_DIR.is_dir():
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.websocket("/ws/frontend")
async def websocket_frontend_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        logger.info("🔌 К WS‑шлюзу подключился веб-интерфейс. Отправка стартового пакета...")

        initial_positions = await _get_dashboard_open_positions()
        initial_balance = await _refresh_dashboard_balance_snapshot(initial_positions)

        raw_closed = getattr(execution_engine, "closed_trades", getattr(execution_engine, "_closed_trades", []))
        verdicts_for_client = [dict(item) for item in last_signal_verdicts_cache if isinstance(item, dict)]
        redis_inst = getattr(db_manager, "redis", getattr(db_manager, "_redis", None))
        if redis_inst is not None:
            for verdict in verdicts_for_client:
                verdict_id = verdict.get("verdict_id")
                if not isinstance(verdict_id, str) or not verdict_id:
                    continue
                try:
                    execution_raw = await redis_inst.get(
                        f"piluitus:verdict:execution:{verdict_id}"
                    )
                    if not execution_raw:
                        continue
                    execution_update = json.loads(execution_raw)
                    if (
                        isinstance(execution_update, dict)
                        and execution_update.get("verdict_id") == verdict_id
                    ):
                        update_signal_verdict_execution(
                            [verdict], verdict_id, execution_update,
                        )
                except Exception as history_exc:
                    logger.debug(
                        "Не удалось обогатить verdict_id=%s статусом исполнения: %s",
                        verdict_id, history_exc,
                    )

        last_status_payload = build_trading_status_snapshot(
            risk_manager=risk_manager,
            execution_engine=execution_engine,
        )
        await websocket.send_json({
            "type": "INIT_DATA",
            "portfolio": {},
            "balance": initial_balance,
            "verdicts_history": verdicts_for_client,
            "active_positions": initial_positions,
            "closed_trades": raw_closed[-30:] if isinstance(raw_closed, list) else [],
            "trading_status": last_status_payload,
        })

        while True:
            try:
                data = await asyncio.wait_for(websocket.receive_text(), timeout=1.0)
            except asyncio.TimeoutError:
                current_status = build_trading_status_snapshot(
                    risk_manager=risk_manager,
                    execution_engine=execution_engine,
                )
                if current_status != last_status_payload:
                    await websocket.send_json({
                        "type": "TRADING_STATUS",
                        "status": current_status,
                    })
                    last_status_payload = current_status
                continue
            message = json.loads(data)

            if isinstance(message, dict):
                # The frontend socket is a control/read channel, never a market-data
                # ingress. Accept only the explicit UI commands below. In particular,
                # never turn client-supplied ticker/price/volume fields into market
                # events: the UI is intentionally unauthenticated on the local LAN.
                msg_type = str(message.get("type") or "").strip().upper()
                if msg_type == "USER_COMMAND_CLOSE_ALL":
                    await anomaly_queue.put(_make_priority_item(0, "CMD_CLOSE_ALL", {}))
                    continue
                if msg_type == "USER_COMMAND_SET_RISK":
                    await anomaly_queue.put(_make_priority_item(0, "CMD_SET_RISK_LIMIT", {"value": message.get("value", 0.10)}))
                    continue
                logger.warning(
                    "[FRONTEND WS] ignored unsupported client message type=%s; "
                    "market data is accepted only from the Finam stream.",
                    msg_type or type(message).__name__,
                )
            elif isinstance(message, list):
                logger.warning(
                    "[FRONTEND WS] ignored client-supplied list; market data is accepted only from the Finam stream."
                )
            else:
                logger.warning(
                    "[FRONTEND WS] ignored unsupported message type=%s",
                    type(message).__name__,
                )

    except WebSocketDisconnect:
        manager.disconnect(websocket)
    except Exception as ws_err:
        logger.error(f"⚠️ Ошибка WebSocket: {ws_err}")


if __name__ == "__main__":
    import uvicorn
    try:
        uvicorn_server = uvicorn.Server(uvicorn.Config(
            app,
            # Keep Uvicorn from reconfiguring/closing PILUITUS' durable file handlers.
            log_config=None,
            host=Settings.APP_HOST,
            port=Settings.APP_PORT,
            reload=False,
            workers=1,
        ))
        uvicorn_server.run()
    except KeyboardInterrupt:
        # Ctrl+C is an expected operator shutdown, not an application failure.
        logger.info("🛑 PILUITUS остановлен оператором (Ctrl+C).")
