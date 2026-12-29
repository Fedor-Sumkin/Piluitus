"""Small, JSON-safe PAPER telemetry snapshot for the external Guardian process.

This module is deliberately passive: it receives already-computed runtime values and
never imports or invokes trading, broker, strategy, or risk-control components.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import tempfile
from typing import Any, Mapping


SCHEMA_VERSION = 1


def _finite_number(value: object) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        result = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError, OverflowError):
        return None
    return result if math.isfinite(result) else None


def _safe_int(value: object, default: int = 0) -> int:
    number = _finite_number(value)
    return int(number) if number is not None else default


def build_signal_verdict_event(verdict: Mapping[str, Any]) -> dict[str, Any]:
    """Build a bounded journal event with both engine and final guard outcomes."""
    blocks = verdict.get("signal_block_reasons", [])
    if not isinstance(blocks, (list, tuple)):
        blocks = []
    def _bounded_text(value: object, limit: int = 500) -> str | None:
        if value is None:
            return None
        text = " ".join(str(value).replace("\r", " ").replace("\n", " ").split())
        return text[:limit] or None
    engine_blocks = [_bounded_text(item, 160) for item in blocks[:12] if item is not None]
    final_validation = str(verdict.get("post_signal_evidence_validation") or "").strip().upper()
    final_reason = _bounded_text(verdict.get("post_signal_evidence_reason"), 500)
    final_guard_reasons = [final_reason] if final_validation in {"BLOCKED", "FALSE", "REJECTED"} and final_reason else []
    combined_blocks = list(engine_blocks)
    for reason in final_guard_reasons:
        if reason not in combined_blocks:
            combined_blocks.append(reason)
    return {
        "event_type": "signal_verdict",
        "occurred_at": verdict.get("timestamp_iso") or verdict.get("timestamp"),
        "verdict_id": _bounded_text(verdict.get("verdict_id"), 128),
        "ticker": _bounded_text(verdict.get("ticker"), 32),
        "decision": _bounded_text(verdict.get("decision"), 16),
        "candidate_decision": _bounded_text(verdict.get("candidate_decision"), 16),
        "signal_status": _bounded_text(verdict.get("signal_status"), 16),
        "execution_status": _bounded_text(verdict.get("execution_status"), 32),
        "signal_score": _finite_number(verdict.get("signal_score")),
        "block_reasons": combined_blocks[:12],
        "signal_block_reasons": engine_blocks[:12],
        "final_guard_reasons": final_guard_reasons[:4],
        "reason_code": _bounded_text(verdict.get("signal_reason_code"), 100),
        "signal_reason": _bounded_text(verdict.get("signal_reason"), 500),
        "local_evidence_reason": _bounded_text(verdict.get("local_evidence_reason"), 500),
        "post_signal_evidence_validation": _bounded_text(verdict.get("post_signal_evidence_validation"), 32),
        "post_signal_evidence_reason": final_reason,
        "execution_message": _bounded_text(verdict.get("execution_message"), 500),
    }


def _json_safe(value: Any, *, depth: int = 0) -> Any:
    """Bound and sanitize runtime objects before serialization."""
    if depth > 8:
        return None
    if value is None or isinstance(value, (str, bool, int)):
        return value
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    if isinstance(value, Mapping):
        return {
            str(key)[:120]: _json_safe(item, depth=depth + 1)
            for key, item in list(value.items())[:200]
            if isinstance(key, (str, int, float))
        }
    if isinstance(value, (list, tuple)):
        return [_json_safe(item, depth=depth + 1) for item in value[:200]]
    return str(value)[:500]


def build_guardian_snapshot(
    *,
    pid: int,
    mode: str,
    session_id: object,
    session_started_at: object,
    trading_status: Mapping[str, Any],
    broker: object,
    screener: object,
    risk_manager: object,
    maintenance_active: bool,
    run_id: str | None,
    log_paths: Mapping[str, str],
    queue_depth: int | None,
    queue_capacity: int | None,
    trade_flow_window: Mapping[str, int],
    trade_flow_totals: Mapping[str, int] | None = None,
    storage_backend: str | None = None,
    active_positions: list[dict[str, Any]],
    closed_trades: list[dict[str, Any]],
    balance: Mapping[str, Any],
    monotonic_now: float,
) -> dict[str, Any]:
    """Build a read-only snapshot; unknown values remain null/absent, never guessed."""
    quotes = getattr(screener, "quotes", {})
    quotes = quotes if isinstance(quotes, Mapping) else {}
    selected = getattr(screener, "selected_tickers", [])
    selected = sorted({str(item).strip().upper() for item in selected if str(item).strip()}) if isinstance(selected, (list, tuple, set)) else []

    quote_rows: list[dict[str, Any]] = []
    for ticker, raw in list(quotes.items())[:500]:
        if not isinstance(raw, Mapping):
            continue
        bid_age = None
        ask_age = None
        for key, target in (
            ("last_bid_confirmed_seen", "bid"),
            ("last_ask_confirmed_seen", "ask"),
        ):
            stamp = _finite_number(raw.get(key))
            age = max(0.0, monotonic_now - stamp) if stamp is not None and stamp > 0 else None
            if target == "bid":
                bid_age = age
            else:
                ask_age = age
        quote_rows.append({
            "ticker": str(ticker).strip().upper(),
            "bid": _finite_number(raw.get("bid")),
            "ask": _finite_number(raw.get("ask")),
            "bid_age_seconds": round(bid_age, 3) if bid_age is not None else None,
            "ask_age_seconds": round(ask_age, 3) if ask_age is not None else None,
            "order_book_valid": bool(raw.get("order_book_valid", False)),
        })

    fresh_quotes = [
        row for row in quote_rows
        if row["bid_age_seconds"] is not None
        and row["ask_age_seconds"] is not None
        and row["bid_age_seconds"] <= 5.0
        and row["ask_age_seconds"] <= 5.0
    ]
    broker_connected = bool(getattr(broker, "_market_stream_connected", False))
    stream_running = bool(getattr(broker, "is_ws_running", False))
    session_started = (
        session_started_at.isoformat()
        if hasattr(session_started_at, "isoformat") else None
    )

    latest_closed_at = None
    latest_closed_epoch = float("-inf")
    for trade in closed_trades:
        raw_timestamp = trade.get("exit_timestamp") if isinstance(trade, Mapping) else None
        if not isinstance(raw_timestamp, str):
            continue
        try:
            parsed_timestamp = datetime.fromisoformat(raw_timestamp.replace("Z", "+00:00"))
            if parsed_timestamp.tzinfo is None:
                continue
            epoch = parsed_timestamp.astimezone(timezone.utc).timestamp()
        except (TypeError, ValueError, OverflowError):
            continue
        if epoch > latest_closed_epoch:
            latest_closed_epoch = epoch
            latest_closed_at = parsed_timestamp.astimezone(timezone.utc).isoformat()

    return {
        "schema_version": SCHEMA_VERSION,
        "written_at_utc": datetime.now(timezone.utc).isoformat(),
        "process": {
            "pid": int(pid),
            "state": "running",
            "run_id": str(run_id) if run_id else None,
        },
        "logs": {
            str(kind): str(path)
            for kind, path in log_paths.items()
            if isinstance(kind, str) and isinstance(path, str) and path
        },
        "trading": {
            "mode": str(mode).upper(),
            "session_id": str(session_id) if session_id is not None else None,
            "session_started_at": session_started,
            "status": _json_safe(dict(trading_status)),
            "maintenance_active": bool(maintenance_active),
        },
        "market": {
            "feed_connected": broker_connected,
            "stream_running": stream_running,
            "quote_subscription_symbol_count": len(
                getattr(broker, "_quote_subscription_symbols", [])
                if isinstance(getattr(broker, "_quote_subscription_symbols", []), (list, tuple, set))
                else []
            ),
            "quote_subscription_symbols": _json_safe(
                list(getattr(broker, "_quote_subscription_symbols", []) or [])[:200]
            ),
            "subscription_error_count": max(
                0, _safe_int(getattr(broker, "_subscription_error_count", 0))
            ),
            "subscription_error_samples": _json_safe(
                list(getattr(broker, "_subscription_error_samples", []) or [])[-10:]
            ),

            # The exchange calendar/session-open flag is not yet exposed as an
            # authoritative runtime value; keep it explicitly unknown.
            "session_open": None,
            "selected_tickers": selected,
            "quote_count": len(quote_rows),
            "fresh_bbo_count": len(fresh_quotes),
            "quotes": quote_rows,
        },
        "storage": {
            "backend": str(storage_backend or "unknown"),
            "degraded": str(storage_backend or "").lower() == "fallback_aof",
        },
        "strategy": {
            "trade_flow_window_kind": "since_last_runtime_log_flush",
            "trade_flow_counts": _json_safe(dict(trade_flow_window)),
            "trade_flow_totals_kind": "since_paper_session_start",
            "trade_flow_totals": _json_safe(dict(trade_flow_totals or {})),
            "signal_evaluation_count": _safe_int((trade_flow_totals or {}).get("signal_evaluated")),
            "eligible_signal_count": _safe_int((trade_flow_totals or {}).get("signal_eligible")),
            "blocked_signal_count": _safe_int((trade_flow_totals or {}).get("signal_blocked")),
            "risk_blocked_count": _safe_int((trade_flow_totals or {}).get("risk_blocked")),
        },
        "execution": {
            "active_positions": _json_safe(active_positions[:200]),
            "closed_trades_recent": _json_safe(closed_trades[-30:]),
            "last_closed_trade_at": latest_closed_at,
            "balance": _json_safe(dict(balance)),
        },
        "risk": {
            "diagnostic_mode": bool(getattr(risk_manager, "paper_diagnostic_mode", False)),
            "loss_streak": max(0, _safe_int(getattr(risk_manager, "_loss_streak_count", 0))),
            "loss_streak_limit": _finite_number(getattr(risk_manager, "loss_streak_hard_stop", None)),
            "daily_loss_limit": _finite_number(getattr(risk_manager, "daily_loss_limit", None)),
            "daily_loss_limit_rub": _finite_number(
                float(getattr(risk_manager, "initial_deposit", 0.0) or 0.0)
                * float(getattr(risk_manager, "daily_loss_limit", 0.0) or 0.0)
            ),
            "daily_pnl": _finite_number(getattr(risk_manager, "_guardian_daily_pnl_rub", None)),
            "current_drawdown_pct": _finite_number(getattr(risk_manager, "current_drawdown_pct", None)),
            "max_drawdown_pct": _finite_number(getattr(risk_manager, "max_drawdown_pct", None)),
            "trading_block_reason": str(getattr(risk_manager, "_trading_block_reason", "") or "") or None,
            "trading_allowed": getattr(risk_manager, "_cached_trading_allowed", None),
        },
        "workers": {
            "market_queue_depth": int(queue_depth) if queue_depth is not None else None,
            "market_queue_capacity": int(queue_capacity) if queue_capacity is not None else None,
        },
    }


def build_guardian_protection_events(
    risk: Mapping[str, Any],
    trading_status: Mapping[str, Any],
    *,
    occurred_at: str | None = None,
) -> list[dict[str, Any]]:
    """Describe observed risk thresholds without changing the runtime entry gate."""
    stamp = occurred_at or datetime.now(timezone.utc).isoformat()
    events: list[dict[str, Any]] = []
    try:
        loss_streak = max(0, int(risk.get("loss_streak") or 0))
    except (TypeError, ValueError, OverflowError):
        loss_streak = 0
    for threshold in (3, 5):
        if loss_streak >= threshold:
            events.append({
                "event_type": "risk_protection_observed",
                "protection": f"loss_streak_{threshold}",
                "threshold": threshold,
                "observed_value": loss_streak,
                "occurred_at": stamp,
                "guardian_enforcement": "log_only",
                "runtime_entry_status": trading_status.get("status"),
                "runtime_block_reason": trading_status.get("block_reason"),
                "runtime_pause_remaining_seconds": trading_status.get("pause_remaining_seconds"),
            })
    raw_block_reason = trading_status.get("block_reason")
    runtime_block_reason = raw_block_reason if raw_block_reason not in (None, "") else None
    reason = str(raw_block_reason or "").upper()
    try:
        daily_pnl = float(risk.get("daily_pnl"))
        daily_limit_rub = float(risk.get("daily_loss_limit_rub"))
    except (TypeError, ValueError, OverflowError):
        daily_pnl = daily_limit_rub = float("nan")
    daily_limit_reached = (
        math.isfinite(daily_pnl) and math.isfinite(daily_limit_rub)
        and daily_limit_rub > 0.0 and daily_pnl <= -daily_limit_rub
    )
    if reason == "DAILY_LOSS_LIMIT" or daily_limit_reached:
        events.append({
            "event_type": "risk_protection_observed",
            "protection": "daily_loss_limit",
            "threshold": risk.get("daily_loss_limit_rub", risk.get("daily_loss_limit")),
            "observed_value": risk.get("daily_pnl"),
            "occurred_at": stamp,
            "guardian_enforcement": "log_only",
            "runtime_entry_status": trading_status.get("status"),
            "runtime_block_reason": runtime_block_reason,
        })
    try:
        drawdown = float(risk.get("current_drawdown_pct"))
        drawdown_limit = float(risk.get("max_drawdown_pct"))
    except (TypeError, ValueError, OverflowError):
        drawdown = drawdown_limit = float("nan")
    if math.isfinite(drawdown) and math.isfinite(drawdown_limit) and drawdown >= drawdown_limit:
        events.append({
            "event_type": "risk_protection_observed",
            "protection": "equity_drawdown",
            "threshold": drawdown_limit,
            "observed_value": drawdown,
            "occurred_at": stamp,
            "guardian_enforcement": "log_only",
            "runtime_entry_status": trading_status.get("status"),
            "runtime_block_reason": reason or None,
        })
    return events


def append_guardian_events(
    path: str | Path,
    events: list[Mapping[str, Any]],
    *,
    max_bytes: int = 10 * 1024 * 1024,
) -> int:
    """Append bounded diagnostic events and retain one rotated segment."""
    if not events:
        return 0
    target = Path(path).expanduser().resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    lines = []
    for event in events[:500]:
        if not isinstance(event, Mapping):
            continue
        safe = _json_safe(dict(event))
        if not isinstance(safe, dict) or not safe.get("event_type"):
            continue
        lines.append(json.dumps(safe, ensure_ascii=False, allow_nan=False, separators=(",", ":")))
    if not lines:
        return 0
    payload = "\n".join(lines) + "\n"
    encoded_size = len(payload.encode("utf-8"))
    limit = max(1024, int(max_bytes))
    if encoded_size > limit:
        raise ValueError("Guardian event batch exceeds configured size limit")
    if target.exists() and target.stat().st_size + encoded_size > limit:
        rotated = target.with_name(target.name + ".1")
        rotated.unlink(missing_ok=True)
        os.replace(target, rotated)
    with target.open("a", encoding="utf-8", newline="\n") as stream:
        stream.write(payload)
        stream.flush()
        os.fsync(stream.fileno())
    return len(lines)


def write_guardian_snapshot(path: str | Path, snapshot: Mapping[str, Any]) -> Path:
    """Atomically publish one complete JSON snapshot for a local read-only consumer."""
    target = Path(path).expanduser().resolve()
    target.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(
        _json_safe(dict(snapshot)), ensure_ascii=False, allow_nan=False, separators=(",", ":")
    )
    temporary_path: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w", encoding="utf-8", dir=target.parent,
            prefix=f".{target.name}.", suffix=".tmp", delete=False,
        ) as stream:
            temporary_path = stream.name
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary_path, target)
        temporary_path = None
    finally:
        if temporary_path:
            try:
                os.unlink(temporary_path)
            except OSError:
                pass
    return target



DEFAULT_GUARDIAN_TELEMETRY_PATH = "logs/telemetry.json"


def resolve_guardian_telemetry_path(
    project_root: str | Path,
    configured_path: str | Path | None = None,
) -> Path:
    """Resolve the single shared default/configured snapshot path."""
    root = Path(project_root).expanduser().resolve()
    raw_path = str(configured_path or DEFAULT_GUARDIAN_TELEMETRY_PATH).strip()
    candidate = Path(raw_path or DEFAULT_GUARDIAN_TELEMETRY_PATH).expanduser()
    return candidate.resolve() if candidate.is_absolute() else (root / candidate).resolve()
