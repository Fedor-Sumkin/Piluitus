"""Pure, defensive helpers shared by execution components."""
from __future__ import annotations

import math
from collections.abc import Mapping
from datetime import datetime, timezone, timedelta, time as datetime_time
from typing import Any, cast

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


