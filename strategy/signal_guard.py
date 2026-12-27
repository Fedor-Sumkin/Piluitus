"""Deterministic evidence gate for deterministic stock-signal candidate evaluation.

This module intentionally treats the Signal Engine as the deterministic candidate evaluator, not as
an authority on facts which were not measured by the quote stream.
"""
from __future__ import annotations

import math
import re
import time
from typing import Any

from config import get_parameter
from strategy.entry_confirmation import validate_m1_pullback_volume_override
from strategy.market_context import estimate_planned_trade_risk_reward, validate_entry_economics
from strategy.scalping_strategy import evaluate_scalping_candidate
from strategy.numeric_metrics import finite_number as _num

MIN_VOLUME_SPIKE = 1.5
MIN_TOP_SIZE_DROP_PCT = 50.0
MIN_SIZE_HISTORY_SAMPLES = 3
MAX_SPREAD_PCT = 0.50
MAX_SIZE_SIGNAL_AGE_SEC = 2.0
try:
    MAX_BAR_PATTERN_SIGNAL_AGE_SEC = max(2.0, float(str(get_parameter("PATTERN_SIGNAL_MAX_AGE_SEC", "15"))))
except (TypeError, ValueError):
    MAX_BAR_PATTERN_SIGNAL_AGE_SEC = 15.0
ALLOWED_BAR_PATTERNS = {
    "M1_RANGE_BREAKOUT_BUY", "M1_RANGE_BREAKOUT_SELL",
    "M1_EMA_PULLBACK_BUY", "M1_EMA_PULLBACK_SELL",
}


def _fresh_bar_pattern_direction(metrics: dict[str, Any]) -> str | None:
    """Return a supported 1m-pattern direction only while its trigger is fresh."""
    if _num(metrics, "bar_pattern_confirmed") < 0.5:
        return None
    name = str(metrics.get("bar_pattern_name", "") or "").strip().upper()
    if name not in ALLOWED_BAR_PATTERNS:
        return None
    required_flag = {
        "M1_RANGE_BREAKOUT_BUY": "bar_breakout_up",
        "M1_RANGE_BREAKOUT_SELL": "bar_breakout_down",
        "M1_EMA_PULLBACK_BUY": "bar_pullback_buy",
        "M1_EMA_PULLBACK_SELL": "bar_pullback_sell",
    }[name]
    if _num(metrics, required_flag) < 0.5:
        return None
    signal_at = _num(metrics, "_bar_pattern_signal_at_monotonic", -1.0)
    if signal_at <= 0.0:
        return None
    age = time.monotonic() - signal_at
    if age < -0.25 or age > MAX_BAR_PATTERN_SIGNAL_AGE_SEC:
        return None
    code = _num(metrics, "bar_pattern_direction_code")
    expected_direction = "BUY" if name.endswith("_BUY") else "SELL"
    if expected_direction == "BUY" and code >= 0.5:
        return "BUY"
    if expected_direction == "SELL" and code <= -0.5:
        return "SELL"
    return None



def fresh_bar_pattern_direction(metrics: dict[str, Any]) -> str | None:
    """Expose a supported, fresh closed-M1 trigger to the market-event pipeline."""
    if not isinstance(metrics, dict):
        return None
    return _fresh_bar_pattern_direction(metrics)


def is_entry_candidate_trigger(
    metrics: dict[str, Any],
    *,
    is_anomaly: bool = False,
    paper_mode: bool = False,
) -> bool:
    """Select the candidate source by execution mode.

    PAPER entries are strictly M1-pattern-led: an HFT anomaly may enrich the
    market context, but cannot create a candidate that the mandatory M1 gate
    will inevitably reject. LIVE retains the legacy anomaly trigger while also
    allowing a fresh, confirmed M1 pattern to start evaluation.
    """
    has_fresh_pattern = fresh_bar_pattern_direction(metrics) in {"BUY", "SELL"}
    if paper_mode:
        return has_fresh_pattern
    return bool(is_anomaly) or has_fresh_pattern


def validate_paper_m1_pattern(
    direction: str,
    metrics: dict[str, Any],
) -> tuple[bool, str]:
    """Require a fresh, same-direction closed M1 trigger for every PAPER entry.

    EMA trend is context only: it cannot replace a measured breakout/pullback.
    The distance is recalculated from the refreshed executable price after the
    signal result, so a signal cannot authorize a late chase.
    """
    side = str(direction or "").strip().upper()
    if side not in {"BUY", "SELL"}:
        return True, ""
    if not isinstance(metrics, dict):
        return False, f"PAPER {side} заблокирован: отсутствуют метрики M1-паттерна."

    pattern_name = str(metrics.get("bar_pattern_name") or "").strip().upper()
    signal_at = _num(metrics, "_bar_pattern_signal_at_monotonic", -1.0)
    pattern_direction = _fresh_bar_pattern_direction(metrics)
    if pattern_direction is None:
        if _num(metrics, "bar_pattern_confirmed") >= 0.5 and signal_at > 0.0:
            age = time.monotonic() - signal_at
            if age > MAX_BAR_PATTERN_SIGNAL_AGE_SEC:
                detail = f"сигнал устарел ({age:.2f}s > {MAX_BAR_PATTERN_SIGNAL_AGE_SEC:.2f}s)"
            else:
                detail = "тип, направление или подтверждение свечи некорректны"
        else:
            detail = "нет свежего подтверждённого закрытого M1-паттерна"
        return False, (
            f"PAPER {side} заблокирован: {detail}; "
            "EMA-тренд и импульс не заменяют M1 breakout/pullback."
        )
    if pattern_direction != side:
        return False, (
            f"PAPER {side} заблокирован: M1-паттерн {pattern_name} "
            f"подтверждает противоположное направление {pattern_direction}."
        )

    try:
        minimum_quality = float(str(get_parameter("M1_MIN_PATTERN_QUALITY_SCORE", "45")))
    except (TypeError, ValueError, OverflowError):
        minimum_quality = 45.0
    if not math.isfinite(minimum_quality) or not 0.0 <= minimum_quality <= 100.0:
        return False, "PAPER-вход заблокирован: некорректный минимум качества M1-паттерна."
    quality = _num(metrics, "bar_pattern_quality_score", -1.0)
    if quality < minimum_quality:
        return False, (
            f"PAPER {side} заблокирован: качество M1-паттерна недостаточно "
            f"(score={quality:.1f}, минимум={minimum_quality:.1f})."
        )

    signal_close = _num(metrics, "bar_pattern_signal_close", math.nan)
    current_price = _num(
        metrics, "current_price", _num(metrics, "price", math.nan)
    )
    # Measure distance against the executable side, not a last-trade/mid proxy.
    executable_price = _num(metrics, "ask" if side == "BUY" else "bid", math.nan)
    if not math.isfinite(executable_price) or executable_price <= 0.0:
        executable_price = current_price
    invalidation_price = _num(metrics, "bar_pattern_invalidation_price", math.nan)
    if math.isfinite(invalidation_price) and invalidation_price > 0.0:
        invalidated = (
            side == "BUY" and executable_price <= invalidation_price
        ) or (
            side == "SELL" and executable_price >= invalidation_price
        )
        if invalidated:
            return False, (
                f"PAPER {side} заблокирован: цена вернулась за уровень отмены "
                f"M1-паттерна ({executable_price:.6f} против {invalidation_price:.6f})."
            )

    atr = _num(metrics, "bar_atr", math.nan)
    if (
        not math.isfinite(signal_close) or signal_close <= 0.0
        or not math.isfinite(executable_price) or executable_price <= 0.0
        or not math.isfinite(atr) or atr <= 0.0
    ):
        return False, (
            f"PAPER {side} заблокирован: невозможно перепроверить расстояние "
            "от текущей цены до сигнальной M1-свечи."
        )

    try:
        max_gap_atr = float(str(get_parameter("PATTERN_MAX_ENTRY_GAP_ATR", "0.35")))
    except (TypeError, ValueError, OverflowError):
        max_gap_atr = 0.35
    if not math.isfinite(max_gap_atr) or max_gap_atr <= 0.0:
        max_gap_atr = 0.35
    max_gap_atr = min(2.0, max(0.05, max_gap_atr))
    entry_gap_atr = abs(executable_price - signal_close) / atr
    signal_age = time.monotonic() - signal_at
    metrics["bar_pattern_signal_age_sec"] = round(signal_age, 3)
    metrics["bar_pattern_entry_gap_atr"] = round(entry_gap_atr, 4)
    if entry_gap_atr > max_gap_atr + 1e-12:
        return False, (
            f"PAPER {side} заблокирован: цена ушла от закрытия сигнальной M1-свечи "
            f"на {entry_gap_atr:.3f} ATR; максимум={max_gap_atr:.2f} ATR."
        )

    return True, (
        f"Свежий M1-паттерн {pattern_name} подтверждён: "
        f"quality={quality:.1f}, age={signal_age:.2f}s, gap={entry_gap_atr:.3f} ATR."
    )


def validate_atr_readiness(metrics: dict[str, Any]) -> tuple[bool, str]:
    """Check that a valid completed-M1 ATR exists before running deterministic signal evaluation."""
    try:
        min_periods = min(14, max(2, int(str(get_parameter("ATR_MIN_PERIODS", "5")))))
    except (TypeError, ValueError):
        min_periods = 5
    atr = _num(metrics, "bar_atr")
    periods = max(0, int(_num(metrics, "bar_atr_periods")))
    age = _num(metrics, "bar_atr_age_sec", -1.0)
    try:
        max_age = float(str(get_parameter("ATR_MAX_AGE_SEC", "120")))
    except (TypeError, ValueError, OverflowError):
        max_age = 120.0
    if not math.isfinite(max_age) or max_age <= 0.0:
        max_age = 120.0
    if not math.isfinite(atr) or atr <= 0.0 or periods < min_periods:
        return False, (
            f"Недостаточно закрытых M1-диапазонов для ATR: {periods}/{min_periods}; "
            "кандидат не прошёл предварительную проверку."
        )
    if age < 0.0 or age > max_age:
        age_label = "неизвестен" if age < 0.0 else f"{age:.1f}s"
        return False, (
            f"История ATR устарела: возраст последней закрытой M1-свечи={age_label}; "
            f"лимит {max_age:.0f}s. Кандидат не прошёл предварительную проверку."
        )
    return True, "Достаточная и актуальная M1-история для расчёта ATR подтверждена."


def classify_direction_evidence(direction: str, metrics: dict[str, Any]) -> str:
    """Classify price-momentum/VWAP evidence without treating neutral VWAP as a veto."""
    side = str(direction or "").strip().upper()
    if side not in {"BUY", "SELL"} or not isinstance(metrics, dict):
        return "UNAVAILABLE"
    if "price_change_pct" not in metrics or "price_vs_vwap_pct" not in metrics:
        return "UNAVAILABLE"
    momentum = _num(metrics, "price_change_pct", float("nan"))
    vs_vwap = _num(metrics, "price_vs_vwap_pct", float("nan"))
    if not math.isfinite(momentum) or not math.isfinite(vs_vwap):
        return "UNAVAILABLE"
    try:
        momentum_band = max(0.0, float(str(get_parameter("DIRECTION_MOMENTUM_NEUTRAL_PCT", "0.01"))))
        vwap_band = max(0.0, float(str(get_parameter("DIRECTION_VWAP_NEUTRAL_PCT", "0.03"))))
    except (TypeError, ValueError, OverflowError):
        momentum_band, vwap_band = 0.01, 0.03
    sign = 1.0 if side == "BUY" else -1.0
    signed_momentum = momentum * sign
    signed_vwap = vs_vwap * sign
    if signed_momentum < -momentum_band or signed_vwap < -vwap_band:
        return "OPPOSITE"
    if signed_momentum > momentum_band and signed_vwap > vwap_band:
        return "ALIGNED"
    if signed_momentum >= -momentum_band and signed_vwap >= -vwap_band:
        return "NEUTRAL"
    return "UNAVAILABLE"


def infer_candidate_direction(metrics: dict[str, Any]) -> str | None:
    """Use a fresh, closed 1m pattern first; otherwise use momentum + VWAP.

    This stage proposes a direction only. Spread, quote freshness, relative
    last-trade size, risk, capital and execution guards remain independent.
    """
    if not isinstance(metrics, dict):
        return None
    pattern_direction = _fresh_bar_pattern_direction(metrics)
    change = _num(metrics, "price_change_pct", 0.0)
    if pattern_direction in {"BUY", "SELL"}:
        return (
            pattern_direction
            if classify_direction_evidence(pattern_direction, metrics) in {"ALIGNED", "NEUTRAL"}
            else None
        )
    try:
        momentum_band = max(
            0.0, float(str(get_parameter("DIRECTION_MOMENTUM_NEUTRAL_PCT", "0.01")))
        )
    except (TypeError, ValueError, OverflowError):
        momentum_band = 0.01
    if change > momentum_band:
        return "BUY" if classify_direction_evidence("BUY", metrics) in {"ALIGNED", "NEUTRAL"} else None
    if change < -momentum_band:
        return "SELL" if classify_direction_evidence("SELL", metrics) in {"ALIGNED", "NEUTRAL"} else None
    return None


def validate_spread_to_atr(
    metrics: dict[str, Any],
    *,
    spread_pct: float | None = None,
    atr_value: float | None = None,
    reference_price: float | None = None,
    require_atr: bool = False,
    max_ratio: float | None = None,
) -> tuple[bool, str]:
    """Enforce the configured spread/ATR ceiling using measured values.

    Spread and ATR are both converted to percentages. Execution callers supply
    the fresh BBO spread, captured ATR and current mid-price; pre-signal callers use
    the market snapshot. Missing ATR is handled by the separate readiness gate.
    """
    try:
        limit = float(
            max_ratio if max_ratio is not None
            else str(get_parameter("MAX_SPREAD_TO_ATR_RATIO", "0.50"))
        )
    except (TypeError, ValueError, OverflowError):
        limit = 0.50
    if not math.isfinite(limit) or limit <= 0.0:
        limit = 0.50
    limit = min(2.0, max(0.05, limit))

    try:
        spread = float(spread_pct) if spread_pct is not None else _num(metrics, "spread_pct", -1.0)
        atr = float(atr_value) if atr_value is not None else _num(metrics, "bar_atr", 0.0)
        price = float(reference_price) if reference_price is not None else _num(
            metrics, "current_price", _num(metrics, "price", 0.0)
        )
    except (TypeError, ValueError, OverflowError):
        return False, "Метрики Spread/ATR содержат некорректные значения; вход заблокирован."
    if not math.isfinite(spread) or spread < 0.0:
        return False, "Спред для проверки Spread/ATR отсутствует или некорректен; вход заблокирован."
    if not math.isfinite(atr) or atr <= 0.0:
        if require_atr:
            return False, "ATR для проверки Spread/ATR отсутствует; вход заблокирован."
        return True, "Spread/ATR будет проверен после подтверждения готовности ATR."
    atr_pct = (atr / price * 100.0) if math.isfinite(price) and price > 0.0 else _num(metrics, "bar_atr_pct", 0.0)
    if not math.isfinite(atr_pct) or atr_pct <= 0.0:
        return False, "Цена или процентный ATR для проверки Spread/ATR отсутствуют; вход заблокирован."

    if require_atr:
        try:
            min_periods = min(14, max(2, int(str(get_parameter("ATR_MIN_PERIODS", "5")))))
        except (TypeError, ValueError, OverflowError):
            min_periods = 5
        periods = max(0, int(_num(metrics, "bar_atr_periods", 0.0)))
        if atr <= 0.0 or periods < min_periods:
            return False, f"Недостаточно истории ATR для исполнения: {periods}/{min_periods}; вход заблокирован."
        age = _num(metrics, "bar_atr_age_sec", -1.0)
        try:
            max_age = max(1.0, float(str(get_parameter("ATR_MAX_AGE_SEC", "120"))))
        except (TypeError, ValueError, OverflowError):
            max_age = 120.0
        if age < 0.0 or age > max_age:
            return False, f"История ATR устарела перед исполнением: age={age:.1f}s; лимит={max_age:.1f}s."

    ratio = spread / atr_pct
    if not math.isfinite(ratio) or ratio > limit + 1e-12:
        return False, (
            f"Spread/ATR превышает лимит: ratio={ratio:.3f}, "
            f"спред={spread:.4f}%, ATR={atr_pct:.4f}%, предел={limit:.2f}; вход заблокирован."
        )
    return True, f"Spread/ATR пройден: ratio={ratio:.3f} при лимите {limit:.2f}."


def _paper_m1_queue_conflict(direction: str, metrics: dict[str, Any]) -> str | None:
    """Reject PAPER entries against a confirmed opposite M1 trend or persistent queue."""
    side = str(direction or "").strip().upper()
    if side not in {"BUY", "SELL"} or not isinstance(metrics, dict):
        return None

    # Native screener fields and the equivalent legacy signal diagnostic aliases.
    trend_up = max(_num(metrics, "bar_trend_up", 0.0), _num(metrics, "m1_trend_up", 0.0))
    trend_down = max(_num(metrics, "bar_trend_down", 0.0), _num(metrics, "m1_trend_down", 0.0))
    up_confirmed = trend_up >= 0.5
    down_confirmed = trend_down >= 0.5
    if up_confirmed and down_confirmed:
        return (
            f"PAPER {side} заблокирован: M1-тренд противоречив "
            f"(up={trend_up:.0f}, down={trend_down:.0f}); направление не подтверждено."
        )
    pattern_direction = _fresh_bar_pattern_direction(metrics)
    if side == "BUY" and down_confirmed and pattern_direction != "BUY":
        return (
            f"PAPER BUY заблокирован: подтверждён встречный M1-тренд вниз "
            f"(bar_trend_down={trend_down:.0f}); исключение допускается только "
            "при свежем подтверждённом M1 BUY breakout/pullback-паттерне."
        )
    if side == "SELL" and up_confirmed and pattern_direction != "SELL":
        return (
            f"PAPER SELL заблокирован: подтверждён встречный M1-тренд вверх "
            f"(bar_trend_up={trend_up:.0f}); исключение допускается только "
            "при свежем подтверждённом M1 SELL breakout/pullback-паттерне."
        )

    # Queue imbalance is a veto only when book data is fresh and statistically
    # usable; a few isolated deltas or stale history are not treated as evidence.
    if (
        _num(metrics, "queue_imbalance_5s_available", 0.0) < 0.5
        or _num(metrics, "queue_imbalance_available", 0.0) < 0.5
        or _num(metrics, "order_book_valid", 0.0) < 0.5
    ):
        return None
    queue_age = _num(metrics, "queue_imbalance_5s_age_sec", -1.0)
    queue_coverage = _num(metrics, "queue_imbalance_5s_coverage_sec", 0.0)
    queue_samples = _num(metrics, "queue_imbalance_5s_samples", 0.0)
    max_age = min(5.0, max(0.25, _num(metrics, "bbo_max_age_sec", 2.0)))
    if (
        not math.isfinite(queue_age) or queue_age < 0.0 or queue_age > max_age
        or queue_coverage < 3.0 or queue_samples < 5.0
    ):
        return None
    queue = _num(metrics, "queue_imbalance_5s", math.nan)
    if not math.isfinite(queue):
        return None
    try:
        threshold = float(str(get_parameter("PAPER_OPPOSING_QUEUE_THRESHOLD", "0.15")))
    except (TypeError, ValueError, OverflowError):
        threshold = 0.15
    if not math.isfinite(threshold):
        threshold = 0.15
    threshold = min(0.75, max(0.05, threshold))

    if side == "BUY" and queue <= -threshold:
        return (
            "PAPER BUY заблокирован: устойчивый встречный дисбаланс стакана "
            f"(queue_imbalance_5s={queue:+.3f}, порог=-{threshold:.2f}, "
            f"coverage={queue_coverage:.2f}s, samples={queue_samples:.0f}, age={queue_age:.2f}s)."
        )
    if side == "SELL" and queue >= threshold:
        return (
            "PAPER SELL заблокирован: устойчивый встречный дисбаланс стакана "
            f"(queue_imbalance_5s={queue:+.3f}, порог=+{threshold:.2f}, "
            f"coverage={queue_coverage:.2f}s, samples={queue_samples:.0f}, age={queue_age:.2f}s)."
        )
    return None


def validate_paper_directional_quality(
    direction: str,
    metrics: dict[str, Any],
    *,
    paper_mode: bool | None = None,
    pre_signal_evaluation: bool = False,
) -> tuple[bool, str]:
    """Apply PAPER direction checks with separate analytical and execution stages.

    PRE-SIGNAL requires a fresh same-side M1 setup, fresh measured trade data and
    no strong opposing evidence. Strong directional flow is required only by
    the final execution-stage check after the signal decision.
    """
    side = str(direction or "").strip().upper()
    if side not in {"BUY", "SELL"}:
        return False, "PAPER directional quality requires BUY or SELL."

    if paper_mode is None:
        paper_mode = str(str(get_parameter("PAPER_TRADING", "True"))).strip().lower() in {
            "1", "true", "yes", "on",
        }
    if not paper_mode:
        return True, ""

    strict_key = f"PILUITUS_PAPER_{side}_STRICT_GATE"
    enabled = str(get_parameter(strict_key.replace("PILUITUS_PAPER_", "PAPER_"), "true")).strip().lower() not in {
        "0", "false", "no", "off", "disabled",
    }
    if not enabled:
        return True, ""

    direction_state = classify_direction_evidence(side, metrics)

    if pre_signal_evaluation:
        if direction_state in {"OPPOSITE", "UNAVAILABLE"}:
            state_label = "встречное" if direction_state == "OPPOSITE" else "недоступное"
            return False, (
                f"PAPER {side} не прошёл предварительную проверку: направленное подтверждение "
                f"цены/VWAP {state_label}."
            )
        microstructure_conflict = _paper_m1_queue_conflict(side, metrics)
        if microstructure_conflict:
            return False, microstructure_conflict
        if _num(metrics, "trade_data_ready") < 0.5:
            return False, (
                f"PAPER {side} не прошёл предварительную проверку: поток уникальных INSTRUMENT_TRADES "
                "ещё не готов."
            )
        flow_age = _num(metrics, "trade_metrics_age_sec", -1.0)
        if flow_age < 0.0 or flow_age > 5.0:
            return False, (
                f"PAPER {side} не прошёл предварительную проверку: поток сделок устарел "
                f"({flow_age:.2f}s; лимит 5.00s)."
            )
        if "trade_flow_ready" in metrics:
            if _num(metrics, "trade_flow_ready") < 0.5:
                return False, (
                    f"PAPER {side} не прошёл предварительную проверку: недостаточно надёжной "
                    "классификации стороны агрессора."
                )
            try:
                pre_signal_min_count = int(float(
                    str(get_parameter("PRE_SIGNAL_MIN_KNOWN_TRADES_30S", "5"))
                ))
            except (TypeError, ValueError, OverflowError):
                pre_signal_min_count = 5
            pre_signal_min_count = min(100, max(3, pre_signal_min_count))
            provider_min = int(max(
                1.0, _num(metrics, "trade_flow_min_known_trades_30s", 3.0)
            ))
            known_count_value = _num(metrics, "trade_flow_known_trade_count_30s", math.nan)
            known_share = _num(metrics, "trade_flow_known_volume_share_30s", math.nan)
            provider_share = _num(metrics, "trade_flow_min_known_volume_share", 0.50)
            required_share = min(
                1.0, max(0.50, provider_share if math.isfinite(provider_share) else 0.50)
            )
            if (
                not math.isfinite(known_count_value)
                or known_count_value < max(pre_signal_min_count, provider_min)
                or not math.isfinite(known_share)
                or known_share < required_share
            ):
                count_text = (
                    f"{known_count_value:.0f}" if math.isfinite(known_count_value) else "н/д"
                )
                share_text = (
                    f"{known_share:.0%}" if math.isfinite(known_share) else "н/д"
                )
                return False, (
                    f"PAPER {side} не прошёл предварительную проверку: недостаточная выборка агрессорного "
                    f"потока (known={count_text}/{max(pre_signal_min_count, provider_min)}, "
                    f"known_volume_share={share_text}; минимум={required_share:.0%})."
                )
        flow = _num(metrics, "trade_flow_imbalance_30s", math.nan)
        signed_flow = flow if side == "BUY" else -flow
        try:
            max_opposing_flow = float(str(get_parameter("PRE_SIGNAL_MAX_OPPOSING_FLOW_IMBALANCE", "0.15")))
        except (TypeError, ValueError, OverflowError):
            max_opposing_flow = 0.15
        if not math.isfinite(max_opposing_flow):
            max_opposing_flow = 0.15
        max_opposing_flow = min(0.75, max(0.05, max_opposing_flow))
        if not math.isfinite(signed_flow):
            return False, f"PAPER {side} не прошёл предварительную проверку: дисбаланс агрессора недоступен."
        if signed_flow <= -max_opposing_flow:
            return False, (
                f"PAPER {side} не прошёл предварительную проверку: агрессивный поток сильно "
                f"направлен против кандидата (signed_flow={signed_flow:.3f}; "
                f"порог=-{max_opposing_flow:.2f})."
            )
        return True, (
            f"PAPER {side} прошёл предварительную аналитическую проверку: "
            f"direction={direction_state}, signed_flow={signed_flow:.3f}, "
            f"age={flow_age:.2f}s; торговый допуск проверяется отдельно после Signal Engine."
        )

    direction_support = "цена и VWAP согласованы"
    if direction_state == "NEUTRAL":
        try:
            momentum_band = max(
                0.0,
                float(str(get_parameter("DIRECTION_MOMENTUM_NEUTRAL_PCT", "0.01"))),
            )
        except (TypeError, ValueError, OverflowError):
            momentum_band = 0.01
        signed_momentum = _num(metrics, "price_change_pct", math.nan) * (
            1.0 if side == "BUY" else -1.0
        )
        if math.isfinite(signed_momentum) and signed_momentum > momentum_band:
            direction_support = "независимый направленный импульс цены при нейтральном VWAP"
        else:
            pattern_direction = _fresh_bar_pattern_direction(metrics)
            try:
                neutral_pattern_enabled = str(get_parameter("PAPER_M1_NEUTRAL_VWAP_ENABLED", "true")).strip().lower() not in {"0", "false", "no", "off", "disabled"}
                minimum_pattern_quality = float(str(get_parameter("PAPER_M1_NEUTRAL_VWAP_MIN_QUALITY_SCORE", "70")))
                minimum_pattern_flow = float(str(get_parameter("PAPER_M1_NEUTRAL_VWAP_MIN_FLOW_IMBALANCE", "0.20")))
            except (TypeError, ValueError, OverflowError):
                neutral_pattern_enabled = True
                minimum_pattern_quality = 70.0
                minimum_pattern_flow = 0.20
            if not math.isfinite(minimum_pattern_quality):
                minimum_pattern_quality = 70.0
            if not math.isfinite(minimum_pattern_flow):
                minimum_pattern_flow = 0.20
            minimum_pattern_quality = min(95.0, max(50.0, minimum_pattern_quality))
            minimum_pattern_flow = min(0.75, max(0.10, minimum_pattern_flow))
            pattern_quality = _num(metrics, "bar_pattern_quality_score", 0.0)
            flow_age = _num(metrics, "trade_metrics_age_sec", -1.0)
            flow_ready = _num(metrics, "trade_data_ready", 0.0) >= 0.5
            flow_value = _num(metrics, "trade_flow_imbalance_30s", math.nan)
            signed_flow = flow_value * (1.0 if side == "BUY" else -1.0)
            neutral_pattern_confirmed = (
                neutral_pattern_enabled
                and pattern_direction == side
                and pattern_quality >= minimum_pattern_quality
                and flow_ready
                and 0.0 <= flow_age <= 5.0
                and math.isfinite(signed_flow)
                and signed_flow >= minimum_pattern_flow
            )
            if neutral_pattern_confirmed:
                direction_support = (
                    "свежий M1-паттерн высокого качества и подтверждённый агрессивный поток "
                    "при нейтральном VWAP"
                )
            else:
                pattern_note = (
                    " M1-паттерн подтверждает только сетап и не заменяет ценовой импульс."
                    if pattern_direction == side else ""
                )
                momentum_text = (
                    f"{signed_momentum:.4f}%"
                    if math.isfinite(signed_momentum) else "недоступен"
                )
                return False, (
                    f"PAPER {side} заблокирован: при нейтральном VWAP необходим "
                    f"самостоятельный импульс цены либо свежий M1-паттерн "
                    f"(качество≥{minimum_pattern_quality:.0f}) вместе с агрессивным потоком "
                    f"(imbalance≥{minimum_pattern_flow:.2f}, возраст≤5s); "
                    f"price_change={momentum_text}, pattern_quality={pattern_quality:.1f}, "
                    f"flow={signed_flow:.3f}, flow_age={flow_age:.2f}s."
                    f"{pattern_note}"
                )
    elif direction_state != "ALIGNED":
        state_label = "встречное" if direction_state == "OPPOSITE" else "недоступное"
        return False, (
            f"PAPER {side} заблокирован: {state_label} направленное подтверждение "
            "цены/VWAP не допускает открытие позиции."
        )

    microstructure_conflict = _paper_m1_queue_conflict(side, metrics)
    if microstructure_conflict:
        return False, microstructure_conflict

    if _num(metrics, "trade_data_ready") < 0.5:
        participant = "покупателей" if side == "BUY" else "продавцов"
        return False, (
            f"PAPER {side} заблокирован: поток сделок не готов для подтверждения "
            f"агрессивного потока {participant}."
        )

    # New screener payloads distinguish a usable directional aggressor sample
    # from a generally warmed-up trade stream. A ready flag alone is insufficient:
    # small classified samples can produce extreme, unstable imbalance values.
    if "trade_flow_ready" in metrics and _num(metrics, "trade_flow_ready") < 0.5:
        known_count = int(max(0.0, _num(metrics, "trade_flow_known_trade_count_30s")))
        known_share = _num(metrics, "trade_flow_known_volume_share_30s")
        share_text = f"{known_share:.0%}" if math.isfinite(known_share) else "н/д"
        required_count = int(max(1.0, _num(metrics, "trade_flow_min_known_trades_30s", 3.0)))
        required_share = _num(metrics, "trade_flow_min_known_volume_share", 0.50)
        return False, (
            f"PAPER {side} заблокирован: недостаточно данных о стороне агрессора "
            f"за 30s (известных сделок={known_count}/{required_count}, "
            f"доля известного объёма={share_text}, минимум={required_share:.0%}); "
            "нейтральный дисбаланс не считается подтверждением."
        )
    elif "trade_flow_ready" in metrics:
        try:
            configured_min = int(float(str(get_parameter("PAPER_MIN_KNOWN_TRADES_30S", "10"))))
        except (TypeError, ValueError, OverflowError):
            configured_min = 10
        configured_min = min(100, max(3, configured_min))
        provider_min = int(max(
            1.0, _num(metrics, "trade_flow_min_known_trades_30s", 3.0)
        ))
        required_count = max(configured_min, provider_min)
        known_count_value = _num(metrics, "trade_flow_known_trade_count_30s", math.nan)
        known_count = (
            int(max(0.0, known_count_value))
            if math.isfinite(known_count_value) else 0
        )
        known_share = _num(metrics, "trade_flow_known_volume_share_30s", math.nan)
        provider_share = _num(metrics, "trade_flow_min_known_volume_share", 0.50)
        required_share = min(1.0, max(0.50, provider_share if math.isfinite(provider_share) else 0.50))
        share_text = f"{known_share:.0%}" if math.isfinite(known_share) else "н/д"
        if (
            not math.isfinite(known_count_value)
            or known_count < required_count
            or not math.isfinite(known_share)
            or known_share < required_share
        ):
            return False, (
                f"PAPER {side} заблокирован: недостаточная выборка агрессорного потока "
                f"за 30s (известных сделок={known_count}/{required_count}, "
                f"доля известного объёма={share_text}, минимум={required_share:.0%}); "
                "экстремальный imbalance на малой выборке не считается надёжным."
            )

    flow_age = _num(metrics, "trade_metrics_age_sec", -1.0)
    if flow_age < 0.0 or flow_age > 5.0:
        return False, (
            f"PAPER {side} заблокирован: поток сделок устарел "
            f"({flow_age:.2f}s; лимит 5.00s)."
        )

    flow = _num(metrics, "trade_flow_imbalance_30s", math.nan)
    minimum_key = f"PILUITUS_PAPER_{side}_MIN_FLOW_IMBALANCE"
    default_minimum = 0.10
    try:
        minimum_flow = float(get_parameter(minimum_key.replace("PILUITUS_PAPER_", "PAPER_"), default_minimum))
    except (TypeError, ValueError, OverflowError):
        minimum_flow = default_minimum
    if not math.isfinite(minimum_flow):
        minimum_flow = default_minimum
    minimum_flow = min(0.75, max(0.05, minimum_flow))

    flow_supports_side = (
        math.isfinite(flow) and flow >= minimum_flow
        if side == "BUY"
        else math.isfinite(flow) and flow <= -minimum_flow
    )
    if not flow_supports_side:
        flow_text = f"{flow:.3f}" if math.isfinite(flow) else "недоступен"
        operator = ">=" if side == "BUY" else "<="
        required_flow = minimum_flow if side == "BUY" else -minimum_flow
        participant = "покупателей" if side == "BUY" else "продавцов"
        return False, (
            f"PAPER {side} заблокирован: недостаточно подтверждённого агрессивного "
            f"потока {participant} (imbalance_30s={flow_text}; "
            f"требуется {operator} {required_flow:.2f})."
        )

    return True, (
        f"PAPER {side} прошёл строгую проверку: {direction_support}, "
        f"trade_flow_imbalance_30s={flow:.3f}, возраст={flow_age:.2f}s."
    )


def validate_paper_sell_quality(
    metrics: dict[str, Any],
    *,
    paper_mode: bool | None = None,
) -> tuple[bool, str]:
    """Backward-compatible SELL-only wrapper for the mirrored PAPER quality gate."""
    return validate_paper_directional_quality("SELL", metrics, paper_mode=paper_mode)


def validate_signal_evidence(
    decision: str,
    metrics: dict[str, Any],
    *,
    pre_signal_evaluation: bool = False,
    paper_mode: bool = False,
) -> tuple[bool, str]:
    """Validate independent entry evidence; top-size depletion is supporting, not mandatory.

    Required: signed price/VWAP alignment (or a fresh matching M1 pattern), volume
    spike, coherent fresh BBO and bounded spread. Best-quote depletion is retained
    as an optional strengthening metric because a single top-level size change is
    not a reliable proxy for the full order book.
    """
    decision = str(decision or "HOLD").strip().upper()
    if decision not in {"BUY", "SELL"}:
        return True, ""
    if not isinstance(metrics, dict):
        return False, "Нет структурированных рыночных метрик; вход заблокирован."

    required_common = (
        "price_change_pct", "price_vs_vwap_pct", "volume_spike", "spread_pct",
        "spread_available", "bid_ask_available",
    )
    missing = [key for key in required_common if key not in metrics]
    if missing:
        return False, "Нет обязательных метрик направления/спреда; вход заблокирован."
    if _num(metrics, "spread_available") < 0.5 or _num(metrics, "bid_ask_available") < 0.5:
        bid_age = _num(metrics, "bid_quote_age_sec", -1.0)
        ask_age = _num(metrics, "ask_quote_age_sec", -1.0)
        bbo_age = _num(metrics, "bbo_age_sec", _num(metrics, "bid_ask_age_sec", -1.0))
        max_age = _num(metrics, "bbo_max_age_sec", 2.0)
        if bid_age >= 0.0 or ask_age >= 0.0 or bbo_age >= 0.0:
            bid_label = f"{bid_age:.2f}s" if bid_age >= 0.0 else "нет"
            ask_label = f"{ask_age:.2f}s" if ask_age >= 0.0 else "нет"
            bbo_label = f"{bbo_age:.2f}s" if bbo_age >= 0.0 else "нет"
            bid_level_age = _num(metrics, "bid_level_change_age_sec", -1.0)
            ask_level_age = _num(metrics, "ask_level_change_age_sec", -1.0)
            level_detail = ""
            if bid_level_age >= 0.0 or ask_level_age >= 0.0:
                bid_level_label = f"{bid_level_age:.2f}s" if bid_level_age >= 0.0 else "нет"
                ask_level_label = f"{ask_level_age:.2f}s" if ask_level_age >= 0.0 else "нет"
                level_detail = f"; последнее изменение уровня bid={bid_level_label}, ask={ask_level_label}"
            return False, (
                f"Bid/Ask не подтверждены потоком: возраст подтверждения BBO={bbo_label}; "
                f"возраст подтверждения сторон bid={bid_label}, ask={ask_label}{level_detail}; "
                f"лимит BBO {max_age:.2f}s. Вход заблокирован."
            )
        return False, "Bid/Ask отсутствуют в потоке; вход заблокирован."

    spread_pct = _num(metrics, "spread_pct", -1.0)
    if spread_pct < 0.0 or spread_pct > MAX_SPREAD_PCT:
        return False, f"Спред не проходит фильтр: {spread_pct:.3f}% при лимите {MAX_SPREAD_PCT:.2f}%."
    pre_signal_spread_limit: float | None = None
    if pre_signal_evaluation:
        try:
            pre_signal_spread_limit = float(str(get_parameter("PRE_SIGNAL_ANALYSIS_MAX_SPREAD_TO_ATR_RATIO", "1.00")))
        except (TypeError, ValueError, OverflowError):
            return False, "Некорректен аналитический лимит PRE-SIGNAL Spread/ATR."
        if not math.isfinite(pre_signal_spread_limit) or pre_signal_spread_limit <= 0.0:
            return False, "Аналитический лимит PRE-SIGNAL Spread/ATR должен быть положительным."
        # Analysis-only ceiling. Post-signal execution independently applies the final limit.
        pre_signal_spread_limit = min(2.0, max(0.05, pre_signal_spread_limit))
    spread_atr_ok, spread_atr_reason = validate_spread_to_atr(
        metrics, max_ratio=pre_signal_spread_limit
    )
    if not spread_atr_ok:
        return False, spread_atr_reason

    if _num(metrics, "trade_data_mode", 0.0) >= 0.5:
        if _num(metrics, "trade_data_ready", 0.0) < 0.5:
            return False, "Нет готового потока уникальных INSTRUMENT_TRADES; вход заблокирован."
        trade_age = _num(metrics, "trade_metrics_age_sec", -1.0)
        if trade_age < 0.0 or trade_age > 5.0:
            return False, f"Поток сделок устарел: age={trade_age:.2f}s; лимит 5.00s."
    volume_spike = _num(metrics, "volume_spike")
    if pre_signal_evaluation:
        try:
            minimum_volume_spike = float(str(get_parameter("PRE_SIGNAL_ANALYSIS_MIN_VOLUME_SPIKE", "0.50")))
        except (TypeError, ValueError, OverflowError):
            return False, "Некорректный аналитический минимум объёмного импульса PRE-SIGNAL."
        if not math.isfinite(minimum_volume_spike) or minimum_volume_spike <= 0.0:
            return False, "Аналитический минимум объёмного импульса PRE-SIGNAL должен быть положительным."
        minimum_volume_spike = min(1.50, max(0.10, minimum_volume_spike))
        if volume_spike < minimum_volume_spike:
            return False, (
                f"Объём сделок слишком мал даже для аналитической оценки сигнала: "
                f"{volume_spike:.2f}× при минимуме {minimum_volume_spike:.2f}×."
            )
        volume_confirmation = "ANALYSIS_ONLY_VOLUME"
    else:
        minimum_volume_spike = MIN_VOLUME_SPIKE
        volume_confirmation = "VOLUME_IMPULSE"
        if volume_spike < minimum_volume_spike:
            pullback_ok, pullback_reason = (
                validate_m1_pullback_volume_override(decision, metrics)
                if paper_mode else (False, "PAPER_PULLBACK_OVERRIDE_NOT_APPLICABLE")
            )
            if not pullback_ok:
                return False, (
                    f"Объём сделок за последние 5 секунд относительно среднего 5-секундного "
                    f"объёма за предыдущие 55 секунд недостаточен: {volume_spike:.2f}× "
                    f"при минимуме {minimum_volume_spike:.2f}×; "
                    f"узкое исключение M1 pullback не подтверждено ({pullback_reason})."
                )
            volume_confirmation = "M1_PULLBACK_CONFLUENCE"
    metrics["entry_volume_confirmation_mode"] = volume_confirmation

    pattern_direction = _fresh_bar_pattern_direction(metrics)
    if pattern_direction is not None:
        if pattern_direction != decision:
            return False, (
                f"Направление свежего 1-минутного паттерна {pattern_direction} "
                f"не совпадает с решением {decision}."
            )
        direction_state = classify_direction_evidence(decision, metrics)
        if direction_state == "OPPOSITE":
            return False, (
                f"{decision} по M1-паттерну заблокирован: измеряемые данные показывают "
                "сильное встречное движение."
            )
        if direction_state == "UNAVAILABLE":
            return False, "Недостаточно направленных метрик для проверки M1-паттерна."
        direction_evidence = (
            f"свежий M1-паттерн {str(metrics.get('bar_pattern_name', '')).strip()}"
            + ("; VWAP нейтрален" if direction_state == "NEUTRAL" else "; цена/VWAP согласованы")
        )
    else:
        direction_state = classify_direction_evidence(decision, metrics)
        if direction_state == "OPPOSITE":
            return False, (
                f"{decision} заблокирован: сильное встречное подтверждение цены/VWAP "
                "против локального направления."
            )
        if direction_state == "UNAVAILABLE":
            return False, "Направленные метрики цены/VWAP недоступны; вход заблокирован."
        direction_evidence = (
            "согласованный импульс цены и VWAP"
            if direction_state == "ALIGNED"
            else "направление цены подтверждено, VWAP нейтрален; противоречия нет"
        )

    side = "ask" if decision == "BUY" else "bid"
    side_name = "Ask" if decision == "BUY" else "Bid"
    available = _num(metrics, f"{side}_size_available") >= 0.5
    samples = int(_num(metrics, f"top_{side}_history_samples"))
    drop_pct = _num(metrics, f"{side}_size_drop_pct")
    drop_age = _num(metrics, f"{side}_size_drop_age_sec", -1.0)
    size_confirmed = (
        available
        and samples >= MIN_SIZE_HISTORY_SAMPLES
        and drop_pct >= MIN_TOP_SIZE_DROP_PCT
        and 0.0 <= drop_age <= MAX_SIZE_SIGNAL_AGE_SEC
    )
    if size_confirmed:
        size_evidence = f"свежая разгрузка лучшего {side_name} {drop_pct:.1f}%"
    else:
        baseline = _num(metrics, f"{side}_size_baseline")
        current_size = _num(metrics, f"{side}_size_current")
        observed = (
            max(0.0, min(100.0, (baseline - current_size) / baseline * 100.0))
            if baseline > 0.0 and current_size >= 0.0 else None
        )
        observed_text = (
            f"наблюдаемое изменение размера {observed:.1f}%"
            if observed is not None else "наблюдение размера отсутствует"
        )
        size_evidence = (
            f"разгрузка лучшего {side_name} не подтверждена "
            f"(подтверждено={drop_pct:.1f}%, {observed_text}, история={samples}, "
            f"возраст={drop_age:.2f}s); размер — дополнительный, не обязательный признак"
        )

    return True, (
        f"Обязательные условия пройдены: {direction_evidence}, volume_spike={volume_spike:.2f}× "
        f"({volume_confirmation}), свежий BBO и спред={spread_pct:.3f}%; {size_evidence}."
    )



def validate_paper_market_quality(
    decision: str,
    metrics: dict[str, Any],
    *,
    require_complete_cost_model: bool = True,
    pre_signal_evaluation: bool = False,
) -> tuple[bool, str]:
    """Require a fresh book and stage-appropriate round-trip cost limits.

    The pre-signal path may evaluate candidates up to a separately bounded
    analytical cost/ATR ceiling. This is only permission to request an LLM
    assessment, never permission to execute. The post-pre-signal path retains the
    strict execution ceiling and requires a complete cost model.
    """
    side = str(decision or "").strip().upper()
    if side not in {"BUY", "SELL"} or not isinstance(metrics, dict):
        return False, "PAPER entry quality requires a BUY/SELL candidate and measured metrics."

    if _num(metrics, "order_book_valid") < 0.5:
        return False, "PAPER-вход заблокирован: актуальный ORDER_BOOK не подтверждён."

    book_age = _num(metrics, "order_book_age_sec", -1.0)
    max_age = min(5.0, max(0.25, _num(metrics, "bbo_max_age_sec", 2.0)))
    if book_age < 0.0 or book_age > max_age:
        age_text = "неизвестен" if book_age < 0.0 else f"{book_age:.2f}s"
        return False, (
            f"PAPER-вход заблокирован: стакан устарел (age={age_text}; "
            f"лимит={max_age:.2f}s)."
        )

    bid = _num(metrics, "bid", math.nan)
    ask = _num(metrics, "ask", math.nan)
    atr_pct = _num(metrics, "bar_atr_pct", math.nan)
    try:
        commission = float(str(get_parameter("PAPER_COMMISSION_PCT", "0.0354")))
        slippage = float(str(get_parameter("PAPER_SLIPPAGE_BPS", "0")))
        max_cost_ratio = float(str(get_parameter("MAX_ENTRY_COST_TO_ATR_RATIO", "0.50")))
    except (TypeError, ValueError, OverflowError):
        return False, "PAPER-вход заблокирован: параметры модели издержек некорректны."

    # The analytical ceiling only decides whether a candidate merits an LLM
    # verdict. It must never replace the stricter post-signal/execution ceiling.
    execution_cost_limit = min(2.0, max(0.05, max_cost_ratio))
    evaluation_cost_limit = execution_cost_limit
    if pre_signal_evaluation:
        if require_complete_cost_model:
            return False, (
                "PAPER-вход заблокирован: предварительная оценка не может "
                "использоваться вместе с режимом окончательного допуска."
            )
        try:
            configured_pre_signal_limit = float(str(get_parameter("PRE_SIGNAL_ANALYSIS_MAX_COST_TO_ATR_RATIO", "1.25")))
        except (TypeError, ValueError, OverflowError):
            return False, "Некорректен аналитический лимит PRE-SIGNAL cost/ATR."
        if not math.isfinite(configured_pre_signal_limit) or configured_pre_signal_limit <= 0.0:
            return False, "Аналитический лимит PRE-SIGNAL cost/ATR должен быть положительным."
        # This ceiling only admits a deterministic signal assessment; final execution retains its own limit.
        evaluation_cost_limit = min(2.0, max(0.05, configured_pre_signal_limit))

    economics = validate_entry_economics(
        side=side,
        bid=bid,
        ask=ask,
        commission_pct_per_side=commission,
        slippage_bps_per_side=slippage,
        atr_pct=atr_pct,
        max_cost_to_atr_ratio=evaluation_cost_limit,
    )
    if economics.get("available"):
        metrics["entry_cost_to_atr_ratio"] = economics.get("cost_to_atr_ratio")
        metrics["entry_minimum_favorable_move_pct"] = economics.get("minimum_favorable_move_pct")
        metrics["estimated_round_trip_spread_cost_pct"] = economics.get("estimated_round_trip_spread_cost_pct")
        metrics["estimated_round_trip_commission_cost_pct"] = economics.get("estimated_round_trip_commission_cost_pct")
        metrics["estimated_round_trip_slippage_cost_pct"] = economics.get("estimated_round_trip_slippage_cost_pct")
        metrics["entry_cost_to_atr_limit"] = execution_cost_limit
        metrics["entry_cost_evaluation_limit"] = evaluation_cost_limit
        metrics["entry_cost_evaluation_stage"] = (
            "PRE_SIGNAL_ANALYSIS_ONLY" if pre_signal_evaluation else "EXECUTION"
        )
        metrics["entry_pre_signal_analytical_only"] = bool(pre_signal_evaluation)
        metrics["entry_cost_model_status"] = economics.get("cost_model_status")
    planned_rr: dict[str, Any] = {"available": False, "eligible": False, "reason": "ENTRY_ECONOMICS_UNAVAILABLE"}
    minimum_net_rr = 1.0
    if economics.get("available"):
        try:
            minimum_net_rr = float(str(get_parameter("MIN_NET_REWARD_TO_RISK", "1.0")))
            atr_multiplier = float(str(get_parameter("ATR_MULTIPLIER", "1.5")))
            min_stop_pct = float(str(get_parameter("MIN_STOP_PCT", "0.0025")))
            reward_multiple = float(str(get_parameter("TAKE_PROFIT_R_MULTIPLE", "2.0")))
            atr_value = _num(metrics, "bar_atr", math.nan)
            if not math.isfinite(atr_value) or atr_value <= 0.0:
                # Older and compact candidate payloads carry M1 ATR in percent.
                # Reconstruct the same absolute range from the current mid quote.
                atr_pct_value = _num(metrics, "bar_atr_pct", math.nan)
                reference_price = (bid + ask) / 2.0
                if (
                    math.isfinite(atr_pct_value) and atr_pct_value > 0.0
                    and math.isfinite(reference_price) and reference_price > 0.0
                ):
                    atr_value = reference_price * atr_pct_value / 100.0
        except (TypeError, ValueError, OverflowError):
            return False, "PAPER-вход заблокирован: параметры Risk/Reward некорректны."
        planned_rr = estimate_planned_trade_risk_reward(
            side=side, bid=bid, ask=ask, atr_value=atr_value,
            commission_pct_per_side=commission, slippage_bps_per_side=slippage,
            atr_multiplier=atr_multiplier, min_stop_pct=min_stop_pct,
            reward_r_multiple=reward_multiple, min_net_reward_to_risk=minimum_net_rr,
        )
        metrics["entry_risk_reward_available"] = bool(planned_rr.get("available"))
        metrics["entry_planned_reward_to_risk"] = planned_rr.get("gross_reward_to_risk")
        metrics["entry_net_reward_to_risk"] = planned_rr.get("net_reward_to_risk")
        metrics["entry_min_net_reward_to_risk"] = planned_rr.get("minimum_net_reward_to_risk")
        metrics["entry_stop_distance_pct"] = planned_rr.get("stop_distance_pct")
        metrics["entry_target_move_pct"] = planned_rr.get("target_move_pct")
        metrics["entry_planned_stop_loss"] = planned_rr.get("planned_stop_loss")
        metrics["entry_planned_take_profit"] = planned_rr.get("planned_take_profit")
        metrics["entry_net_reward_pct"] = planned_rr.get("net_reward_pct")
        metrics["entry_net_edge_pct"] = (
            float(planned_rr.get("target_move_pct")) - float(economics.get("minimum_favorable_move_pct"))
            if (
                isinstance(planned_rr.get("target_move_pct"), (int, float))
                and isinstance(economics.get("minimum_favorable_move_pct"), (int, float))
            ) else None
        )
        minimum_move = economics.get("minimum_favorable_move_pct")
        net_edge = metrics["entry_net_edge_pct"]
        metrics["entry_net_edge_to_cost_ratio"] = (
            float(net_edge) / float(minimum_move)
            if isinstance(net_edge, (int, float)) and isinstance(minimum_move, (int, float))
            and math.isfinite(float(minimum_move)) and float(minimum_move) > 0.0
            else None
        )
        metrics["entry_risk_reward_reason"] = planned_rr.get("reason", "UNAVAILABLE")
    if (
        require_complete_cost_model
        and economics.get("available")
        and economics.get("cost_model_status") != "CONFIGURED"
    ):
        return False, (
            "PAPER-вход заблокирован: модель издержек неполная "
            f"(status={economics.get('cost_model_status', 'UNKNOWN')}, "
            f"комиссия={commission:.4f}%/сторону, проскальзывание={slippage:.2f} bps/сторону). "
            "Для PAPER задайте обоснованное ненулевое значение "
            "PILUITUS_PAPER_SLIPPAGE_BPS; нулевое допущение не считается полной моделью."
        )
    if not economics.get("available") or not economics.get("eligible"):
        ratio = economics.get("cost_to_atr_ratio")
        ratio_text = f"{float(ratio):.3f}" if isinstance(ratio, (int, float)) and math.isfinite(float(ratio)) else "н/д"
        return False, (
            "PAPER-вход заблокирован: round-trip издержки слишком велики или не измерены "
            f"(cost/ATR={ratio_text}, лимит_этапа={evaluation_cost_limit:.2f}, "
            f"лимит_исполнения={execution_cost_limit:.2f}, "
            f"причина={economics.get('reason', 'UNKNOWN')})."
        )

    if not planned_rr.get("available") or (
        not planned_rr.get("eligible") and not pre_signal_evaluation
    ):
        net_rr = planned_rr.get("net_reward_to_risk")
        rr_text = f"{float(net_rr):.3f}" if isinstance(net_rr, (int, float)) and math.isfinite(float(net_rr)) else "н/д"
        return False, (
            "PAPER-вход заблокирован: ожидаемая цель после всех издержек не покрывает риск; "
            f"net_RR={rr_text}, минимум={minimum_net_rr:.2f}, причина={planned_rr.get('reason', 'UNAVAILABLE')}."
        )

    stage_message = (
        f"предварительная оценка для Signal Engine: cost/ATR <= {evaluation_cost_limit:.2f}; "
        f"окончательный лимит исполнения остаётся {execution_cost_limit:.2f}"
        + (
            f"; net_RR={float(planned_rr.get('net_reward_to_risk')):.3f} ниже минимума "
            f"{minimum_net_rr:.2f} — только аналитический вердикт"
            if pre_signal_evaluation and not planned_rr.get("eligible")
            else ""
        )
        if pre_signal_evaluation
        else f"окончательный лимит исполнения cost/ATR <= {execution_cost_limit:.2f}"
    )
    return True, (
        "PAPER market quality подтверждена: свежий ORDER_BOOK; "
        f"cost/ATR={float(economics['cost_to_atr_ratio']):.3f}; "
        f"{stage_message}; "
        f"минимальное движение до безубыточности="
        f"{float(economics['minimum_favorable_move_pct']):.4f}%; "
        f"модель издержек={economics.get('cost_model_status', 'UNKNOWN')}."
    )

def validate_paper_strategy_quality(
    direction: str,
    metrics: dict[str, Any],
) -> tuple[bool, str]:
    """Apply the regime-aware deterministic PAPER entry-quality gate."""
    side = str(direction or "").strip().upper()
    if side not in {"BUY", "SELL"} or not isinstance(metrics, dict):
        return False, "PAPER strategy gate requires a BUY/SELL candidate and measured metrics."
    try:
        result = evaluate_scalping_candidate(side, metrics)
    except Exception as exc:
        metrics["entry_strategy_eligible"] = 0.0
        metrics["entry_strategy_blocks"] = "STRATEGY_EVALUATION_ERROR"
        return False, f"PAPER strategy gate failed closed: {type(exc).__name__}."

    score = _num(result, "strategy_score", 0.0)
    threshold = _num(result, "strategy_score_min", 80.0)
    eligible = bool(result.get("strategy_eligible"))
    blocks = list(result.get("strategy_hard_blocks") or [])
    if not eligible and not blocks:
        blocks = ["strategy_score_below_minimum"]
    regime = str(result.get("market_regime") or "UNKNOWN")
    directional_regime = str(result.get("directional_regime") or "UNKNOWN")
    variant = str(result.get("strategy_variant") or "UNAVAILABLE")
    metrics.update({
        "entry_strategy_eligible": float(eligible),
        "entry_strategy_score": score,
        "entry_strategy_score_min": threshold,
        "entry_strategy_blocks": "|".join(str(item) for item in blocks),
        "entry_strategy_volume_confirmation_mode": result.get("volume_confirmation_mode"),
        "entry_strategy_volume_confirmation_reason": result.get("volume_confirmation_reason"),
        "market_regime": regime,
        "directional_regime": directional_regime,
        "strategy_variant": variant,
    })

    if not eligible:
        block_text = ",".join(str(item) for item in blocks[:4]) or "score_below_minimum"
        return False, (
            f"PAPER strategy gate BLOCK: score={score:.1f}/{threshold:.0f}, "
            f"regime={regime}, variant={variant}, blocks={block_text}."
        )
    return True, (
        f"PAPER strategy gate PASS: score={score:.1f}/{threshold:.0f}, "
        f"regime={regime}, variant={variant}."
    )


def validate_entry_evidence(
    decision: str,
    metrics: dict[str, Any],
    *,
    paper_mode: bool = False,
    require_complete_cost_model: bool = True,
    pre_signal_evaluation: bool = False,
    require_strategy_quality: bool = False,
) -> tuple[bool, str]:
    """Validate common evidence, then enforce PAPER-only market-quality and SELL gates.

    The base signal validator remains suitable for diagnostics and unit tests.
    PAPER-specific checks run only on the actual PAPER entry path.
    """
    side = str(decision or "HOLD").strip().upper()
    if paper_mode and side in {"BUY", "SELL"}:
        pattern_ok, pattern_reason = validate_paper_m1_pattern(side, metrics)
        if not pattern_ok:
            return False, pattern_reason

    ok, reason = validate_signal_evidence(
        decision, metrics, pre_signal_evaluation=pre_signal_evaluation,
        paper_mode=paper_mode,
    )
    if not ok:
        return ok, reason
    if paper_mode:
        market_ok, market_reason = validate_paper_market_quality(
            decision, metrics,
            require_complete_cost_model=require_complete_cost_model,
            pre_signal_evaluation=pre_signal_evaluation,
        )
        if not market_ok:
            return False, market_reason
        reason = f"{reason} {market_reason}".strip()
    if paper_mode:
        directional_ok, directional_reason = validate_paper_directional_quality(
            decision, metrics, paper_mode=True,
            pre_signal_evaluation=pre_signal_evaluation,
        )
        if not directional_ok:
            return False, directional_reason
        reason = f"{reason} {directional_reason}".strip()
        if require_strategy_quality:
            strategy_ok, strategy_reason = validate_paper_strategy_quality(decision, metrics)
            if not strategy_ok:
                return False, strategy_reason
            reason = f"{reason} {strategy_reason}".strip()
        return True, reason
    return True, reason


_CORRUPT_MARKERS = re.compile(
    r"\bregex\b|vendorsky|на\s*-\s*[a-zа-яё]+|на[a-z]{5,}|"
    r"на\s+[а-яё]{1,2}\s*:|на\s+ном\s+риске|"
    r"[a-z]{4,}['’]s\s+pattern|\b(?:null|undefined)\b|"
    r"\bneither\b|\btrapping\b|\b(?:metriки|decide|shortselling)\b|"
    r"куп(?:ку|ки|он(?:у)?)\s*(?:или|/)\s*продаж",
    re.IGNORECASE,
)
_STRONG_UNMEASURED_CLAIMS = re.compile(
    r"лавинообраз|исчезнов|разъедан|плотност|агрессивн.{0,20}(?:поток|покуп|продав)|"
    r"дельт[ауы]?|полный стакан|глубин.{0,10}стакан|отмена лимитн.{0,12}заявк|"
    r"спред.{0,30}(?:уменьш|сниз|увелич|расшир|суж|сократ|раст[её]т)|"
    r"(?:восходящ|нисходящ|сильн|устойчив).{0,15}тренд|"
    r"давлени.{0,20}(?:покупател|продавц)|(?:покупател|продавц).{0,20}давлени|"
    r"(?:поддержк|сопротивлен).{0,30}(?:обнаруж|сильн|держит|уровень)|"
    r"\b(?:signed\s+delta|aggressive\s+(?:flow|buyers|sellers)|full\s+order[- ]book|"
    r"order[- ]book\s+depth|liquidity\s+disappear(?:s|ed)?|avalanche)\b",
    re.IGNORECASE,
)
_SIDE_SIZE_CLAIM = re.compile(
    r"(?:ask|аск|bid|бид|лучш.{0,12}котировк).{0,55}(?:объ[её]м|размер|заявк|сократ|уменьш|плотност|исчезнов)|"
    r"(?:объ[её]м|размер|заявк).{0,55}(?:ask|аск|bid|бид|лучш.{0,12}котировк).{0,30}(?:сократ|уменьш|исчез|плотност)|"
    r"(?:ask|bid).{0,30}(?:size|volume|liquidity).{0,20}(?:drop|fall|shrink|decreas|disappear)",
    re.IGNORECASE,
)
_NEGATION = re.compile(
    r"нет данных|нет подтвержден|не подтвержден|недостаточн|отсутствует|"
    r"неизвестн|не видно|не измер|не получ|не доступ|не хватает|нет полной|"
    r"без данных|невозможно подтвердить|не позволяет подтвердить",
    re.IGNORECASE,
)


def opinion_text_is_grounded(text: str, metrics: dict[str, Any]) -> bool:
    """Reject obvious generation garbage and claims unsupported by available data."""
    text = str(text or "").strip()
    if not text or _CORRUPT_MARKERS.search(text):
        return False

    lowered = text.lower()
    negated = bool(_NEGATION.search(text))
    # Even a top-quote size decrease does not establish order cancellation,
    # aggressive flow, signed delta, or an avalanche across the full book.
    if _STRONG_UNMEASURED_CLAIMS.search(text) and not negated:
        return False
    if _SIDE_SIZE_CLAIM.search(text) and not negated:
        if re.search(r"ask|аск|продажн.{0,10}заявк", lowered):
            if (_num(metrics, "ask_size_available") < 0.5
                    or int(_num(metrics, "top_ask_history_samples")) < MIN_SIZE_HISTORY_SAMPLES
                    or _num(metrics, "ask_size_drop_pct") < MIN_TOP_SIZE_DROP_PCT):
                return False
        if re.search(r"bid|бид|покупательск.{0,10}заявк", lowered):
            if (_num(metrics, "bid_size_available") < 0.5
                    or int(_num(metrics, "top_bid_history_samples")) < MIN_SIZE_HISTORY_SAMPLES
                    or _num(metrics, "bid_size_drop_pct") < MIN_TOP_SIZE_DROP_PCT):
                return False
    return True


def _complete_short_text(text: str, limit: int, fallback: str) -> str:
    """Keep a complete sentence; never cut a user-visible explanation mid-thought."""
    text = re.sub(r"\s+", " ", str(text or "")).strip(" \t\r\n,;:-…")
    if not text:
        return fallback
    match = re.search(r"^(.+?[.!?])(?:\s|$)", text)
    if match:
        sentence = match.group(1).strip()
        return sentence if len(sentence) <= limit else fallback
    if len(text) < limit:
        return text.rstrip(" ,;:-") + "."
    return fallback


def compact_fallback(decision: str, metrics: dict[str, Any], reason: str = "") -> tuple[str, str]:
    """Short deterministic explanations, always complete and grounded in measured facts."""
    decision = str(decision or "HOLD").upper()
    change = _num(metrics, "price_change_pct")
    vs_vwap = _num(metrics, "price_vs_vwap_pct")
    spike = _num(metrics, "volume_spike")

    if decision in {"BUY", "SELL"}:
        tactic = f"{decision} не подтверждён обязательными измеряемыми условиями входа."
    elif change > 0 and vs_vwap > 0:
        tactic = "Цена растёт и выше VWAP; вход ожидает подтверждения объёмом и котировкой."
    elif change < 0 and vs_vwap < 0:
        tactic = "Цена снижается и ниже VWAP; вход ожидает подтверждения объёмом и котировкой."
    else:
        tactic = "Направленный импульс не подтверждён одновременно изменением цены и VWAP."

    if reason:
        critic = reason
    elif spike < MIN_VOLUME_SPIKE:
        critic = (
            f"Объём сделок за последние 5 секунд относительно предыдущих 55 секунд "
            f"недостаточен: {spike:.2f}× при минимуме {MIN_VOLUME_SPIKE:.1f}×."
        )
    elif decision == "BUY":
        critic = "Не подтверждены обязательные условия по размеру лучшей котировки Ask."
    elif decision == "SELL":
        critic = "Не подтверждены обязательные условия по размеру лучшей котировки Bid."
    elif _num(metrics, "bid_ask_available") < 0.5:
        critic = "Нет актуальных Bid/Ask для проверки спреда."
    else:
        critic = "Направленный сценарий не прошёл все обязательные проверки."

    tactic = _complete_short_text(tactic, 150, "Вход не подтверждён измеряемыми условиями.")
    critic = _complete_short_text(critic, 165, "Не пройдены обязательные проверки входа.")
    return tactic, critic
