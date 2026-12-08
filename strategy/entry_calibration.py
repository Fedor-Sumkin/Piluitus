"""Causal out-of-sample calibration for PAPER entry strategy cohorts.

A cohort is identified by side, market regime and strategy variant. Labels from
one candidate remain together; every horizon is evaluated separately. Only
completed, executable-BBO net returns from the current strategy-edge schema
are eligible for calibration.
"""
from __future__ import annotations

import math
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any
from collections.abc import Mapping

from strategy.shadow_label_quality import deduplicate_shadow_labels
from strategy.shadow_label_quality import finite_number

STRATEGY_EDGE_MODEL_VERSION = 3
DEFAULT_HORIZONS = (60, 180, 300, 600)
DEFAULT_REQUIRED_HORIZONS = (180, 300)


def strategy_edge_calibration_gate_enabled(
    *,
    paper_mode: bool,
    configured_value: object | None = None,
) -> bool:
    """Enable the strict calibration veto only after an explicit PAPER opt-in.

    The calibration report remains available for research when this gate is off.
    This switch is never applicable to LIVE trading.
    """
    if not paper_mode:
        return False
    if isinstance(configured_value, bool):
        return configured_value
    return str(configured_value or "").strip().lower() in {
        "1", "true", "yes", "on", "enabled",
    }


def _timestamp(row: Mapping[str, Any]) -> datetime | None:
    for key in ("entry_time_utc", "entry_time_msk", "entry_time"):
        raw = row.get(key)
        if not isinstance(raw, str) or not raw.strip():
            continue
        try:
            parsed = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
        except (TypeError, ValueError, OverflowError):
            continue
        if parsed.tzinfo is None:
            continue
        return parsed.astimezone(timezone.utc)
    return None


def _truth(value: object) -> bool:
    return value is True or (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
        and float(value) >= 0.5
    )


def _return_metrics(values: list[float], *, minimum_candidates: int, minimum_profit_factor: float,
                    minimum_expectancy_pct: float) -> dict[str, Any]:
    count = len(values)
    mean = sum(values) / count if count else None
    std_dev = None
    lower_bound = None
    if count >= 2 and mean is not None:
        variance = sum((value - mean) ** 2 for value in values) / (count - 1)
        std_dev = math.sqrt(max(0.0, variance))
        # Two-sided 95% normal approximation, deliberately conservative for
        # qualification. The sample-size floor prevents small cohorts passing.
        lower_bound = mean - 1.96 * std_dev / math.sqrt(count)
    wins = [value for value in values if value > 0.0]
    losses = [abs(value) for value in values if value < 0.0]
    gross_profit = sum(wins)
    gross_loss = sum(losses)
    no_losses = bool(count and gross_profit > 0.0 and gross_loss == 0.0)
    profit_factor = gross_profit / gross_loss if gross_loss > 0.0 else None
    qualified = bool(
        count >= minimum_candidates
        and mean is not None and mean > minimum_expectancy_pct
        and lower_bound is not None and lower_bound > minimum_expectancy_pct
        and (
            (profit_factor is not None and profit_factor >= minimum_profit_factor)
            or no_losses
        )
    )
    return {
        "unique_candidates": count,
        "positive_candidates": len(wins),
        "negative_candidates": len(losses),
        "positive_rate_pct": round(len(wins) / count * 100.0, 3) if count else None,
        "expectancy_net_pct": round(mean, 6) if mean is not None else None,
        "expectancy_std_dev_pct": round(std_dev, 6) if std_dev is not None else None,
        "expectancy_lower_95_pct": round(lower_bound, 6) if lower_bound is not None else None,
        "profit_factor": round(profit_factor, 4) if profit_factor is not None else None,
        "profit_factor_unbounded": no_losses,
        "minimum_candidates": minimum_candidates,
        "minimum_profit_factor": minimum_profit_factor,
        "minimum_expectancy_net_pct": minimum_expectancy_pct,
        "qualified": qualified,
    }


def build_strategy_edge_calibration(
    labels: Any,
    *,
    horizons: tuple[int, ...] = DEFAULT_HORIZONS,
    required_horizons: tuple[int, ...] = DEFAULT_REQUIRED_HORIZONS,
    minimum_candidates: int = 30,
    validation_fraction: float = 0.30,
    embargo_seconds: float = 30.0,
    maximum_horizon_seconds: int = 600,
    minimum_profit_factor: float = 1.05,
    minimum_expectancy_pct: float = 0.0,
    now: datetime | None = None,
    limit: int = 20000,
) -> dict[str, Any]:
    """Build purged chronological train/holdout metrics for each strategy cohort.

    The latest time block is a holdout. Training candidates whose forward-label
    horizon could overlap the holdout are purged. The same candidate can never
    contribute more than one observation to a given horizon.
    """
    try:
        horizon_values = tuple(sorted({int(value) for value in horizons}))
        required_values = tuple(sorted({int(value) for value in required_horizons}))
        minimum = int(minimum_candidates)
        fraction = float(validation_fraction)
        embargo = float(embargo_seconds)
        maximum_horizon = int(maximum_horizon_seconds)
        profit_factor_floor = float(minimum_profit_factor)
        expectancy_floor = float(minimum_expectancy_pct)
        row_limit = int(limit)
    except (TypeError, ValueError, OverflowError):
        return {"available": False, "reason": "INVALID_PARAMETERS"}
    if (
        not horizon_values or any(value not in DEFAULT_HORIZONS for value in horizon_values)
        or not required_values or not set(required_values).issubset(horizon_values)
        or minimum < 30 or minimum > 10000
        or not math.isfinite(fraction) or not 0.10 <= fraction <= 0.50
        or not math.isfinite(embargo) or not 0.0 <= embargo <= 3600.0
        or maximum_horizon < max(horizon_values) or maximum_horizon > 86400
        or not math.isfinite(profit_factor_floor) or profit_factor_floor <= 0.0
        or not math.isfinite(expectancy_floor)
        or row_limit < 1 or row_limit > 20000
    ):
        return {"available": False, "reason": "INVALID_PARAMETERS"}

    current_time = now or datetime.now(timezone.utc)
    if current_time.tzinfo is None:
        return {"available": False, "reason": "NOW_MUST_BE_TIMEZONE_AWARE"}
    current_time = current_time.astimezone(timezone.utc)

    source = labels if isinstance(labels, (list, tuple)) else []
    deduplicated = deduplicate_shadow_labels(source[-row_limit:])
    cohorts: dict[str, dict[str, Any]] = {}
    malformed_rows = 0
    excluded_legacy_rows = 0
    grouped: dict[str, dict[str, Any]] = {}

    for row in deduplicated:
        version = finite_number(row.get("strategy_edge_model_version"))
        if version is None or int(version) != STRATEGY_EDGE_MODEL_VERSION:
            excluded_legacy_rows += 1
            continue
        if (
            str(row.get("result") or "").strip().upper() != "OK"
            or not _truth(row.get("strategy_eligible"))
            or not _truth(row.get("shadow_eligible"))
        ):
            continue
        candidate_id = str(row.get("candidate_id") or "").strip()
        side = str(row.get("side") or "").strip().upper()
        market_regime = str(row.get("market_regime") or "").strip().upper()
        variant = str(row.get("strategy_variant") or "").strip().upper()
        horizon = finite_number(row.get("horizon_sec"))
        net_return = finite_number(row.get("net_executable_return_pct"))
        stamp = _timestamp(row)
        if (
            not candidate_id or side not in {"BUY", "SELL"}
            or not market_regime or not variant
            or horizon is None or int(horizon) not in horizon_values
            or net_return is None or stamp is None
        ):
            malformed_rows += 1
            continue
        if stamp > current_time:
            continue
        cohort_key = f"{side}|{market_regime}|{variant}"
        bucket = grouped.setdefault(cohort_key, {
            "side": side,
            "market_regime": market_regime,
            "strategy_variant": variant,
            "candidate_times": {},
            "candidate_rows": defaultdict(dict),
            "conflicting_candidates": set(),
        })
        previous_time = bucket["candidate_times"].get(candidate_id)
        if previous_time is not None and previous_time != stamp:
            bucket["conflicting_candidates"].add(candidate_id)
            continue
        bucket["candidate_times"][candidate_id] = stamp
        bucket["candidate_rows"][candidate_id][int(horizon)] = float(net_return)

    purge_window = float(maximum_horizon) + embargo
    for cohort_key, bucket in sorted(grouped.items()):
        conflicting = bucket["conflicting_candidates"]
        candidate_times = {
            identifier: stamp
            for identifier, stamp in bucket["candidate_times"].items()
            if identifier not in conflicting
        }
        ordered = sorted(candidate_times.items(), key=lambda item: (item[1], item[0]))
        if len(ordered) < minimum * 2:
            cohorts[cohort_key] = {
                "side": bucket["side"],
                "market_regime": bucket["market_regime"],
                "strategy_variant": bucket["strategy_variant"],
                "strategy_variant_id": f"{bucket['side']}|{bucket['strategy_variant']}",
                "unique_candidates": len(ordered),
                "conflicting_candidates": len(conflicting),
                "eligible": False,
                "reason": "INSUFFICIENT_CANDIDATES_FOR_SEPARATE_TRAIN_AND_HOLDOUT",
                "horizons": {},
            }
            continue

        validation_count = max(minimum, int(math.ceil(len(ordered) * fraction)))
        validation_count = min(len(ordered) - minimum, validation_count)
        validation_start = ordered[-validation_count][1]
        cutoff = validation_start.timestamp() - purge_window
        validation_ids = {
            identifier for identifier, stamp in ordered if stamp >= validation_start
        }
        train_ids = {
            identifier for identifier, stamp in ordered
            if stamp.timestamp() < cutoff
        }
        purged_ids = {
            identifier for identifier, stamp in ordered
            if stamp < validation_start and stamp.timestamp() >= cutoff
        }

        horizon_reports: dict[str, Any] = {}
        required_passes: list[bool] = []
        for horizon in horizon_values:
            train_returns = [
                bucket["candidate_rows"][identifier][horizon]
                for identifier in train_ids
                if horizon in bucket["candidate_rows"].get(identifier, {})
            ]
            validation_returns = [
                bucket["candidate_rows"][identifier][horizon]
                for identifier in validation_ids
                if horizon in bucket["candidate_rows"].get(identifier, {})
            ]
            train_metrics = _return_metrics(
                train_returns, minimum_candidates=minimum,
                minimum_profit_factor=profit_factor_floor,
                minimum_expectancy_pct=expectancy_floor,
            )
            validation_metrics = _return_metrics(
                validation_returns, minimum_candidates=minimum,
                minimum_profit_factor=profit_factor_floor,
                minimum_expectancy_pct=expectancy_floor,
            )
            qualified = bool(train_metrics["qualified"] and validation_metrics["qualified"])
            if horizon in required_values:
                required_passes.append(qualified)
            horizon_reports[f"{horizon}s"] = {
                "train": train_metrics,
                "validation": validation_metrics,
                "qualified": qualified,
                "required_for_entry": horizon in required_values,
            }

        eligible = bool(required_passes and all(required_passes))
        failed_horizons = [
            key for key, value in horizon_reports.items()
            if value["required_for_entry"] and not value["qualified"]
        ]
        cohorts[cohort_key] = {
            "side": bucket["side"],
            "market_regime": bucket["market_regime"],
            "strategy_variant": bucket["strategy_variant"],
            "strategy_variant_id": f"{bucket['side']}|{bucket['strategy_variant']}",
            "unique_candidates": len(ordered),
            "conflicting_candidates": len(conflicting),
            "train_candidates": len(train_ids),
            "validation_candidates": len(validation_ids),
            "purged_candidates": len(purged_ids),
            "validation_start_utc": validation_start.isoformat(),
            "purge_window_seconds": purge_window,
            "required_horizons": list(required_values),
            "horizons": horizon_reports,
            "eligible": eligible,
            "reason": "POSITIVE_NET_EDGE_CONFIRMED_OUT_OF_SAMPLE" if eligible
                else "OUT_OF_SAMPLE_EDGE_NOT_CONFIRMED:" + ",".join(failed_horizons),
        }

    qualified_groups = sorted(key for key, value in cohorts.items() if value.get("eligible"))
    return {
        "available": bool(cohorts),
        "method": "VERSIONED_SIDE_REGIME_VARIANT_PURGED_CHRONOLOGICAL_HOLDOUT",
        "strategy_edge_model_version": STRATEGY_EDGE_MODEL_VERSION,
        "input_label_rows": len(source),
        "deduplicated_label_rows": len(deduplicated),
        "malformed_rows": malformed_rows,
        "excluded_legacy_or_old_model_rows": excluded_legacy_rows,
        "cohort_count": len(cohorts),
        "qualified_cohort_count": len(qualified_groups),
        "qualified_cohorts": qualified_groups,
        "minimum_candidates_per_split_and_horizon": minimum,
        "validation_fraction": fraction,
        "embargo_seconds": embargo,
        "maximum_horizon_seconds": maximum_horizon,
        "purge_window_seconds": purge_window,
        "required_horizons": list(required_values),
        "minimum_profit_factor": profit_factor_floor,
        "minimum_expectancy_net_pct": expectancy_floor,
        "cohorts": cohorts,
        "interpretation": (
            "Only version-matched strategy-eligible candidates with completed executable-BBO net labels "
            "are used. Each cohort is split chronologically; overlapping forward windows are purged. "
            "Entry qualification requires positive net expectancy, positive approximate 95% lower bound "
            "and the minimum profit factor in both train and untouched later holdout at every required horizon. "
            "This is a conservative PAPER research gate, not a guarantee of future profit."
        ),
    }


def evaluate_strategy_edge_calibration(
    labels: Any,
    *,
    side: str,
    market_regime: str,
    strategy_variant: str,
    now: datetime | None = None,
) -> dict[str, Any]:
    """Return a fail-closed entry decision for one side/regime/variant cohort."""
    normalized_side = str(side or "").strip().upper()
    normalized_regime = str(market_regime or "").strip().upper()
    normalized_variant = str(strategy_variant or "").strip().upper()
    if (
        normalized_side not in {"BUY", "SELL"}
        or not normalized_regime or not normalized_variant
        or normalized_variant in {"UNAVAILABLE", "BLOCKED_LOW_LIQUIDITY"}
    ):
        return {
            "available": False,
            "eligible": False,
            "reason": "STRATEGY_COHORT_UNAVAILABLE",
            "message": "PAPER-вход заблокирован: сторона, режим рынка или вариант стратегии не определены.",
        }
    report = build_strategy_edge_calibration(labels, now=now)
    key = f"{normalized_side}|{normalized_regime}|{normalized_variant}"
    cohort = report.get("cohorts", {}).get(key) if isinstance(report.get("cohorts"), Mapping) else None
    if not isinstance(cohort, Mapping):
        reason = "NO_VERSIONED_OUT_OF_SAMPLE_HISTORY"
        return {
            "available": bool(report.get("available")),
            "eligible": False,
            "reason": reason,
            "cohort_key": key,
            "calibration": report,
            "message": (
                f"PAPER-вход заблокирован: для стратегии {key} пока нет подтверждённой "
                "выборки положительного net expectancy; требуется накопить и проверить forward-метки."
            ),
        }
    eligible = bool(cohort.get("eligible"))
    if eligible:
        message = (
            f"PAPER edge calibration PASS: {key}; holdout положителен после расходов "
            "на всех обязательных горизонтах."
        )
    else:
        message = (
            f"PAPER-вход заблокирован: стратегия {key} не прошла отдельную проверочную выборку "
            f"({cohort.get('reason')}); недостаточно доказательств положительного net expectancy."
        )
    return {
        "available": True,
        "eligible": eligible,
        "reason": str(cohort.get("reason") or "UNKNOWN"),
        "cohort_key": key,
        "cohort": dict(cohort),
        "message": message,
    }
