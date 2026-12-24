"""Fail-closed deterministic evaluation of structured market rules."""
from __future__ import annotations

import math
from collections.abc import Mapping
from typing import Any


SUPPORTED_OPERATORS = frozenset({"gt", "gte", "lt", "lte", "eq"})


def as_finite_float(value: object) -> float | None:
    """Convert a scalar to a finite float; reject booleans and containers."""
    if value is None or isinstance(value, bool):
        return None
    if not isinstance(value, (int, float, str)):
        return None
    if isinstance(value, str) and not value.strip():
        return None
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    return number if math.isfinite(number) else None


def conditions_match(
    conditions: object,
    market_evidence: Mapping[str, object],
) -> bool:
    """Return True only when every explicit numeric condition is satisfied.

    Unknown operators, missing metrics, malformed conditions, NaN and infinity
    all fail closed. Empty condition sets are not considered evidence.
    """
    if not isinstance(conditions, list) or not conditions:
        return False

    for condition in conditions:
        if not isinstance(condition, Mapping):
            return False
        metric = condition.get("metric")
        operator = condition.get("op")
        if not isinstance(metric, str) or not metric.strip():
            return False
        if not isinstance(operator, str):
            return False
        operator = operator.strip().lower()
        if operator not in SUPPORTED_OPERATORS or metric not in market_evidence:
            return False

        actual = as_finite_float(market_evidence.get(metric))
        expected = as_finite_float(condition.get("value"))
        if actual is None or expected is None:
            return False

        comparisons = {
            "gt": actual > expected,
            "gte": actual >= expected,
            "lt": actual < expected,
            "lte": actual <= expected,
            "eq": math.isclose(actual, expected, rel_tol=0.0, abs_tol=1e-9),
        }
        if not comparisons[operator]:
            return False
    return True


def matching_rules(
    rules: object,
    market_evidence: Mapping[str, object],
    *,
    category: str = "ScalpingRules",
) -> list[dict[str, Any]]:
    """Select enabled structured rules whose numeric conditions are satisfied."""
    if not isinstance(rules, list):
        return []
    selected: list[dict[str, Any]] = []
    seen: set[str] = set()
    for item in rules:
        if not isinstance(item, Mapping):
            continue
        if str(item.get("category") or "").strip() != category:
            continue
        rule_id = str(item.get("rule_id") or "").strip()
        if not rule_id or rule_id.casefold() in seen or not bool(item.get("enabled", False)):
            continue
        if not conditions_match(item.get("conditions"), market_evidence):
            continue
        seen.add(rule_id.casefold())
        selected.append(dict(item))
    return selected
