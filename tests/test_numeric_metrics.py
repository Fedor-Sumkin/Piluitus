from __future__ import annotations

import math

import pytest

from strategy.numeric_metrics import finite_number, finite_value


@pytest.mark.parametrize(
    ("metrics", "key", "default", "expected"),
    [
        ({"value": 1.25}, "value", 0.0, 1.25),
        ({"value": "2.5"}, "value", 0.0, 2.5),
        ({"value": True}, "value", 0.0, 1.0),
        ({"value": False}, "value", 0.0, 0.0),
        ({}, "missing", 3.0, 3.0),
        ({"value": None}, "value", 3.0, 3.0),
        ({"value": []}, "value", 3.0, 3.0),
        ({"value": "invalid"}, "value", 3.0, 3.0),
        ({"value": math.nan}, "value", 3.0, 3.0),
        ({"value": math.inf}, "value", 3.0, 3.0),
        ({"value": -math.inf}, "value", 3.0, 3.0),
    ],
)
def test_finite_number_preserves_legacy_conversion_and_fallbacks(metrics, key, default, expected):
    assert finite_number(metrics, key, default) == expected


@pytest.mark.parametrize(
    ("value", "default", "expected"),
    [
        (1.25, 0.0, 1.25),
        ("2.5", 0.0, 2.5),
        (True, 0.0, 1.0),
        (False, 0.0, 0.0),
        (None, math.nan, math.nan),
        ([], math.nan, math.nan),
        ("invalid", math.nan, math.nan),
        (math.inf, math.nan, math.nan),
        (-math.inf, math.nan, math.nan),
        (math.nan, math.nan, math.nan),
        ("1e10000", math.nan, math.nan),
    ],
)
def test_finite_value_preserves_caller_selected_fallback(value, default, expected):
    result = finite_value(value, default)
    if math.isnan(expected):
        assert math.isnan(result)
    else:
        assert result == expected


def test_finite_number_handles_overflowing_numeric_strings():
    assert finite_number({"value": "1e10000"}, "value", 7.0) == 7.0


def test_finite_number_does_not_mutate_source_mapping():
    metrics = {"value": "4.2"}
    original = dict(metrics)
    assert finite_number(metrics, "value") == 4.2
    assert metrics == original
