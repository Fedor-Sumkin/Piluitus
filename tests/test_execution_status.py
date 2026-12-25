import pytest

from strategy.execution_status import (
    is_execution_status_transition_allowed,
    normalize_execution_status,
)


@pytest.mark.parametrize(
    ("current", "proposed", "expected"),
    [
        ("NOT_REQUESTED", "PENDING", True),
        ("NOT_REQUESTED", "OPENED", True),
        ("PENDING", "ACCEPTED", True),
        ("ACCEPTED", "OPENED", True),
        ("ACCEPTED", "FAILED", True),
        ("PENDING", "BLOCKED", True),
        ("OPENED", "OPENED", True),
        ("BLOCKED", "PENDING", False),
        ("FAILED", "OPENED", False),
        ("OPENED", "FAILED", False),
        ("ACCEPTED", "BLOCKED", False),
        ("PENDING", "NOT_REQUESTED", False),
    ],
)
def test_execution_status_transition_policy(current, proposed, expected):
    assert is_execution_status_transition_allowed(current, proposed) is expected


@pytest.mark.parametrize("value", [None, True, 1, "", "UNKNOWN", " opened "])
def test_execution_status_normalization(value):
    expected = "OPENED" if value == " opened " else None
    assert normalize_execution_status(value) == expected
