import pytest

from strategy.signal_candidate_policy import resolve_signal_candidate_timing


def test_defaults_preserve_existing_candidate_timing():
    assert resolve_signal_candidate_timing({}) == (8.0, 5.0)


def test_canonical_signal_environment_keys_take_precedence():
    assert resolve_signal_candidate_timing({
        "PILUITUS_SIGNAL_CANDIDATE_COOLDOWN_SEC": "3.5",
        "PILUITUS_SIGNAL_CANDIDATE_TTL_SEC": "2.0",
        "PILUITUS_AI_CANDIDATE_COOLDOWN_SEC": "9.0",
        "PILUITUS_AI_CANDIDATE_TTL_SEC": "8.0",
    }) == (3.5, 2.0)


def test_legacy_ai_environment_keys_remain_supported():
    assert resolve_signal_candidate_timing({
        "PILUITUS_AI_CANDIDATE_COOLDOWN_SEC": "4.0",
        "PILUITUS_AI_CANDIDATE_TTL_SEC": "6.0",
    }) == (4.0, 6.0)


@pytest.mark.parametrize("value", ["nan", "inf", "-inf", "bad", None])
def test_invalid_values_fall_back_to_safe_defaults(value):
    assert resolve_signal_candidate_timing({
        "PILUITUS_SIGNAL_CANDIDATE_COOLDOWN_SEC": value,
        "PILUITUS_SIGNAL_CANDIDATE_TTL_SEC": value,
    }) == (8.0, 5.0)


def test_values_are_clamped_to_existing_minimums():
    assert resolve_signal_candidate_timing({
        "PILUITUS_SIGNAL_CANDIDATE_COOLDOWN_SEC": "0.1",
        "PILUITUS_SIGNAL_CANDIDATE_TTL_SEC": "0.1",
    }) == (0.5, 1.0)


def test_boolean_values_keep_float_conversion_semantics():
    assert resolve_signal_candidate_timing({
        "PILUITUS_SIGNAL_CANDIDATE_COOLDOWN_SEC": True,
        "PILUITUS_SIGNAL_CANDIDATE_TTL_SEC": False,
    }) == (1.0, 1.0)


def test_overflowing_integer_falls_back_without_raising():
    huge_integer = 10 ** 10000
    assert resolve_signal_candidate_timing({
        "PILUITUS_SIGNAL_CANDIDATE_COOLDOWN_SEC": huge_integer,
    }) == (8.0, 5.0)
