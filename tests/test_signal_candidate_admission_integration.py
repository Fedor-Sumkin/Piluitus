"""Integration tests for queued candidate admission against Screener Active tiers."""
from __future__ import annotations

from strategy.screener_funnel import HFTMemoryScreener
from strategy.signal_candidate_admission import (
    read_and_validate_queued_candidate_cohort,
    validate_queued_candidate_cohort,
)


def _ready_screener() -> HFTMemoryScreener:
    screener = HFTMemoryScreener(top_n=3)
    universe = ["SBER", "GAZP", "LKOH", "ROSN", "NVTK", "TATN", "YNDX", "GMKN"]
    screener.set_universe(universe)
    screener.selection_ready = True
    screener.eligible_count = len(universe)
    screener.selected_tickers = universe[:3]
    screener._ranking = {
        ticker: {"score": float(100 - index), "rank": index + 1}
        for index, ticker in enumerate(universe)
    }
    return screener


def test_queued_candidate_is_admitted_only_while_it_remains_active():
    screener = _ready_screener()

    admitted = validate_queued_candidate_cohort("SBER@MISX", screener.get_status())
    reserve = validate_queued_candidate_cohort("ROSN", screener.get_status())

    assert admitted == {
        "eligible": True,
        "reason": "ACTIVE_COHORT_MEMBER",
        "ticker": "SBER",
        "active_count": 3,
    }
    assert reserve["eligible"] is False
    assert reserve["reason"] == "CANDIDATE_NOT_ACTIVE"


def test_candidate_rotated_out_while_waiting_in_queue_is_rejected():
    screener = _ready_screener()
    queued_ticker = "SBER"

    assert validate_queued_candidate_cohort(
        queued_ticker, screener.get_status()
    )["eligible"] is True

    screener.selected_tickers = ["ROSN", "NVTK", "TATN"]
    screener._ranking = {
        ticker: {"score": float(100 - index), "rank": index + 1}
        for index, ticker in enumerate(screener.selected_tickers)
    }

    result = validate_queued_candidate_cohort(queued_ticker, screener.get_status())
    assert result["eligible"] is False
    assert result["reason"] == "CANDIDATE_NOT_ACTIVE"
    assert result["active_count"] == 3


def test_retained_active_candidate_survives_temporary_coverage_dip():
    screener = _ready_screener()
    screener.selection_ready = False
    screener._ranking = {}

    status = screener.get_status()
    assert status["ready"] is False
    assert status["active_tickers"] == ["SBER", "GAZP", "LKOH"]

    result = validate_queued_candidate_cohort("GAZP", status)
    assert result["eligible"] is True
    assert result["reason"] == "ACTIVE_COHORT_MEMBER"


def test_malformed_or_missing_cohort_fails_closed():
    assert validate_queued_candidate_cohort("SBER", None)["reason"] == "FUNNEL_STATUS_UNAVAILABLE"
    assert validate_queued_candidate_cohort("SBER", {"active_tickers": "SBER"})["reason"] == "ACTIVE_COHORT_UNAVAILABLE"
    assert validate_queued_candidate_cohort("", {"active_tickers": ["SBER"]})["reason"] == "CANDIDATE_TICKER_MISSING"


def test_legacy_selected_tickers_field_remains_supported():
    result = validate_queued_candidate_cohort(
        "sber@misx", {"selected_tickers": ["SBER", "GAZP"]}
    )
    assert result["eligible"] is True
    assert result["ticker"] == "SBER"

def test_screener_status_exception_fails_closed_without_aborting_candidate_worker():
    def broken_status():
        raise RuntimeError("screener unavailable")

    result = read_and_validate_queued_candidate_cohort("SBER", broken_status)

    assert result == {
        "eligible": False,
        "reason": "FUNNEL_STATUS_UNAVAILABLE",
        "ticker": "SBER",
        "active_count": 0,
    }


def test_invalid_status_reader_fails_closed():
    result = read_and_validate_queued_candidate_cohort("SBER", None)

    assert result["eligible"] is False
    assert result["reason"] == "FUNNEL_STATUS_UNAVAILABLE"

