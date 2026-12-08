import pytest

from futures.paper_readiness import build_futures_paper_readiness


def _config(enabled=True):
    return {
        "enabled": enabled,
        "starting_equity": "1000000",
        "risk_per_trade_pct": "0.005",
        "max_daily_loss_pct": "0.015",
        "max_margin_utilization_pct": "0.25",
        "max_consecutive_losses": 5,
        "max_open_positions": 2,
        "fees": {
            "SI-3.27@RTSX": {
                "round_trip_per_contract": "5",
                "execution_per_contract": "2.5",
                "exit_per_contract": "2.5",
                "source": "FINAM_OFFICIAL_TARIFF",
                "verified": True,
            }
        },
    }


def test_default_disabled_policy_never_reports_execution_ready():
    result = build_futures_paper_readiness({"enabled": False}, [])
    assert result["status"] == "DISABLED"
    assert result["execution_started"] is False
    assert result["execution_routed"] is False
    assert "FUTURES_PAPER_DISABLED" in result["reasons"]


def test_invalid_enabled_policy_fails_closed_with_reason():
    result = build_futures_paper_readiness({"enabled": True}, [])
    assert result["status"] == "INVALID_CONFIGURATION"
    assert result["ready_contract_count"] == 0
    assert result["execution_started"] is False


def test_contract_requires_fresh_book_and_verified_fees():
    rows = [
        {"symbol": "SI-3.27@RTSX", "paper_readiness": True, "readiness_reasons": []},
        {"symbol": "BR-3.27@RTSX", "paper_readiness": True, "readiness_reasons": []},
        {"symbol": "RI-3.27@RTSX", "paper_readiness": False, "readiness_reasons": ["STALE_BOOK"]},
    ]
    result = build_futures_paper_readiness(_config(), rows)
    assert result["status"] == "READY_FOR_EXPLICIT_START"
    assert result["ready_contract_count"] == 1
    assert result["contracts"][0]["verified_fees"] is True
    assert "VERIFIED_FEE_SCHEDULE_MISSING" in result["contracts"][1]["reasons"]
    assert "STALE_BOOK" in result["contracts"][2]["reasons"]
    assert result["execution_started"] is False


def test_enabled_policy_without_any_ready_contract_is_blocked():
    result = build_futures_paper_readiness(
        _config(),
        [{"symbol": "SI-3.27@RTSX", "paper_readiness": False, "readiness_reasons": ["STALE_BOOK"]}],
    )
    assert result["status"] == "BLOCKED"
    assert result["ready_contract_count"] == 0
    assert "NO_CONTRACT_WITH_VERIFIED_FEES_AND_FRESH_BOOK" in result["reasons"]
