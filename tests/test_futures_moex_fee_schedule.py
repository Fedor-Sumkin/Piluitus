from datetime import datetime, timezone
from decimal import Decimal

from futures.moex_fee_schedule import (
    MOEX_FORTS_SECURITIES_URL,
    MoexFuturesFeeScheduleProvider,
)


def _iss_payload(*rows):
    columns = [
        "SECID", "BUYSELLFEE", "SCALPERFEE", "NEGOTIATEDFEE",
        "EXERCISEFEE", "TRADE_SESSION_DATE", "SYSTIME",
    ]
    return {"securities": {
        "columns": columns,
        "data": [list(row) for row in rows],
    }}


def _row(secid, buy="3.93", scalper="1.96", negotiated="1.31", exercise="1.31"):
    return (
        secid, buy, scalper, negotiated, exercise,
        "2026-12-22", "2026-12-22 16:00:00",
    )


def test_provider_requests_only_fee_metadata_for_exact_rtsx_symbols():
    calls = []

    def fetch(url, timeout):
        calls.append((url, timeout))
        return _iss_payload(
            _row("SiH7"),
            _row("CRH7", buy="0.59", scalper="0.29", negotiated="0.19", exercise="0.19"),
        )

    provider = MoexFuturesFeeScheduleProvider(fetch_json=fetch)
    result = provider.refresh(
        ["SIH7@RTSX", "CRH7@RTSX", "IGNORED@OTHER"],
        now=datetime(2026, 12, 22, 14, 30, tzinfo=timezone.utc),
        security_id_aliases={"SIH7": "SiH7"},
    )
    assert result["status"] == "AVAILABLE"
    assert set(result["schedules"]) == {"SIH7@RTSX", "CRH7@RTSX"}
    assert calls and MOEX_FORTS_SECURITIES_URL in calls[0][0]
    assert "BUYSELLFEE" in calls[0][0]
    assert "securities=CRH7%2CSiH7" in calls[0][0]
    assert "MARKETDATA" not in calls[0][0].upper()
    si = result["schedules"]["SIH7@RTSX"]
    assert si.security_id == "SiH7"
    mapping = si.to_paper_fee_mapping()
    assert mapping["fee_scope"] == "MOEX_EXCHANGE_PASSTHROUGH"
    assert mapping["round_trip_per_contract"] == "7.86"
    assert mapping["execution_per_contract"] == "3.93"
    assert mapping["moex_scalper_fee"] == "1.96"
    assert mapping["moex_exercise_fee"] == "1.31"
    assert mapping["effective_from"] == mapping["effective_until"] == "2026-12-22"


def test_provider_fails_closed_for_stale_or_missing_security_fees():
    provider = MoexFuturesFeeScheduleProvider(
        fetch_json=lambda url, timeout: _iss_payload(_row("SIH7"))
    )
    stale = provider.refresh(
        ["SIH7@RTSX"],
        now=datetime(2026, 12, 23, 18, 0, tzinfo=timezone.utc),
        max_age_sec=3600,
    )
    assert stale["status"] == "UNAVAILABLE"
    assert stale["missing_symbols"] == ["SIH7@RTSX"]
    missing = provider.refresh(
        ["CRH7@RTSX"],
        now=datetime(2026, 12, 22, 14, 30, tzinfo=timezone.utc),
    )
    assert missing["status"] == "UNAVAILABLE"
    assert missing["errors"]["CRH7@RTSX"] == "MOEX_FEE_SECURITY_NOT_FOUND"


def test_provider_rejects_non_rtsx_and_unqualified_symbols_without_network():
    called = False

    def fetch(url, timeout):
        nonlocal called
        called = True
        return {}

    provider = MoexFuturesFeeScheduleProvider(fetch_json=fetch)
    result = provider.refresh(["SIH7", "SIH7@MOEX", "bad symbol@RTSX"])
    assert result["status"] == "NO_SYMBOLS"
    assert not called


def test_provider_uses_exact_moex_case_sensitive_security_alias():
    calls = []

    def fetch(url, timeout):
        calls.append(url)
        return _iss_payload(_row("SiH7"))

    provider = MoexFuturesFeeScheduleProvider(fetch_json=fetch)
    result = provider.refresh(
        ["SIH7@RTSX"],
        now=datetime(2026, 12, 22, 14, 30, tzinfo=timezone.utc),
        security_id_aliases={"SIH7": "SiH7"},
    )
    assert result["status"] == "AVAILABLE"
    assert result["schedules"]["SIH7@RTSX"].security_id == "SiH7"
    assert "securities=SiH7" in calls[0]
