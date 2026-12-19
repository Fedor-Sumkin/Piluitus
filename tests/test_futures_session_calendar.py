from datetime import date, datetime, timezone
import pytest

from futures.session_calendar import FuturesSessionCalendar


def _profile(**changes):
    value = {
        "timezone": "Europe/Moscow",
        "source": "FINAM_ASSET_SCHEDULE",
        "verified": True,
        "weekly_sessions": {
            "0": [{"start": "10:00", "end": "18:50"}, {"start": "19:00", "end": "03:50", "end_day_offset": 1}],
            "1": [{"start": "10:00", "end": "18:50"}],
            "2": [{"start": "10:00", "end": "18:50"}],
            "3": [{"start": "10:00", "end": "18:50"}],
            "4": [{"start": "10:00", "end": "18:50"}],
        },
        "holidays": [],
        "special_sessions": {},
    }
    value.update(changes)
    return value


def test_resolves_open_session_with_exact_timezone():
    calendar = FuturesSessionCalendar({"SI-3.27@RTSX": _profile()})
    result = calendar.resolve(
        "SI-3.27@RTSX", datetime(2026, 12, 8, 10, 30, tzinfo=timezone.utc)
    )
    assert result["status"] == "OPEN"
    assert result["is_open"] is True
    assert result["session_start"] == "2026-12-08T10:00:00+03:00"


def test_resolves_overnight_session_from_previous_session_date():
    calendar = FuturesSessionCalendar({"SI-3.27@RTSX": _profile()})
    result = calendar.resolve(
        "SI-3.27@RTSX", datetime(2026, 12, 7, 22, 0, tzinfo=timezone.utc)
    )
    assert result["status"] == "OPEN"
    assert result["session_date"] == "2026-12-07"
    assert result["session_end"] == "2026-12-08T03:50:00+03:00"


def test_holiday_and_special_session_override_weekly_schedule():
    profile = _profile(
        holidays=["2026-12-08"],
        special_sessions={"2026-12-09": [{"start": "12:00", "end": "14:00"}]},
    )
    calendar = FuturesSessionCalendar({"SI-3.27@RTSX": profile})
    closed = calendar.resolve(
        "SI-3.27@RTSX", datetime(2026, 12, 8, 10, 30, tzinfo=timezone.utc)
    )
    assert closed["status"] == "CLOSED"
    opened = calendar.resolve(
        "SI-3.27@RTSX", datetime(2026, 12, 9, 10, 30, tzinfo=timezone.utc)
    )
    assert opened["status"] == "OPEN"
    assert opened["session_start"] == "2026-12-09T12:00:00+03:00"


def test_special_session_can_override_holiday_closure():
    profile = _profile(
        holidays=["2026-12-08"],
        special_sessions={"2026-12-08": [{"start": "12:00", "end": "14:00"}]},
    )
    calendar = FuturesSessionCalendar({"SI-3.27@RTSX": profile})

    result = calendar.resolve(
        "SI-3.27@RTSX", datetime(2026, 12, 8, 10, 30, tzinfo=timezone.utc)
    )

    assert result["status"] == "OPEN"
    assert result["is_open"] is True
    assert result["session_start"] == "2026-12-08T12:00:00+03:00"
    assert result["source"] == "FINAM_ASSET_SCHEDULE"


def test_empty_special_session_explicitly_closes_weekly_open_day():
    profile = _profile(
        special_sessions={"2026-12-08": []},
    )
    calendar = FuturesSessionCalendar({"SI-3.27@RTSX": profile})

    result = calendar.resolve(
        "SI-3.27@RTSX", datetime(2026, 12, 8, 10, 30, tzinfo=timezone.utc)
    )

    assert result["status"] == "CLOSED"
    assert result["is_open"] is False
    assert result["reason"] == "OUTSIDE_VERIFIED_SESSION"


def test_missing_unverified_and_invalid_profiles_fail_closed():
    assert FuturesSessionCalendar({}).profile_status("SI-3.27@RTSX")["reason"] == "SESSION_CALENDAR_MISSING"
    assert FuturesSessionCalendar({"SI-3.27@RTSX": _profile(verified=False)}).profile_status("SI-3.27@RTSX")["reason"] == "SESSION_CALENDAR_UNVERIFIED"
    bad = _profile(weekly_sessions={"0": [{"start": "18:00", "end": "10:00"}]})
    assert FuturesSessionCalendar({"SI-3.27@RTSX": bad}).profile_status("SI-3.27@RTSX")["reason"] == "SESSION_CALENDAR_INVALID"


def test_ambiguous_dst_session_time_fails_closed():
    profile = _profile(
        timezone="Europe/Berlin",
        weekly_sessions={"6": [{"start": "02:30", "end": "04:00"}]},
    )
    calendar = FuturesSessionCalendar({"SI-3.27@RTSX": profile})
    result = calendar.resolve(
        "SI-3.27@RTSX", datetime(2026, 10, 25, 0, 30, tzinfo=timezone.utc)
    )
    assert result["status"] == "UNKNOWN"
    assert result["is_open"] is False
    assert result["reason"] == "SESSION_TIME_AMBIGUOUS_IN_TIMEZONE"


def test_nonexistent_dst_session_time_fails_closed():
    profile = _profile(
        timezone="Europe/Berlin",
        weekly_sessions={"6": [{"start": "02:30", "end": "04:00"}]},
    )
    calendar = FuturesSessionCalendar({"SI-3.27@RTSX": profile})
    result = calendar.resolve(
        "SI-3.27@RTSX", datetime(2026, 3, 29, 0, 30, tzinfo=timezone.utc)
    )
    assert result["status"] == "UNKNOWN"
    assert result["is_open"] is False
    assert result["reason"] == "SESSION_TIME_NONEXISTENT_IN_TIMEZONE"


def test_overlapping_session_windows_fail_closed():
    profile = _profile(
        weekly_sessions={"0": [
            {"start": "10:00", "end": "14:00"},
            {"start": "13:00", "end": "15:00"},
        ]},
    )
    calendar = FuturesSessionCalendar({"SI-3.27@RTSX": profile})
    result = calendar.resolve(
        "SI-3.27@RTSX", datetime(2026, 12, 7, 10, 30, tzinfo=timezone.utc)
    )
    assert result["status"] == "UNKNOWN"
    assert result["is_open"] is False
    assert result["reason"] == "SESSION_WINDOWS_OVERLAP"


def test_unknown_symbol_and_naive_time_never_open():
    calendar = FuturesSessionCalendar({"SI-3.27@RTSX": _profile()})
    assert calendar.resolve("BR-3.27@RTSX", datetime.now(timezone.utc))["status"] == "UNKNOWN"
    with pytest.raises(ValueError):
        calendar.resolve("SI-3.27@RTSX", datetime(2026, 12, 8, 12))

def test_duplicate_normalized_symbol_profiles_fail_closed():
    profile = _profile()
    calendar = FuturesSessionCalendar({
        "SI-3.27@RTSX": profile,
        " si-3.27@rtsx ": _profile(verified=False),
    })

    status = calendar.profile_status("SI-3.27@RTSX")

    assert status["ready"] is False
    assert status["reason"] == "SESSION_CALENDAR_INVALID"
    assert status["detail"] == "SESSION_CALENDAR_SYMBOL_DUPLICATE"


def test_duplicate_normalized_weekday_keys_fail_closed():
    profile = _profile(
        weekly_sessions={
            0: [{"start": "10:00", "end": "18:50"}],
            "0": [{"start": "11:00", "end": "18:50"}],
        }
    )
    calendar = FuturesSessionCalendar({"SI-3.27@RTSX": profile})

    status = calendar.profile_status("SI-3.27@RTSX")

    assert status["ready"] is False
    assert status["reason"] == "SESSION_CALENDAR_INVALID"
    assert status["detail"] == "WEEKDAY_DUPLICATE"


def test_duplicate_normalized_special_session_dates_fail_closed():
    profile = _profile(
        special_sessions={
            "2026-12-08": [{"start": "10:00", "end": "12:00"}],
            date(2026, 12, 8): [{"start": "13:00", "end": "15:00"}],
        }
    )
    calendar = FuturesSessionCalendar({"SI-3.27@RTSX": profile})

    status = calendar.profile_status("SI-3.27@RTSX")

    assert status["ready"] is False
    assert status["reason"] == "SESSION_CALENDAR_INVALID"
    assert status["detail"] == "SPECIAL_SESSION_DATE_DUPLICATE"


def test_non_mapping_symbol_profile_is_reported_as_invalid_not_missing():
    calendar = FuturesSessionCalendar({"SI-3.27@RTSX": []})

    status = calendar.profile_status("SI-3.27@RTSX")

    assert status["ready"] is False
    assert status["reason"] == "SESSION_CALENDAR_INVALID"
    assert status["detail"] == "SESSION_CALENDAR_PROFILE_INVALID"




def test_finam_schedule_profile_uses_exact_absolute_intervals():
    from futures.session_calendar import finam_schedule_to_calendar_profile

    profile = finam_schedule_to_calendar_profile({
        "symbol": "RIH7@RTSX",
        "sessions": [{
            "type": "TRADE",
            "interval": {
                "start_time": "2026-12-15T10:00:00+03:00",
                "end_time": "2026-12-15T18:50:00+03:00",
            },
        }],
    })
    calendar = FuturesSessionCalendar({"RIH7@RTSX": profile})
    result = calendar.resolve(
        "RIH7@RTSX", datetime(2026, 12, 15, 8, 0, tzinfo=timezone.utc)
    )
    assert result["status"] == "OPEN"
    assert result["source"] == "FINAM_ASSET_SCHEDULE"


def test_finam_schedule_profile_handles_overnight_protobuf_timestamps():
    from futures.session_calendar import finam_schedule_to_calendar_profile

    start = datetime(2026, 12, 15, 16, 0, tzinfo=timezone.utc)
    end = datetime(2026, 12, 16, 0, 50, tzinfo=timezone.utc)

    def proto(value):
        return {"seconds": int(value.timestamp()), "nanos": 0}

    profile = finam_schedule_to_calendar_profile({
        "sessions": [{
            "type": "TRADE",
            "interval": {"start_time": proto(start), "end_time": proto(end)}
        }]
    })
    result = FuturesSessionCalendar({"RIH7@RTSX": profile}).resolve(
        "RIH7@RTSX", datetime(2026, 12, 16, 0, 0, tzinfo=timezone.utc)
    )
    assert result["status"] == "OPEN"
    assert result["session_date"] == "2026-12-15"


def test_finam_schedule_rejects_timezone_naive_timestamps():
    from futures.session_calendar import finam_schedule_to_calendar_profile

    payload = {"sessions": [{
        "type": "TRADE",
        "interval": {
            "start_time": "2026-12-15T10:00:00",
            "end_time": "2026-12-15T18:00:00",
        }
    }]}
    try:
        finam_schedule_to_calendar_profile(payload)
    except ValueError as exc:
        assert str(exc) == "FINAM_SCHEDULE_TIMEZONE_MISSING"
    else:
        raise AssertionError("timezone-naive Finam schedule must be blocked")

def test_finam_schedule_profile_preserves_second_and_microsecond_boundaries():
    from futures.session_calendar import finam_schedule_to_calendar_profile

    profile = finam_schedule_to_calendar_profile({
        "symbol": "RIH7@RTSX",
        "sessions": [{
            "type": "TRADE",
            "interval": {
                "start_time": "2026-12-15T10:00:15.125+03:00",
                "end_time": "2026-12-15T10:00:16.250+03:00",
            },
        }],
    })
    window = profile["special_sessions"]["2026-12-15"][0]
    assert window["start"] == "10:00:15.125000"
    assert window["end"] == "10:00:16.250000"

    calendar = FuturesSessionCalendar({"RIH7@RTSX": profile})
    before = calendar.resolve(
        "RIH7@RTSX",
        datetime(2026, 12, 15, 7, 0, 15, 124000, tzinfo=timezone.utc),
    )
    active = calendar.resolve(
        "RIH7@RTSX",
        datetime(2026, 12, 15, 7, 0, 15, 125000, tzinfo=timezone.utc),
    )
    at_end = calendar.resolve(
        "RIH7@RTSX",
        datetime(2026, 12, 15, 7, 0, 16, 250000, tzinfo=timezone.utc),
    )
    assert before["status"] == "CLOSED"
    assert active["status"] == "OPEN"
    assert at_end["status"] == "CLOSED"


def test_finam_schedule_profile_preserves_protobuf_timestamp_nanos_to_microseconds():
    from futures.session_calendar import finam_schedule_to_calendar_profile

    profile = finam_schedule_to_calendar_profile({
        "sessions": [{
            "type": "TRADE",
            "interval": {
                "start_time": {"seconds": 1797325215, "nanos": 123000000},
                "end_time": {"seconds": 1797325216, "nanos": 456000000},
            },
        }],
    })
    windows = next(iter(profile["special_sessions"].values()))
    assert windows[0]["start"].endswith(":15.123000")
    assert windows[0]["end"].endswith(":16.456000")


def test_finam_schedule_rejects_unrepresentable_submicrosecond_timestamp():
    from futures.session_calendar import finam_schedule_to_calendar_profile

    with pytest.raises(ValueError) as exc:
        finam_schedule_to_calendar_profile({
            "sessions": [{
                "type": "TRADE",
                "interval": {
                    "start_time": {"seconds": 1797325215, "nanos": 1},
                    "end_time": {"seconds": 1797325216, "nanos": 0},
                },
            }],
        })
    assert str(exc.value) == "FINAM_SCHEDULE_SUBMICROSECOND_PRECISION_UNSUPPORTED"


def test_manual_calendar_profiles_accept_seconds_without_rounding():
    calendar = FuturesSessionCalendar({
        "RIH7@RTSX": _profile(
            weekly_sessions={
                "0": [{"start": "10:00:15", "end": "10:00:16"}],
            },
        ),
    })
    result = calendar.resolve(
        "RIH7@RTSX",
        datetime(2026, 12, 7, 7, 0, 15, tzinfo=timezone.utc),
    )
    assert result["status"] == "OPEN"
    assert result["session_start"] == "2026-12-07T10:00:15+03:00"




def test_finam_schedule_uses_only_trade_intervals_and_reports_other_types():
    from futures.session_calendar import finam_schedule_to_calendar_profile

    profile = finam_schedule_to_calendar_profile({
        "symbol": "RIH7@RTSX",
        "sessions": [
            {
                "type": "TRADE",
                "interval": {
                    "start_time": "2026-12-15T10:00:00+03:00",
                    "end_time": "2026-12-15T12:00:00+03:00",
                },
            },
            {
                "type": "AUCTION",
                "interval": {
                    "start_time": "2026-12-15T12:00:00+03:00",
                    "end_time": "2026-12-15T12:15:00+03:00",
                },
            },
            {
                "type": "UNKNOWN_SESSION_TYPE",
                "interval": {
                    "start_time": "2026-12-15T12:15:00+03:00",
                    "end_time": "2026-12-15T12:20:00+03:00",
                },
            },
            {
                "type": "CLEARING",
                "interval": {
                    "start_time": "2026-12-15T12:20:00+03:00",
                    "end_time": "2026-12-15T13:00:00+03:00",
                },
            },
            {
                "type": "TRADE",
                "interval": {
                    "start_time": "2026-12-15T13:00:00+03:00",
                    "end_time": "2026-12-15T18:50:00+03:00",
                },
            },
        ],
    })

    windows = profile["special_sessions"]["2026-12-15"]
    assert [(item["start"], item["end"]) for item in windows] == [
        ("10:00:00", "12:00:00"),
        ("13:00:00", "18:50:00"),
    ]
    assert profile["excluded_session_types"] == {
        "AUCTION": 1, "CLEARING": 1, "UNKNOWN_SESSION_TYPE": 1
    }

    calendar = FuturesSessionCalendar({"RIH7@RTSX": profile})
    assert calendar.resolve(
        "RIH7@RTSX", datetime(2026, 12, 15, 8, 30, tzinfo=timezone.utc)
    )["status"] == "OPEN"
    assert calendar.resolve(
        "RIH7@RTSX", datetime(2026, 12, 15, 9, 30, tzinfo=timezone.utc)
    )["status"] == "CLOSED"


def test_finam_schedule_requires_explicit_session_type():
    from futures.session_calendar import finam_schedule_to_calendar_profile

    with pytest.raises(ValueError) as exc:
        finam_schedule_to_calendar_profile({
            "sessions": [{
                "interval": {
                    "start_time": "2026-12-15T10:00:00+03:00",
                    "end_time": "2026-12-15T18:00:00+03:00",
                },
            }],
        })
    assert str(exc.value) == "FINAM_SCHEDULE_SESSION_TYPE_MISSING"


def test_finam_schedule_with_no_trade_intervals_fails_closed():
    from futures.session_calendar import finam_schedule_to_calendar_profile

    with pytest.raises(ValueError) as exc:
        finam_schedule_to_calendar_profile({
            "sessions": [{
                "type": "CLEARING",
                "interval": {
                    "start_time": "2026-12-15T10:00:00+03:00",
                    "end_time": "2026-12-15T18:00:00+03:00",
                },
            }],
        })
    assert str(exc.value) == "FINAM_SCHEDULE_TRADE_INTERVALS_MISSING"



def test_finam_schedule_diagnostics_reports_unrecognized_provider_session_types():
    from futures.session_calendar import finam_schedule_diagnostics

    summary = finam_schedule_diagnostics({
        "sessions": [
            {
                "type": "TRADE_SESSION",
                "interval": {
                    "start_time": "2026-12-15T10:00:00+03:00",
                    "end_time": "2026-12-15T18:50:00+03:00",
                },
            },
            {
                "type": "CLEARING",
                "interval": {"start_time": "x"},
            },
            {
                "interval": None,
            },
        ],
    })

    assert summary == {
        "session_count": 3,
        "session_types": {
            "<MISSING>": 1,
            "CLEARING": 1,
            "TRADE_SESSION": 1,
        },
        "interval_shapes": {
            "<MISSING>": 1,
            "start_time": 1,
            "end_time+start_time": 1,
        },
    }

def test_finam_schedule_accepts_only_documented_trade_session_label():
    from futures.session_calendar import finam_schedule_to_calendar_profile

    profile = finam_schedule_to_calendar_profile({
        "symbol": "SIH7@RTSX",
        "sessions": [
            {"type": "TRADE", "interval": {
                "start_time": "2026-12-18T09:00:00+03:00",
                "end_time": "2026-12-18T18:50:00+03:00",
            }},
            {"type": "EARLY_TRADING", "interval": {
                "start_time": "2026-12-18T07:00:00+03:00",
                "end_time": "2026-12-18T09:00:00+03:00",
            }},
            {"type": "CORE_TRADING", "interval": {
                "start_time": "2026-12-18T09:00:00+03:00",
                "end_time": "2026-12-18T18:50:00+03:00",
            }},
            {"type": "LATE_TRADING", "interval": {
                "start_time": "2026-12-18T19:05:00+03:00",
                "end_time": "2026-12-18T23:50:00+03:00",
            }},
            {"type": "TRADE_SESSION", "interval": {
                "start_time": "2026-12-18T08:00:00+03:00",
                "end_time": "2026-12-18T09:00:00+03:00",
            }},
            {"type": "OPENING_AUCTION", "interval": {
                "start_time": "2026-12-18T08:50:00+03:00",
                "end_time": "2026-12-18T09:00:00+03:00",
            }},
            {"type": "CLEARING", "interval": {
                "start_time": "2026-12-18T18:50:00+03:00",
                "end_time": "2026-12-18T19:05:00+03:00",
            }},
            {"type": "CLOSED", "interval": {
                "start_time": "2026-12-18T23:50:00+03:00",
                "end_time": "2026-12-19T07:00:00+03:00",
            }},
            {"type": "FUTURE_UNKNOWN_LABEL", "interval": {
                "start_time": "2026-12-18T06:00:00+03:00",
                "end_time": "2026-12-18T07:00:00+03:00",
            }},
        ],
    })

    assert profile["session_type_policy"] == "FINAM_TRADING_SESSION_TYPES_V1"
    assert profile["special_sessions"]["2026-12-18"] == [
        {"start": "09:00:00", "end": "18:50:00", "end_day_offset": 0},
    ]
    assert profile["excluded_session_types"] == {
        "CLEARING": 1,
        "CLOSED": 1,
        "CORE_TRADING": 1,
        "EARLY_TRADING": 1,
        "FUTURE_UNKNOWN_LABEL": 1,
        "LATE_TRADING": 1,
        "OPENING_AUCTION": 1,
        "TRADE_SESSION": 1,
    }

        "symbol": "SIH7@RTSX",
        "sessions": [
            {"type": "EARLY_TRADING", "interval": {
                "start_time": "2026-12-18T07:00:00+03:00",
                "end_time": "2026-12-18T09:00:00+03:00",
            }},
            {"type": "CORE_TRADING", "interval": {
                "start_time": "2026-12-18T09:00:00+03:00",
                "end_time": "2026-12-18T18:50:00+03:00",
            }},
            {"type": "LATE_TRADING", "interval": {
                "start_time": "2026-12-18T19:05:00+03:00",
                "end_time": "2026-12-18T23:50:00+03:00",
            }},
            {"type": "OPENING_AUCTION", "interval": {
                "start_time": "2026-12-18T08:50:00+03:00",
                "end_time": "2026-12-18T09:00:00+03:00",
            }},
            {"type": "CLEARING", "interval": {
                "start_time": "2026-12-18T18:50:00+03:00",
                "end_time": "2026-12-18T19:05:00+03:00",
            }},
            {"type": "CLOSED", "interval": {
                "start_time": "2026-12-18T23:50:00+03:00",
                "end_time": "2026-12-19T07:00:00+03:00",
            }},
            {"type": "FUTURE_UNKNOWN_LABEL", "interval": {
                "start_time": "2026-12-18T06:00:00+03:00",
                "end_time": "2026-12-18T07:00:00+03:00",
            }},
        ],
    })

    assert profile["session_type_policy"] == "FINAM_TRADING_SESSION_TYPES_V1"
    assert profile["special_sessions"]["2026-12-18"] == [
        {"start": "07:00:00", "end": "09:00:00", "end_day_offset": 0},
        {"start": "09:00:00", "end": "18:50:00", "end_day_offset": 0},
        {"start": "19:05:00", "end": "23:50:00", "end_day_offset": 0},
    ]
    assert profile["excluded_session_types"] == {
        "CLEARING": 1,
        "CLOSED": 1,
        "FUTURE_UNKNOWN_LABEL": 1,
        "OPENING_AUCTION": 1,
    }

    calendar = FuturesSessionCalendar({"SIH7@RTSX": profile})
    assert calendar.resolve(
        "SIH7@RTSX", datetime(2026, 12, 18, 5, 0, tzinfo=timezone.utc)
    )["is_open"] is True
    assert calendar.resolve(
        "SIH7@RTSX", datetime(2026, 12, 18, 15, 0, tzinfo=timezone.utc)
    )["is_open"] is True
    assert calendar.resolve(
        "SIH7@RTSX", datetime(2026, 12, 18, 17, 0, tzinfo=timezone.utc)
    )["is_open"] is True
    assert calendar.resolve(
        "SIH7@RTSX", datetime(2026, 12, 18, 16, 0, tzinfo=timezone.utc)
    )["is_open"] is False
