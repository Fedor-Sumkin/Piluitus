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
        "execution_profiles": {
            "SI-3.27@RTSX": {
                "stop_distance_ticks": 8, "slippage_ticks_per_side": "1",
                "latency_ms": "0", "adverse_selection_ticks": "0",
                "source": "TEST_VERIFIED_EXECUTION_MODEL", "verified": True,
            }
        },
        "exit_profiles": {
            "SI-3.27@RTSX": {
                "stop_distance_ticks": 8, "take_profit_r": "2",
                "breakeven_arm_r": "0.75", "breakeven_buffer_ticks": 0,
                "trailing_arm_r": "1.5", "trailing_distance_r": "0.75",
                "partial_profit_arm_r": "0.5", "partial_profit_fraction": "0.5",
                "retry_interval_sec": "2", "source": "TEST_VERIFIED_EXIT_MODEL", "verified": True
            }
        },
        "fees": {
            "SI-3.27@RTSX": {
                "currency": "RUB",

                "fee_scope": "FINAM_CLIENT_ACTUAL", "source_url": "https://example.test/finam-client-tariff.pdf", "effective_from": "2026-01-01", "round_trip_per_contract": "5",
                "execution_per_contract": "2.5",
                "exit_per_contract": "2.5",
                "source": "FINAM_OFFICIAL_TARIFF",
                "verified": True,
            }
        },
    }


def _sessions(verified=True):
    return {
        "SI-3.27@RTSX": {
            "timezone": "Europe/Moscow",
            "source": "FINAM_OFFICIAL_SCHEDULE",
            "verified": verified,
            "weekly_sessions": {
                "0": [{"start": "10:00", "end": "18:50"}],
                "1": [{"start": "10:00", "end": "18:50"}],
                "2": [{"start": "10:00", "end": "18:50"}],
                "3": [{"start": "10:00", "end": "18:50"}],
                "4": [{"start": "10:00", "end": "18:50"}],
            },
        }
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


def test_contract_requires_fresh_book_verified_fees_and_session_calendar():
    rows = [
        {"symbol": "SI-3.27@RTSX", "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True, "readiness_reasons": []},
        {"symbol": "BR-3.27@RTSX", "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True, "readiness_reasons": []},
        {"symbol": "RI-3.27@RTSX", "paper_readiness": False, "readiness_reasons": ["STALE_BOOK"]},
    ]
    result = build_futures_paper_readiness(_config(), rows, _sessions())
    assert result["status"] == "READY_FOR_EXPLICIT_START"
    assert result["ready_contract_count"] == 1
    assert result["contracts"][0]["verified_fees"] is True
    assert result["contracts"][0]["verified_session_calendar"] is True
    assert "VERIFIED_FEE_SCHEDULE_MISSING" in result["contracts"][1]["reasons"]
    assert "SESSION_CALENDAR_MISSING" in result["contracts"][1]["reasons"]
    assert "STALE_BOOK" in result["contracts"][2]["reasons"]
    assert result["execution_started"] is False


def test_missing_or_unverified_session_profile_blocks_contract():
    rows = [{"symbol": "SI-3.27@RTSX", "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True, "readiness_reasons": []}]
    missing = build_futures_paper_readiness(_config(), rows)
    assert missing["status"] == "BLOCKED"
    assert "SESSION_CALENDAR_MISSING" in missing["contracts"][0]["reasons"]
    unverified = build_futures_paper_readiness(_config(), rows, _sessions(verified=False))
    assert unverified["status"] == "BLOCKED"
    assert "SESSION_CALENDAR_UNVERIFIED" in unverified["contracts"][0]["reasons"]


def test_enabled_policy_without_any_ready_contract_is_blocked():
    result = build_futures_paper_readiness(
        _config(),
        [{"symbol": "SI-3.27@RTSX", "paper_readiness": False, "readiness_reasons": ["STALE_BOOK"]}],
        _sessions(),
    )
    assert result["status"] == "BLOCKED"
    assert result["ready_contract_count"] == 0
    assert "NO_CONTRACT_WITH_VERIFIED_FEES_BOOK_AND_SESSION" in result["reasons"]


def test_missing_or_unverified_execution_profile_blocks_contract():
    rows = [{"symbol": "SI-3.27@RTSX", "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True, "readiness_reasons": []}]
    config = _config()
    config["execution_profiles"] = {}
    missing = build_futures_paper_readiness(config, rows, _sessions())
    assert missing["status"] == "BLOCKED"
    assert "VERIFIED_EXECUTION_PROFILE_MISSING_OR_INVALID" in missing["contracts"][0]["reasons"]
    config["execution_profiles"] = {
        "SI-3.27@RTSX": {"stop_distance_ticks": 8, "slippage_ticks_per_side": "1", "source": "TEST", "verified": False}
    }
    unverified = build_futures_paper_readiness(config, rows, _sessions())
    assert unverified["status"] == "BLOCKED"


def test_latency_and_adverse_selection_must_be_explicit_and_non_negative():
    rows = [{"symbol": "SI-3.27@RTSX", "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True, "readiness_reasons": []}]
    config = _config()
    config["execution_profiles"]["SI-3.27@RTSX"].pop("latency_ms")
    missing = build_futures_paper_readiness(config, rows, _sessions())
    assert missing["status"] == "BLOCKED"
    assert "VERIFIED_EXECUTION_PROFILE_MISSING_OR_INVALID" in missing["contracts"][0]["reasons"]

    config = _config()
    config["execution_profiles"]["SI-3.27@RTSX"]["adverse_selection_ticks"] = "-0.1"
    negative = build_futures_paper_readiness(config, rows, _sessions())
    assert negative["status"] == "BLOCKED"
    assert "VERIFIED_EXECUTION_PROFILE_MISSING_OR_INVALID" in negative["contracts"][0]["reasons"]


@pytest.mark.parametrize(
    "adverse",
    ["0.1", 0.1, "-0.1", "NaN", "Infinity", True, None, [], {}],
)
def test_adverse_selection_requires_finite_non_negative_whole_ticks(adverse):
    rows = [{"symbol": "SI-3.27@RTSX", "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True, "readiness_reasons": []}]
    config = _config()
    config["execution_profiles"]["SI-3.27@RTSX"]["adverse_selection_ticks"] = adverse
    result = build_futures_paper_readiness(config, rows, _sessions())
    assert result["status"] == "BLOCKED"
    assert result["ready_contract_count"] == 0
    assert "VERIFIED_EXECUTION_PROFILE_MISSING_OR_INVALID" in result["contracts"][0]["reasons"]


@pytest.mark.parametrize("adverse", ["0", 0, "1", "1.0", 1])
def test_adverse_selection_accepts_explicit_non_negative_whole_ticks(adverse):
    rows = [{"symbol": "SI-3.27@RTSX", "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True, "readiness_reasons": []}]
    config = _config()
    config["execution_profiles"]["SI-3.27@RTSX"]["adverse_selection_ticks"] = adverse
    result = build_futures_paper_readiness(config, rows, _sessions())
    assert result["status"] == "READY_FOR_EXPLICIT_START"
    assert result["ready_contract_count"] == 1


def test_missing_or_unverified_exit_profile_blocks_contract():
    rows = [{"symbol": "SI-3.27@RTSX", "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True, "readiness_reasons": []}]
    config = _config()
    config["exit_profiles"] = {}
    missing = build_futures_paper_readiness(config, rows, _sessions())
    assert missing["status"] == "BLOCKED"
    assert "VERIFIED_EXIT_PROFILE_MISSING_OR_INVALID" in missing["contracts"][0]["reasons"]
    config = _config()
    config["exit_profiles"]["SI-3.27@RTSX"]["verified"] = False
    unverified = build_futures_paper_readiness(config, rows, _sessions())
    assert unverified["status"] == "BLOCKED"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("take_profit_r", True),
        ("breakeven_arm_r", False),
        ("trailing_arm_r", True),
        ("trailing_distance_r", False),
        ("partial_profit_arm_r", True),
        ("retry_interval_sec", False),
        ("partial_profit_fraction", True),
        ("partial_profit_fraction", False),
        ("take_profit_r", "NaN"),
        ("trailing_arm_r", "Infinity"),
        ("retry_interval_sec", "-1"),
        ("partial_profit_fraction", "1"),
    ],
)
def test_exit_profile_decimal_fields_reject_booleans_non_finite_and_out_of_range(
    field, value,
):
    rows = [{"symbol": "SI-3.27@RTSX", "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True, "readiness_reasons": []}]
    config = _config()
    config["exit_profiles"]["SI-3.27@RTSX"][field] = value
    result = build_futures_paper_readiness(config, rows, _sessions())
    assert result["status"] == "BLOCKED"
    assert result["ready_contract_count"] == 0
    assert "VERIFIED_EXIT_PROFILE_MISSING_OR_INVALID" in result["contracts"][0]["reasons"]


@pytest.mark.parametrize("source", ["", "unknown", "unconfirmed", "none", "n/a", None, 123])
def test_execution_and_exit_profiles_require_verified_text_sources(source):
    rows = [{"symbol": "SI-3.27@RTSX", "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True, "readiness_reasons": []}]
    config = _config()
    config["execution_profiles"]["SI-3.27@RTSX"]["source"] = source
    execution = build_futures_paper_readiness(config, rows, _sessions())
    assert execution["status"] == "BLOCKED"
    assert "VERIFIED_EXECUTION_PROFILE_MISSING_OR_INVALID" in execution["contracts"][0]["reasons"]

    config = _config()
    config["exit_profiles"]["SI-3.27@RTSX"]["source"] = source
    exit_result = build_futures_paper_readiness(config, rows, _sessions())
    assert exit_result["status"] == "BLOCKED"
    assert "VERIFIED_EXIT_PROFILE_MISSING_OR_INVALID" in exit_result["contracts"][0]["reasons"]


def test_exit_stop_distance_must_match_entry_execution_profile():
    rows = [{"symbol": "SI-3.27@RTSX", "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True, "readiness_reasons": []}]
    config = _config()
    config["exit_profiles"]["SI-3.27@RTSX"]["stop_distance_ticks"] = 9
    result = build_futures_paper_readiness(config, rows, _sessions())
    assert result["status"] == "BLOCKED"


def test_enabled_adaptive_exit_policy_requires_verified_profile():
    rows = [{"symbol": "SI-3.27@RTSX", "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True, "readiness_reasons": []}]
    config = _config()
    config["exit_profiles"]["SI-3.27@RTSX"]["adaptive"] = {
        "enabled": True, "flow_support_threshold": 0.05,
        "weakening_observations": 3, "scenario_reversal_confirmations": 2,
        "source": "TEST", "verified": False,
    }
    result = build_futures_paper_readiness(config, rows, _sessions())
    assert result["status"] == "BLOCKED"
    assert "VERIFIED_EXIT_PROFILE_MISSING_OR_INVALID" in result["contracts"][0]["reasons"]


@pytest.mark.parametrize("flag", ["false", "true", 0, 1, None, [], {}])
def test_contract_readiness_flag_requires_an_actual_boolean(flag):
    rows = [{"symbol": "SI-3.27@RTSX", "paper_readiness": flag, "readiness_reasons": []}]
    result = build_futures_paper_readiness(_config(), rows, _sessions())
    assert result["status"] == "BLOCKED"
    assert result["ready_contract_count"] == 0
    assert result["contracts"][0]["ready"] is False
    assert "CONTRACT_READINESS_FLAG_INVALID" in result["contracts"][0]["reasons"]


def test_false_readiness_flag_cannot_be_overridden_by_empty_or_missing_reasons():
    for reasons in ([], None):
        result = build_futures_paper_readiness(
            _config(),
            [{"symbol": "SI-3.27@RTSX", "paper_readiness": False, "readiness_reasons": reasons}],
            _sessions(),
        )
        assert result["status"] == "BLOCKED"
        assert result["ready_contract_count"] == 0
        assert "CONTRACT_OR_BOOK_NOT_READY" in result["contracts"][0]["reasons"]


def test_duplicate_contract_rows_are_never_counted_as_ready():
    rows = [
        {"symbol": "SI-3.27@RTSX", "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True, "readiness_reasons": []},
        {"symbol": "SI-3.27@RTSX", "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True, "readiness_reasons": []},
    ]
    result = build_futures_paper_readiness(_config(), rows, _sessions())
    assert result["status"] == "BLOCKED"
    assert result["ready_contract_count"] == 0
    assert all("DUPLICATE_CONTRACT_READINESS_ROW" in row["reasons"] for row in result["contracts"])


def test_malformed_contract_rows_and_reason_collections_fail_closed():
    result = build_futures_paper_readiness(
        _config(),
        [
            None,
            {"symbol": "SI-3.27@RTSX", "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True, "readiness_reasons": "STALE_BOOK"},
        ],
        _sessions(),
    )
    assert result["status"] == "BLOCKED"
    assert result["ready_contract_count"] == 0
    assert result["contracts"][0]["reasons"] == ["CONTRACT_READINESS_ROW_INVALID"]
    assert "CONTRACT_READINESS_REASONS_INVALID" in result["contracts"][1]["reasons"]


def test_non_sequence_contract_input_fails_closed():
    result = build_futures_paper_readiness(_config(), "not-a-contract-list", _sessions())
    assert result["status"] == "BLOCKED"
    assert result["ready_contract_count"] == 0
    assert "CONTRACT_READINESS_INPUT_INVALID" in result["reasons"]



@pytest.mark.parametrize("bad_calendars", [[], "not-a-calendar", 42])
def test_malformed_top_level_session_calendar_fails_closed_without_raising(bad_calendars):
    rows = [{"symbol": "SI-3.27@RTSX", "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True, "readiness_reasons": []}]
    result = build_futures_paper_readiness(_config(), rows, bad_calendars)

    assert result["status"] == "BLOCKED"
    assert result["ready_contract_count"] == 0
    assert "SESSION_CALENDAR_INPUT_INVALID" in result["reasons"]
    assert "SESSION_CALENDAR_MISSING" in result["contracts"][0]["reasons"]
    assert result["execution_started"] is False
    assert result["execution_routed"] is False



def test_explicitly_allowed_provisional_execution_and_exit_profiles_enable_calibration():
    rows = [{"symbol": "SI-3.27@RTSX", "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True, "readiness_reasons": []}]
    config = _config()
    config["allow_provisional_profiles"] = True
    execution = config["execution_profiles"]["SI-3.27@RTSX"]
    execution.update({
        "source": "INITIAL_PAPER_CALIBRATION_ASSUMPTION",
        "verified": False,
        "provisional": True,
    })
    exit_profile = config["exit_profiles"]["SI-3.27@RTSX"]
    exit_profile.update({
        "source": "INITIAL_PAPER_CALIBRATION_ASSUMPTION",
        "verified": False,
        "provisional": True,
    })

    result = build_futures_paper_readiness(config, rows, _sessions())

    assert result["status"] == "READY_FOR_EXPLICIT_START"
    assert result["profile_mode"] == "PROVISIONAL_CALIBRATION"
    assert result["ready_contract_count"] == 1
    assert result["warnings"] == [
        "PROVISIONAL_ASSUMPTIONS_ACTIVE_PAPER_CALIBRATION_ONLY"
    ]
    contract = result["contracts"][0]
    assert contract["execution_profile_accepted"] is True
    assert contract["exit_profile_accepted"] is True
    assert contract["verified_exit_profile"] is False
    assert contract["provisional_exit_profile"] is True


def test_provisional_execution_and_exit_profiles_remain_blocked_without_opt_in():
    rows = [{"symbol": "SI-3.27@RTSX", "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True, "readiness_reasons": []}]
    config = _config()
    execution = config["execution_profiles"]["SI-3.27@RTSX"]
    execution.update({"verified": False, "provisional": True})
    exit_profile = config["exit_profiles"]["SI-3.27@RTSX"]
    exit_profile.update({"verified": False, "provisional": True})

    result = build_futures_paper_readiness(config, rows, _sessions())

    assert result["status"] == "BLOCKED"
    assert result["ready_contract_count"] == 0
    assert "VERIFIED_EXECUTION_PROFILE_MISSING_OR_INVALID" in result["contracts"][0]["reasons"]
    assert "VERIFIED_EXIT_PROFILE_MISSING_OR_INVALID" in result["contracts"][0]["reasons"]



def test_empty_dynamic_fee_map_blocks_contract_readiness_without_invalidating_policy():
    config = _config()
    config["fees"] = {}
    rows = [{
        "symbol": "SI-3.27@RTSX",
        "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True,
        "readiness_reasons": [],
    }]

    result = build_futures_paper_readiness(config, rows, _sessions())

    assert result["status"] == "BLOCKED"
    assert result["ready_contract_count"] == 0
    assert "configuration_error" not in result
    assert result["contracts"][0]["verified_fees"] is False
    assert "VERIFIED_FEE_SCHEDULE_MISSING" in result["contracts"][0]["reasons"]



def test_provisional_order_flow_units_block_paper_by_default():
    rows = [{
        "symbol": "SI-3.27@RTSX",
        "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True,
        "readiness_reasons": [],
        "provisional_market_data_units": True,
        "book_units_verified": False,
        "trade_units_verified": False,
    }]

    result = build_futures_paper_readiness(_config(), rows, _sessions())

    assert result["status"] == "BLOCKED"
    assert result["ready_contract_count"] == 0
    contract = result["contracts"][0]
    assert contract["provisional_market_data_units"] is True
    assert contract["market_data_units_accepted_for_paper"] is False
    assert "PROVISIONAL_ORDER_FLOW_UNITS_NOT_ALLOWED_FOR_PAPER" in contract["reasons"]
    assert "PROVISIONAL_ORDER_FLOW_UNITS_BLOCK_PAPER" in result["warnings"]


def test_provisional_order_flow_units_cannot_be_enabled_for_paper_by_config_override():
    rows = [{
        "symbol": "SI-3.27@RTSX",
        "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True,
        "readiness_reasons": [],
        "provisional_market_data_units": True,
        "book_units_verified": False,
        "trade_units_verified": False,
    }]
    config = _config()
    config["allow_provisional_market_data_units_for_paper"] = True

    result = build_futures_paper_readiness(config, rows, _sessions())

    assert result["status"] == "BLOCKED"
    assert result["ready_contract_count"] == 0
    contract = result["contracts"][0]
    assert contract["market_data_units_accepted_for_paper"] is False
    assert "PROVISIONAL_ORDER_FLOW_UNITS_NOT_ALLOWED_FOR_PAPER" in contract["reasons"]
    assert "PROVISIONAL_PAPER_UNIT_OVERRIDE_UNSUPPORTED" in contract["reasons"]



@pytest.mark.smoke
def test_provisional_market_data_units_cannot_be_enabled_for_paper_by_override():
    config = _config()
    config["allow_provisional_market_data_units_for_paper"] = True
    rows = [{
        "symbol": "SI-3.27@RTSX",
        "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True,
        "readiness_reasons": [],
        "book_units_verified": False,
        "trade_units_verified": False,
        "provisional_market_data_units": True,
        "book_units_verified": False,
        "trade_units_verified": False,
    }]

    result = build_futures_paper_readiness(config, rows, _sessions())

    assert result["status"] == "BLOCKED"
    assert result["ready_contract_count"] == 0
    contract = result["contracts"][0]
    assert contract["book_units_verified"] is False
    assert contract["trade_units_verified"] is False
    assert contract["market_data_units_accepted_for_paper"] is False
    assert "PROVISIONAL_ORDER_FLOW_UNITS_NOT_ALLOWED_FOR_PAPER" in contract["reasons"]
    assert "PROVISIONAL_PAPER_UNIT_OVERRIDE_UNSUPPORTED" in contract["reasons"]


def test_missing_explicit_order_flow_unit_evidence_blocks_contract():
    rows = [{
        "symbol": "SI-3.27@RTSX",
        "paper_readiness": True,
        "readiness_reasons": [],
    }]

    result = build_futures_paper_readiness(_config(), rows, _sessions())

    assert result["status"] == "BLOCKED"
    assert result["ready_contract_count"] == 0
    contract = result["contracts"][0]
    assert contract["book_units_verified"] is False
    assert contract["trade_units_verified"] is False
    assert "BOOK_UNIT_VERIFICATION_FLAG_MISSING" in contract["reasons"]
    assert "TRADE_UNIT_VERIFICATION_FLAG_MISSING" in contract["reasons"]



def test_readiness_diagnostics_separate_recoverable_feed_blocks_from_verification_blocks():
    from futures.paper_readiness import build_readiness_reason_details

    details = build_readiness_reason_details([
        "CONTRACT_OR_BOOK_NOT_READY",
        "ORDER_BOOK_NOT_FRESH",
        "TRADES_NOT_FRESH",
        "VERIFIED_FEE_SCHEDULE_MISSING",
        "BOOK_QUANTITY_UNITS_UNVERIFIED",
        "SESSION_CALENDAR_UNVERIFIED",
    ])
    categories = {item["code"]: item["category"] for item in details}

    assert categories["ORDER_BOOK_NOT_FRESH"] == "TEMPORARY"
    assert categories["TRADES_NOT_FRESH"] == "TEMPORARY"
    assert categories["CONTRACT_OR_BOOK_NOT_READY"] == "TEMPORARY"
    assert categories["VERIFIED_FEE_SCHEDULE_MISSING"] == "CONFIRMATION_REQUIRED"
    assert categories["BOOK_QUANTITY_UNITS_UNVERIFIED"] == "CONFIRMATION_REQUIRED"
    assert categories["SESSION_CALENDAR_UNVERIFIED"] == "CONFIRMATION_REQUIRED"



def test_readiness_diagnostics_preserve_next_verified_session_open():
    rows = [{
        "symbol": "SI-3.27@RTSX",
        "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True,
        "readiness_reasons": [],
        "session_status": "CLOSED",
        "session_reason": "OUTSIDE_VERIFIED_SESSION",
        "session_next_open_at": "2026-12-22T10:00:00+03:00",
    }]

    result = build_futures_paper_readiness(_config(), rows, _sessions())

    assert result["contracts"][0]["session_status"] == "CLOSED"
    assert result["contracts"][0]["session_next_open_at"] == "2026-12-22T10:00:00+03:00"


def test_expired_client_fee_schedule_blocks_contract_on_exchange_date():
    config = _config()
    config["fees"]["SI-3.27@RTSX"]["effective_until"] = "2026-12-21"
    rows = [{
        "symbol": "SI-3.27@RTSX",
        "paper_readiness": True,
        "book_units_verified": True,
        "trade_units_verified": True,
        "readiness_reasons": [],
        "exchange_date": "2026-12-22",
    }]

    result = build_futures_paper_readiness(config, rows, _sessions())

    assert result["status"] == "BLOCKED"
    assert result["ready_contract_count"] == 0
    contract = result["contracts"][0]
    assert contract["verified_fees"] is False
    assert contract["fee_schedule"]["reason"] == "EXCHANGE_FEE_SCHEDULE_EXPIRED"
    assert "EXCHANGE_FEE_SCHEDULE_EXPIRED" in contract["reasons"]


def test_readiness_summary_counts_blocker_codes_and_categories():
    rows = [{
        "symbol": "SI-3.27@RTSX",
        "paper_readiness": False,
        "book_units_verified": False,
        "trade_units_verified": False,
        "readiness_reasons": ["TRADES_NOT_FRESH", "FINAM_BOOK_QUANTITY_UNITS_UNVERIFIED"],
        "exchange_date": "2026-12-22",
    }]

    result = build_futures_paper_readiness(_config(), rows, _sessions())

    assert result["reason_counts"]["TRADES_NOT_FRESH"] == 1
    assert result["reason_counts"]["FINAM_BOOK_QUANTITY_UNITS_UNVERIFIED"] == 1
    assert result["reason_category_counts"]["TEMPORARY"] >= 1
    assert result["reason_category_counts"]["CONFIRMATION_REQUIRED"] >= 1
