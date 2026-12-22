from datetime import date
from decimal import Decimal

import pytest

from futures.contracts import FuturesContractSpec
from futures.paper_policy import (
    FuturesPaperPolicyError,
    FuturesPaperRiskConfig,
    calculate_futures_paper_position_size,
)


def _contract(**changes):
    values = dict(
        symbol="SI-3.27@RTSX", exchange="RTSX", currency="RUB",
        price_tick=Decimal("1"), tick_value=Decimal("10"),
        tick_value_source="FINAM_OFFICIAL_SPEC", quantity_step=2,
        minimum_quantity=2, initial_margin_long=Decimal("12000"),
        initial_margin_short=Decimal("12500"), last_trade_date=date(2027, 3, 18),
        is_tradable=True, metadata_source="FINAM_GET_ASSET+GET_ASSET_PARAMS",
    )
    values.update(changes)
    return FuturesContractSpec(**values)


def _config(**changes):
    raw = {
        "enabled": True,
        "starting_equity": "1000000",
        "risk_per_trade_pct": "0.005",
        "max_daily_loss_pct": "0.015",
        "max_margin_utilization_pct": "0.25",
        "max_consecutive_losses": 5,
        "max_open_positions": 2,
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
    raw.update(changes)
    return FuturesPaperRiskConfig.from_mapping(raw)


def test_disabled_is_safe_default_and_does_not_load_risk_values():
    result = FuturesPaperRiskConfig.from_mapping({"enabled": False})
    assert result.enabled is False
    assert result.fees == {}


def test_enabled_config_requires_all_values_and_verified_fees():
    with pytest.raises(FuturesPaperPolicyError, match="missing required"):
        FuturesPaperRiskConfig.from_mapping({"enabled": True})
    with pytest.raises(FuturesPaperPolicyError, match="not explicitly verified"):
        _config(fees={"SI-3.27@RTSX": {
            "currency": "RUB",

            "fee_scope": "FINAM_CLIENT_ACTUAL", "source_url": "https://example.test/finam-client-tariff.pdf", "effective_from": "2026-01-01", "round_trip_per_contract": "5", "execution_per_contract": "2.5",
            "exit_per_contract": "2.5", "source": "FINAM", "verified": False,
        }})
    with pytest.raises(FuturesPaperPolicyError, match="must equal"):
        _config(fees={"SI-3.27@RTSX": {"currency": "RUB",
"fee_scope": "FINAM_CLIENT_ACTUAL", "source_url": "https://example.test/finam-client-tariff.pdf", "effective_from": "2026-01-01", "round_trip_per_contract": "6", "execution_per_contract": "2.5", "exit_per_contract": "2.5", "source": "FINAM", "verified": True}})


def test_empty_fee_map_is_valid_before_metadata_refresh_but_blocks_contract_use():
    config = _config(fees={})

    assert config.enabled is True
    assert dict(config.fees) == {}
    with pytest.raises(FuturesPaperPolicyError, match="verified RUB exchange-fee schedule is missing"):
        config.fee_for("SI-3.27@RTSX")


def test_position_size_obeys_stop_risk_margin_and_quantity_step():
    result = calculate_futures_paper_position_size(
        config=_config(), contract=_contract(), direction="BUY",
        stop_distance_ticks=10, slippage_ticks_per_side="0.5",
        available_margin="200000",
    )
    assert result.quantity == 16
    assert result.estimated_risk_per_contract == Decimal("125")
    assert result.estimated_total_risk == Decimal("2000")
    assert result.estimated_total_margin == Decimal("192000")


def test_position_size_scales_risk_and_margin_budgets_with_current_equity():
    result = calculate_futures_paper_position_size(
        config=_config(), contract=_contract(), direction="BUY",
        stop_distance_ticks=10, slippage_ticks_per_side="0.5",
        available_margin="200000", account_equity="500000",
    )
    assert result.risk_budget == Decimal("2500")
    assert result.margin_per_contract == Decimal("12000")
    assert result.estimated_total_margin == Decimal("120000")
    assert result.quantity == 10


def test_position_size_rejects_non_positive_current_equity():
    with pytest.raises(FuturesPaperPolicyError, match="account_equity"):
        calculate_futures_paper_position_size(
            config=_config(), contract=_contract(), direction="BUY",
            stop_distance_ticks=10, slippage_ticks_per_side="0",
            available_margin="200000", account_equity="0",
        )


def test_position_size_rounds_down_to_quantity_step():
    result = calculate_futures_paper_position_size(
        config=_config(), contract=_contract(quantity_step=5, minimum_quantity=5),
        direction="SELL", stop_distance_ticks=10,
        slippage_ticks_per_side="0", available_margin="1000000",
    )
    assert result.quantity == 20


def test_variable_tick_sizing_uses_entry_price_cost_and_band_tick():
    from futures.contracts import PriceTickBand
    contract = _contract(tick_value=Decimal("0.5"), price_tick=Decimal("0.05"), price_cost=Decimal("10"), price_cost_source="OFFICIAL_TEST", price_tick_bands=(PriceTickBand(None, Decimal("100"), Decimal("0.05")), PriceTickBand(Decimal("100"), None, Decimal("0.1"))))
    result = calculate_futures_paper_position_size(config=_config(), contract=contract, direction="BUY", stop_distance_ticks=10, slippage_ticks_per_side="0.5", available_margin="200000", entry_price="100.2")
    assert result.estimated_risk_per_contract == Decimal("17")


def test_variable_tick_sizing_uses_worst_band_value_for_stop_risk():
    from futures.contracts import PriceTickBand

    contract = _contract(
        price_tick=Decimal("0.05"),
        price_cost=Decimal("10"),
        price_cost_source="OFFICIAL_TEST",
        price_tick_bands=(
            PriceTickBand(None, Decimal("100"), Decimal("0.05")),
            PriceTickBand(Decimal("100"), None, Decimal("0.1")),
        ),
    )
    result = calculate_futures_paper_position_size(
        config=_config(), contract=contract, direction="BUY",
        stop_distance_ticks=10, slippage_ticks_per_side="0.5",
        available_margin="200000", entry_price="99.5",
    )
    assert result.estimated_risk_per_contract == Decimal("17")


def test_variable_tick_sizing_requires_entry_price():
    from futures.contracts import PriceTickBand
    contract = _contract(price_cost=Decimal("10"), price_cost_source="OFFICIAL_TEST", price_tick_bands=(PriceTickBand(None, None, Decimal("0.05")),))
    with pytest.raises(FuturesPaperPolicyError, match="entry_price is required"):
        calculate_futures_paper_position_size(config=_config(), contract=contract, direction="BUY", stop_distance_ticks=10, slippage_ticks_per_side="0", available_margin="200000")


def test_rejects_unverified_tick_value_and_too_small_budget():
    with pytest.raises(FuturesPaperPolicyError, match="tick value"):
        calculate_futures_paper_position_size(
            config=_config(), contract=_contract(tick_value_source="unknown"),
            direction="BUY", stop_distance_ticks=10,
            slippage_ticks_per_side="0", available_margin="200000",
        )
    with pytest.raises(FuturesPaperPolicyError, match="minimum contract"):
        calculate_futures_paper_position_size(
            config=_config(), contract=_contract(), direction="BUY",
            stop_distance_ticks=10000, slippage_ticks_per_side="0",
            available_margin="1000",
        )



@pytest.mark.parametrize("source", ["unknown", "unconfirmed", "none", "null", "n/a", ""])
def test_fee_schedule_rejects_unverified_source_markers(source):
    with pytest.raises(FuturesPaperPolicyError, match="source is not confirmed"):
        _config(fees={"SI-3.27@RTSX": {
            "currency": "RUB",

            "fee_scope": "FINAM_CLIENT_ACTUAL", "source_url": "https://example.test/finam-client-tariff.pdf", "effective_from": "2026-01-01", "round_trip_per_contract": "5",
            "execution_per_contract": "2.5",
            "exit_per_contract": "2.5",
            "source": source,
            "verified": True,
        }})


def test_fee_schedule_requires_explicit_mic():
    with pytest.raises(FuturesPaperPolicyError, match="explicit MIC"):
        _config(fees={"SI-3.27": {
            "currency": "RUB",

            "fee_scope": "FINAM_CLIENT_ACTUAL", "source_url": "https://example.test/finam-client-tariff.pdf", "effective_from": "2026-01-01", "round_trip_per_contract": "5",
            "execution_per_contract": "2.5",
            "exit_per_contract": "2.5",
            "source": "FINAM_OFFICIAL_TARIFF",
            "verified": True,
        }})


def test_fee_schedule_rejects_duplicate_symbols_after_normalization():
    with pytest.raises(FuturesPaperPolicyError, match="duplicate fee schedule"):
        _config(fees={
            "SI-3.27@RTSX": {
                "currency": "RUB",

                "fee_scope": "FINAM_CLIENT_ACTUAL", "source_url": "https://example.test/finam-client-tariff.pdf", "effective_from": "2026-01-01", "round_trip_per_contract": "5", "execution_per_contract": "2.5",
                "exit_per_contract": "2.5", "source": "FINAM", "verified": True,
            },
            "si-3.27@rtsx": {
                "currency": "RUB",

                "fee_scope": "FINAM_CLIENT_ACTUAL", "source_url": "https://example.test/finam-client-tariff.pdf", "effective_from": "2026-01-01", "round_trip_per_contract": "5", "execution_per_contract": "2.5",
                "exit_per_contract": "2.5", "source": "FINAM", "verified": True,
            },
        })


def test_fee_schedule_requires_explicit_rub_currency():
    fees = {"SI-3.27@RTSX": {
        "fee_scope": "FINAM_CLIENT_ACTUAL", "source_url": "https://example.test/finam-client-tariff.pdf", "effective_from": "2026-01-01", "round_trip_per_contract": "5", "execution_per_contract": "2.5",
        "exit_per_contract": "2.5", "source": "FINAM", "verified": True,
    }}
    with pytest.raises(FuturesPaperPolicyError, match="fee currency must be explicitly RUB"):
        _config(fees=fees)
    fees["SI-3.27@RTSX"]["currency"] = "USD"
    with pytest.raises(FuturesPaperPolicyError, match="fee currency must be explicitly RUB"):
        _config(fees=fees)
    fees["SI-3.27@RTSX"]["currency"] = "RUB"
    assert _config(fees=fees).fee_for("SI-3.27@RTSX").currency == "RUB"

def test_fee_schedule_mapping_is_immutable_and_detached_from_constructor_input():
    raw_fees = {"SI-3.27@RTSX": _config().fee_for("SI-3.27@RTSX")}
    config = FuturesPaperRiskConfig(
        enabled=True,
        starting_equity=Decimal("1000000"),
        risk_per_trade_pct=Decimal("0.005"),
        max_daily_loss_pct=Decimal("0.015"),
        max_margin_utilization_pct=Decimal("0.25"),
        max_consecutive_losses=5,
        max_open_positions=2,
        fees=raw_fees,
    )
    raw_fees.clear()
    assert config.fee_for("SI-3.27@RTSX").currency == "RUB"
    with pytest.raises(TypeError):
        config.fees["SI-3.27@RTSX"] = _config().fee_for("SI-3.27@RTSX")


def test_fee_schedule_mapping_rejects_non_mapping_constructor_input():
    with pytest.raises(FuturesPaperPolicyError, match="fee schedules must be a mapping"):
        FuturesPaperRiskConfig(
            enabled=False,
            starting_equity=None,
            risk_per_trade_pct=None,
            max_daily_loss_pct=None,
            max_margin_utilization_pct=None,
            max_consecutive_losses=None,
            max_open_positions=None,
            fees=None,
        )




def test_strateg_broker_commission_is_percentage_of_verified_turnover():
    raw = {
        "enabled": True,
        "starting_equity": "1000000",
        "risk_per_trade_pct": "0.005",
        "max_daily_loss_pct": "0.015",
        "max_margin_utilization_pct": "0.25",
        "max_consecutive_losses": 5,
        "max_open_positions": 2,
        "broker_commission": {
            "mode": "TURNOVER_RATE", "rate": "0.0001", "currency": "RUB",
            "source": "FINAM_TARIFF_STRATEG_USER_PROVIDED", "verified": True,
        },
        "fees": {"SI-3.27@RTSX": {
            "currency": "RUB", "fee_scope": "FINAM_CLIENT_ACTUAL", "source_url": "https://example.test/finam-client-tariff.pdf", "effective_from": "2026-01-01", "round_trip_per_contract": "5",
            "execution_per_contract": "2.5", "exit_per_contract": "2.5",
            "source": "FINAM_EXCHANGE_FEE_TEST", "verified": True,
        }},
    }
    config = FuturesPaperRiskConfig.from_mapping(raw)
    contract = _contract(price_cost=Decimal("10"), price_cost_source="OFFICIAL_TEST")
    assert config.broker_commission_rate == Decimal("0.0001")
    assert config.broker_commission_for(contract, "100", 2) == Decimal("0.20")
    assert config.round_trip_fee_estimate(
        contract=contract, entry_price="100", direction="BUY",
        stop_distance_ticks=10, slippage_ticks_per_side="0",
    ) == Decimal("5.21")


def test_broker_turnover_commission_requires_price_cost_for_sizing():
    tariff = {
        "mode": "TURNOVER_RATE", "rate": "0.0001", "currency": "RUB",
        "source": "FINAM_TARIFF_STRATEG_USER_PROVIDED", "verified": True,
    }
    config = FuturesPaperRiskConfig.from_mapping({
        "enabled": True, "starting_equity": "1000000",
        "risk_per_trade_pct": "0.005", "max_daily_loss_pct": "0.015",
        "max_margin_utilization_pct": "0.25", "max_consecutive_losses": 5,
        "max_open_positions": 2, "broker_commission": tariff,
        "fees": {"SI-3.27@RTSX": {
            "currency": "RUB", "fee_scope": "FINAM_CLIENT_ACTUAL", "source_url": "https://example.test/finam-client-tariff.pdf", "effective_from": "2026-01-01", "round_trip_per_contract": "5",
            "execution_per_contract": "2.5", "exit_per_contract": "2.5",
            "source": "FINAM_TEST", "verified": True,
        }},
    })
    with pytest.raises(FuturesPaperPolicyError, match="price_cost"):
        calculate_futures_paper_position_size(
            config=config, contract=_contract(), direction="BUY",
            stop_distance_ticks=10, slippage_ticks_per_side="0",
            available_margin="200000", entry_price="100",
        )


def test_broker_turnover_commission_rejects_unverified_tariff():
    with pytest.raises(FuturesPaperPolicyError, match="verified RUB TURNOVER_RATE"):
        _config(broker_commission={
            "mode": "TURNOVER_RATE", "rate": "0.0001", "currency": "RUB",
            "source": "", "verified": False,
        })


def _valid_fee_row(**overrides):
    row = {
        "currency": "RUB",
        "round_trip_per_contract": "5",
        "execution_per_contract": "2.5",
        "exit_per_contract": "2.5",
        "source": "FINAM_CLIENT_TARIFF_STATEMENT",
        "source_url": "https://example.test/finam-client-tariff.pdf",
        "fee_scope": "FINAM_CLIENT_ACTUAL",
        "effective_from": "2026-01-01",
        "verified": True,
    }
    row.update(overrides)
    return row


def test_fee_schedule_requires_financial_source_url_client_scope_and_effective_date():
    with pytest.raises(FuturesPaperPolicyError, match="HTTPS URL"):
        _config(fees={"SI-3.27@RTSX": _valid_fee_row(source_url="http://example.test/tariff")})
    with pytest.raises(FuturesPaperPolicyError, match="FINAM_CLIENT_ACTUAL"):
        _config(fees={"SI-3.27@RTSX": _valid_fee_row(fee_scope="EXCHANGE_PARTICIPANT_REFERENCE_ONLY")})
    with pytest.raises(FuturesPaperPolicyError, match="effective_from is required"):
        _config(fees={"SI-3.27@RTSX": _valid_fee_row(effective_from=None)})
    with pytest.raises(FuturesPaperPolicyError, match="effective_until precedes"):
        _config(fees={"SI-3.27@RTSX": _valid_fee_row(
            effective_from="2026-01-02", effective_until="2026-01-01"
        )})


def test_fee_schedule_is_checked_against_contract_exchange_date():
    future = _config(fees={"SI-3.27@RTSX": _valid_fee_row(effective_from="2026-12-23")})
    with pytest.raises(FuturesPaperPolicyError, match="EXCHANGE_FEE_SCHEDULE_NOT_YET_EFFECTIVE"):
        future.fee_for("SI-3.27@RTSX", as_of_date="2026-12-22")

    expired = _config(fees={"SI-3.27@RTSX": _valid_fee_row(effective_until="2026-12-21")})
    with pytest.raises(FuturesPaperPolicyError, match="EXCHANGE_FEE_SCHEDULE_EXPIRED"):
        expired.fee_for("SI-3.27@RTSX", as_of_date="2026-12-22")

    active = _config(fees={"SI-3.27@RTSX": _valid_fee_row(
        effective_from="2026-12-01", effective_until="2026-12-22"
    )})
    assert active.fee_for("SI-3.27@RTSX", as_of_date="2026-12-22").verified is True


def test_fee_schedule_diagnostics_explain_missing_and_expired_schedules():
    missing = _config(fees={}).fee_schedule_diagnostics("SI-3.27@RTSX")
    assert missing["status"] == "MISSING"
    assert missing["reason"] == "VERIFIED_FEE_SCHEDULE_MISSING"

    expired = _config(fees={"SI-3.27@RTSX": _valid_fee_row(
        effective_until="2026-12-21"
    )}).fee_schedule_diagnostics("SI-3.27@RTSX", as_of_date="2026-12-22")
    assert expired["status"] == "INACTIVE"
    assert expired["reason"] == "EXCHANGE_FEE_SCHEDULE_EXPIRED"


def test_moex_iss_exchange_fee_schedule_is_accepted_as_exchange_component_only():
    symbol = "SI-3.27@RTSX"
    mapping = {
        "currency": "RUB",
        "round_trip_per_contract": "7.86",
        "execution_per_contract": "3.93",
        "exit_per_contract": "3.93",
        "source": "MOEX_ISS_FORTS_SECURITIES",
        "source_url": "https://iss.moex.com/iss/engines/futures/markets/forts/securities.json",
        "fee_scope": "MOEX_EXCHANGE_PASSTHROUGH",
        "effective_from": "2026-12-22",
        "effective_until": "2026-12-22",
        "verified": True,
        "moex_security_id": "Si-3.27",
        "moex_scalper_fee": "1.96",
        "moex_negotiated_fee": "1.31",
        "moex_exercise_fee": "1.31",
        "moex_trade_session_date": "2026-12-22",
        "moex_initial_margin_time": "2026-12-22T16:00:00+03:00",
        "moex_dataversion_seqnum": 20261222173000,
        "moex_fetched_at": "2026-12-22T13:10:00+00:00",
        "fee_model": "BUYSELLFEE_STANDARD_TAKER; SCALPER_DISCOUNT_NOT_APPLIED",
    }
    config = _config(fees={symbol: mapping})
    schedule = config.fee_for(symbol, as_of_date="2026-12-22")
    assert schedule.fee_scope == "MOEX_EXCHANGE_PASSTHROUGH"
    assert schedule.execution_per_contract == Decimal("3.93")
    assert schedule.round_trip_per_contract == Decimal("7.86")
    assert schedule.moex_scalper_fee == Decimal("1.96")
    diagnostics = config.fee_schedule_diagnostics(symbol, as_of_date="2026-12-22")
    assert diagnostics["status"] == "ACTIVE"
    assert diagnostics["moex_security_id"] == "Si-3.27"
    assert diagnostics["moex_exercise_fee"] == "1.31"
    assert diagnostics["moex_initial_margin_time"] == "2026-12-22T16:00:00+03:00"
    assert diagnostics["moex_dataversion_seqnum"] == 20261222173000
    with pytest.raises(FuturesPaperPolicyError, match="EXPIRED"):
        config.fee_for(symbol, as_of_date="2026-12-23")


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("moex_security_id", "CR-3.27", "does not match"),
        ("source_url", "https://example.test/moex.json", "official MOEX ISS"),
        ("source", "MOEX_PUBLIC_TARIFF_PDF", "official MOEX ISS"),
        ("fee_scope", "EXCHANGE_PARTICIPANT_REFERENCE_ONLY", "fee_scope"),
    ],
)
def test_moex_exchange_fee_schedule_requires_exact_official_provenance(field, value, message):
    symbol = "SI-3.27@RTSX"
    mapping = {
        "currency": "RUB",
        "round_trip_per_contract": "7.86",
        "execution_per_contract": "3.93",
        "exit_per_contract": "3.93",
        "source": "MOEX_ISS_FORTS_SECURITIES",
        "source_url": "https://iss.moex.com/iss/engines/futures/markets/forts/securities.json",
        "fee_scope": "MOEX_EXCHANGE_PASSTHROUGH",
        "effective_from": "2026-12-22",
        "effective_until": "2026-12-22",
        "verified": True,
        "moex_security_id": "Si-3.27",
        "moex_trade_session_date": "2026-12-22",
    }
    mapping[field] = value
    with pytest.raises(FuturesPaperPolicyError, match=message):
        _config(fees={symbol: mapping})


def test_moex_fee_date_must_match_effective_exchange_session():
    with pytest.raises(FuturesPaperPolicyError, match="match its trade session date"):
        _config(fees={"SI-3.27@RTSX": {
            "currency": "RUB",
            "round_trip_per_contract": "7.86",
            "execution_per_contract": "3.93",
            "exit_per_contract": "3.93",
            "source": "MOEX_ISS_FORTS_SECURITIES",
            "source_url": "https://iss.moex.com/iss/engines/futures/markets/forts/securities.json",
            "fee_scope": "MOEX_EXCHANGE_PASSTHROUGH",
            "effective_from": "2026-12-22",
            "effective_until": "2026-12-22",
            "verified": True,
            "moex_security_id": "Si-3.27",
            "moex_trade_session_date": "2026-12-23",
        }})
