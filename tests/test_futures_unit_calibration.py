from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from futures.contracts import FuturesContractSpec
from futures.unit_calibration import (
    FuturesUnitCalibrationEngine,
    FuturesUnitCalibrationStore,
    contract_fingerprint,
)
from futures.moex_iss import (
    parse_moex_futures_orderbook,
    parse_moex_futures_trades,
)
from futures.unit_calibration import _timestamp

pytestmark = pytest.mark.smoke



SYMBOL = "RIH7@RTSX"
SECID = "RIH7"
FINGERPRINT = "a" * 64


def _engine(path, **overrides):
    store = FuturesUnitCalibrationStore(path)
    options = {
        "min_book_snapshots": 3,
        "min_book_level_matches": 12,
        "min_book_levels_per_side": 2,
        "min_trade_matches": 15,
        "max_time_skew_sec": 1.5,
        "trade_grace_sec": 2.0,
    }
    options.update(overrides)
    return store, FuturesUnitCalibrationEngine(store, **options)


def _finam_book(timestamp: datetime, received: float, *, bid_scale: int = 2):
    return {
        "event_type": "ORDER_BOOK",
        "symbol": SYMBOL,
        "ticker": SECID,
        "book_valid": True,
        "order_book_timestamp": timestamp.isoformat(),
        "received_monotonic": received,
        "bid_levels": [[100, bid_scale], [99, bid_scale + 1]],
        "ask_levels": [[101, bid_scale + 2], [102, bid_scale + 3]],
    }


def _moex_book(timestamp: datetime, sequence: int, *, multiplier: int = 10):
    return {
        "symbol": SYMBOL,
        "secid": SECID,
        "board": "RFUD",
        "source": "MOEX_ISS_FORTS_RFUD",
        "timestamp": timestamp.isoformat(),
        "sequence": str(sequence),
        "bids": [
            {"price": "100", "quantity": 2 * multiplier},
            {"price": "99", "quantity": 3 * multiplier},
        ],
        "asks": [
            {"price": "101", "quantity": 4 * multiplier},
            {"price": "102", "quantity": 5 * multiplier},
        ],
    }


def test_finam_timestamp_formats_match_provider_validation():
    expected = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc)
    epoch = expected.timestamp()
    assert _timestamp(expected.isoformat()) == expected
    assert _timestamp(epoch) == expected
    assert _timestamp(epoch * 1000) == expected
    assert _timestamp(epoch * 1_000_000) == expected
    assert _timestamp(epoch * 1_000_000_000) == expected
    assert _timestamp({
        "seconds": int(epoch),
        "nanos": int((epoch - int(epoch)) * 1_000_000_000),
    }) == expected
    assert _timestamp("2026-12-18T10:00:00") == expected
    assert _timestamp(float("inf")) is None


def test_book_units_promote_only_after_independent_multi_snapshot_reconciliation(tmp_path):
    store, engine = _engine(tmp_path / "units.sqlite3")
    started = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc)

    for index in range(3):
        timestamp = started + timedelta(seconds=index)
        engine.observe_finam_event(_finam_book(timestamp, index + 1))
        result = engine.observe_moex_book(
            _moex_book(timestamp, index + 1),
            lot_volume=1,
            fingerprint=FINGERPRINT,
        )

    assert result["status"] == "VERIFIED"
    record = store.latest(SYMBOL, "BOOK", FINGERPRINT)
    assert record is not None
    assert record["status"] == "VERIFIED"
    assert Decimal(record["multiplier"]) == Decimal("10")
    assert record["sample_count"] == 12
    assert record["snapshot_count"] == 3
    assert record["reference_source"] == "MOEX_ISS_FORTS_RFUD"
    assert record["reference_board"] == "RFUD"
    assert len(record["evidence_hash"]) == 64


def test_unmatched_moex_book_snapshot_can_be_retried_after_finam_arrives(tmp_path):
    _, engine = _engine(tmp_path / "units.sqlite3")
    timestamp = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc)
    reference = _moex_book(timestamp, 1)
    first = engine.observe_moex_book(
        reference, lot_volume=1, fingerprint=FINGERPRINT,
    )
    assert first["status"] == "BLOCKED"
    assert first["reason"] == "WAITING_FOR_MATCHED_FINAM_BOOK"

    engine.observe_finam_event(_finam_book(timestamp, 1))
    retried = engine.observe_moex_book(
        reference, lot_volume=1, fingerprint=FINGERPRINT,
    )
    assert retried["status"] == "COLLECTING"
    assert retried["sample_count"] == 4


def test_book_units_do_not_reuse_one_finam_snapshot_as_independent_samples(tmp_path):
    store, engine = _engine(tmp_path / "units.sqlite3")
    timestamp = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc)
    engine.observe_finam_event(_finam_book(timestamp, 1))

    for sequence in range(1, 4):
        result = engine.observe_moex_book(
            _moex_book(timestamp, sequence),
            lot_volume=1,
            fingerprint=FINGERPRINT,
        )

    assert result["status"] == "BLOCKED"
    assert result["reason"] == "WAITING_FOR_MATCHED_FINAM_BOOK"
    assert store.verified_components(SYMBOL, FINGERPRINT) == {}


def test_book_units_apply_moex_lot_volume_to_reference_contract_count(tmp_path):
    store, engine = _engine(tmp_path / "units.sqlite3")
    started = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc)

    for index in range(3):
        timestamp = started + timedelta(seconds=index)
        engine.observe_finam_event(_finam_book(timestamp, index + 1))
        result = engine.observe_moex_book(
            _moex_book(timestamp, index + 1),
            lot_volume=3,
            fingerprint=FINGERPRINT,
        )

    assert result["status"] == "VERIFIED"
    assert Decimal(store.latest(SYMBOL, "BOOK", FINGERPRINT)["multiplier"]) == Decimal("30")


def test_book_units_reject_wrong_board_and_timestamp_mismatch(tmp_path):
    _, engine = _engine(tmp_path / "units.sqlite3")
    timestamp = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc)
    engine.observe_finam_event(_finam_book(timestamp, 1))

    wrong_board = engine.observe_moex_book(
        {**_moex_book(timestamp, 1), "board": "OTHER"},
        lot_volume=1,
        fingerprint=FINGERPRINT,
    )
    assert wrong_board["status"] == "BLOCKED"
    assert wrong_board["reason"] == "MOEX_BOOK_REFERENCE_INVALID"

    mismatch = engine.observe_moex_book(
        _moex_book(timestamp + timedelta(seconds=10), 2),
        lot_volume=1,
        fingerprint=FINGERPRINT,
    )
    assert mismatch["status"] == "BLOCKED"
    assert mismatch["reason"] == "BOOK_TIMESTAMP_MISMATCH"


def test_book_units_do_not_promote_if_level_ratios_are_inconsistent(tmp_path):
    store, engine = _engine(tmp_path / "units.sqlite3")
    started = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc)

    for index in range(3):
        timestamp = started + timedelta(seconds=index)
        engine.observe_finam_event(_finam_book(timestamp, index + 1))
        reference = _moex_book(timestamp, index + 1, multiplier=10)
        # One independent level disagrees with the otherwise constant ratio.
        reference["asks"][1]["quantity"] = 1000
        result = engine.observe_moex_book(
            reference, lot_volume=1, fingerprint=FINGERPRINT,
        )

    assert result["status"] == "BLOCKED"
    assert result["reason"] == "BOOK_MULTIPLIER_UNSTABLE"
    assert store.verified_components(SYMBOL, FINGERPRINT) == {}


def test_book_calibration_is_revoked_when_new_reference_conflicts(tmp_path):
    store, engine = _engine(tmp_path / "units.sqlite3")
    started = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc)

    for index in range(3):
        timestamp = started + timedelta(seconds=index)
        engine.observe_finam_event(_finam_book(timestamp, index + 1))
        engine.observe_moex_book(
            _moex_book(timestamp, index + 1, multiplier=10),
            lot_volume=1, fingerprint=FINGERPRINT,
        )
    assert "BOOK" in store.verified_components(SYMBOL, FINGERPRINT)

    # A new exact-price, exact-time snapshot with a different scale is a conflict,
    # not a reason to silently average the old and new multipliers.
    timestamp = started + timedelta(seconds=5)
    engine.observe_finam_event(_finam_book(timestamp, 6))
    result = engine.observe_moex_book(
        _moex_book(timestamp, 99, multiplier=20),
        lot_volume=1, fingerprint=FINGERPRINT,
    )

    assert result["status"] == "REVOKED"
    assert store.verified_components(SYMBOL, FINGERPRINT) == {}
    assert store.latest(SYMBOL, "BOOK", FINGERPRINT)["status"] == "REVOKED"


def test_trade_units_promote_only_after_unique_closed_bucket_matches(tmp_path):
    store, engine = _engine(tmp_path / "units.sqlite3")
    started = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc)
    moex_trades = []

    for index in range(15):
        timestamp = started + timedelta(seconds=index)
        engine.observe_finam_event({
            "event_type": "INSTRUMENT_TRADE",
            "symbol": SYMBOL,
            "ticker": SECID,
            "price": "100.00",
            "size": 2,
            "side": "SIDE_BUY",
            "trade_id": f"finam-{index}",
            "timestamp": timestamp.isoformat(),
            "received_monotonic": index + 1,
        })
        moex_trades.append({
            "trade_id": f"moex-{index}",
            "timestamp": timestamp.isoformat(),
            "price": "100",
            "quantity_lots": 20,
            "side": "B",
        })

    result = engine.observe_moex_trades(
        SYMBOL, moex_trades,
        secid=SECID, board="RFUD", lot_volume=1,
        fingerprint=FINGERPRINT,
        reference_source="MOEX_ISS_FORTS_RFUD",
        now=started + timedelta(seconds=30),
    )

    assert result["status"] == "VERIFIED"
    record = store.latest(SYMBOL, "TRADE", FINGERPRINT)
    assert record is not None
    assert Decimal(record["multiplier"]) == Decimal("10")
    assert record["sample_count"] == 15
    assert record["reference_board"] == "RFUD"


def test_trade_units_reject_wrong_board_and_unmatched_quantity(tmp_path):
    store, engine = _engine(tmp_path / "units.sqlite3")
    timestamp = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc)
    engine.observe_finam_event({
        "event_type": "INSTRUMENT_TRADE", "symbol": SYMBOL,
        "price": "100", "size": 2, "side": "SIDE_BUY",
        "trade_id": "f-1", "timestamp": timestamp.isoformat(),
        "received_monotonic": 1,
    })
    wrong_board = engine.observe_moex_trades(
        SYMBOL,
        [{"trade_id": "m-1", "timestamp": timestamp.isoformat(),
          "price": "100", "quantity_lots": 20, "side": "B"}],
        secid=SECID, board="OTHER", lot_volume=1,
        fingerprint=FINGERPRINT,
        reference_source="MOEX_ISS_FORTS_RFUD",
        now=timestamp + timedelta(seconds=10),
    )
    assert wrong_board["status"] == "BLOCKED"
    assert wrong_board["reason"] == "MOEX_TRADE_REFERENCE_INVALID"
    assert store.verified_components(SYMBOL, FINGERPRINT) == {}


def test_store_evidence_is_bound_to_exact_contract_fingerprint(tmp_path):
    store = FuturesUnitCalibrationStore(tmp_path / "units.sqlite3")
    record = store.append(
        symbol=SYMBOL, component="BOOK", fingerprint=FINGERPRINT,
        status="VERIFIED", multiplier="10", sample_count=12,
        snapshot_count=3, reference_secid=SECID, lot_volume=1,
        evidence={"test": "independent matched levels"},
    )
    assert record["calibration_id"]
    assert store.verified_components(SYMBOL, FINGERPRINT)["BOOK"]["multiplier"] == "1E+1"
    assert store.verified_components(SYMBOL, "b" * 64) == {}


def test_moex_lot_volume_change_requires_fresh_independent_samples(tmp_path):
    store, engine = _engine(tmp_path / "units.sqlite3")
    started = datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc)

    for index in range(3):
        timestamp = started + timedelta(seconds=index)
        engine.observe_finam_event(_finam_book(timestamp, index + 1))
        engine.observe_moex_book(
            _moex_book(timestamp, index + 1, multiplier=10),
            lot_volume=1,
            fingerprint=FINGERPRINT,
        )
    assert "BOOK" in store.verified_components(SYMBOL, FINGERPRINT)

    engine.revoke_if_lot_volume_changed(SYMBOL, FINGERPRINT, SECID, 2)
    assert store.latest(SYMBOL, "BOOK", FINGERPRINT)["status"] == "REVOKED"

    timestamp = started + timedelta(seconds=5)
    engine.observe_finam_event(_finam_book(timestamp, 6))
    result = engine.observe_moex_book(
        _moex_book(timestamp, 10, multiplier=10),
        lot_volume=2,
        fingerprint=FINGERPRINT,
    )
    assert result["status"] == "COLLECTING"
    assert result["sample_count"] == 4


def test_store_rejects_tampered_calibration_row(tmp_path):
    import sqlite3

    store = FuturesUnitCalibrationStore(tmp_path / "units.sqlite3")
    store.append(
        symbol=SYMBOL, component="BOOK", fingerprint=FINGERPRINT,
        status="VERIFIED", multiplier="10", sample_count=12,
        snapshot_count=3, reference_secid=SECID, lot_volume=1,
        evidence={"test": "immutable calibration proof"},
    )
    with sqlite3.connect(store.path) as db:
        db.execute(
            "UPDATE unit_calibrations SET multiplier='20' WHERE symbol=? AND component='BOOK'",
            (SYMBOL,),
        )
    assert store.verified_components(SYMBOL, FINGERPRINT) == {}


def test_moex_orderbook_parser_requires_exact_board_timestamp_and_sequence():
    payload = {
        "orderbook": {
            "columns": ["SECID", "BOARDID", "BUYSELL", "PRICE", "QUANTITY", "SEQNUM", "UPDATETIME"],
            "data": [
                ["RIH7", "RFUD", "B", 100, 2, 123, "10:00:00"],
                ["RIH7", "RFUD", "B", 99, 3, 123, "10:00:00"],
                ["RIH7", "RFUD", "S", 101, 4, 123, "10:00:00"],
                ["RIH7", "RFUD", "S", 102, 5, 123, "10:00:00"],
            ],
        },
        "securities": {
            "columns": ["SECID", "BOARDID", "TRADEDATE"],
            "data": [["RIH7", "RFUD", "2026-12-18"]],
        },
        "dataversion": {
            "columns": ["data_version", "seqnum", "trade_date", "trade_session_date"],
            "data": [[13328, 20261218100000, "2026-12-18", "2026-12-18"]],
        },
    }
    parsed = parse_moex_futures_orderbook(payload, SECID)
    assert parsed is not None
    assert parsed["board"] == "RFUD"
    assert parsed["sequence"] == "123"
    assert parsed["timestamp"] == "2026-12-18T07:00:00+00:00"
    assert parsed["bids"][0]["price"] == "100"
    assert parsed["asks"][0]["quantity"] == 4

    incomplete_timestamp = {
        **payload,
        "orderbook": {
            **payload["orderbook"],
            "data": [
                *payload["orderbook"]["data"][:-1],
                ["RIH7", "RFUD", "S", 102, 5, 123, None],
            ],
        },
    }
    assert parse_moex_futures_orderbook(incomplete_timestamp, SECID) is None

    payload["orderbook"]["data"][0][1] = "OTHER"
    assert parse_moex_futures_orderbook(payload, SECID) is None


def test_moex_trade_parser_keeps_quantity_in_reference_lots():
    payload = {
        "trades": {
            "columns": [
                "TRADENO", "BOARDNAME", "SECID", "TRADEDATE",
                "TRADETIME", "PRICE", "QUANTITY", "BUYSELL",
            ],
            "data": [
                [555, "RFUD", "RIH7", "2026-12-18", "10:00:00", 100, 3, "B"],
                [556, "OTHER", "RIH7", "2026-12-18", "10:00:01", 100, 4, "S"],
            ],
        },
    }
    parsed = parse_moex_futures_trades(payload, SECID)
    assert len(parsed) == 1
    assert parsed[0]["trade_id"] == "555"
    assert parsed[0]["quantity_lots"] == 3
    assert parsed[0]["side"] == "B"


def test_fractional_calibrated_book_multiplier_must_produce_whole_contracts():
    from futures.finam_order_flow import FinamOrderFlowShadow

    shadow = FinamOrderFlowShadow({
        SYMBOL: {
            "finam_symbol": SYMBOL,
            "quantity_unit": "CONTRACTS",
            "book_lot_size": "0.5",
            "book_lot_size_evidence": "CONTROLLED_RECONCILIATION",
            "trade_quantity_unit": "RAW_FEED_UNITS",
            "price_tick": "1",
        }
    })
    result = shadow.ingest_order_book({
        "event_type": "ORDER_BOOK", "symbol": SYMBOL,
        "bid_levels": [[100, 2], [99, 4]],
        "ask_levels": [[101, 2], [102, 4]],
        "book_valid": True,
        "order_book_timestamp": "2026-12-18T10:00:00+00:00",
        "received_monotonic": 100.0,
    })
    assert result is not None
    book = shadow.latest_book(SYMBOL)
    assert book is not None
    assert book.bids[0].quantity == 1
    assert book.asks[0].quantity == 1

    invalid = shadow.ingest_order_book({
        "event_type": "ORDER_BOOK", "symbol": SYMBOL,
        "bid_levels": [[100, 1], [99, 4]],
        "ask_levels": [[101, 2], [102, 4]],
        "book_valid": True,
        "order_book_timestamp": "2026-12-18T10:00:01+00:00",
        "received_monotonic": 101.0,
    })
    assert invalid is None
    assert shadow.latest_book(SYMBOL) is None


def test_runtime_paper_requires_persisted_calibration_proofs(tmp_path):
    from app.runtime import FuturesRuntime

    spec = FuturesContractSpec(
        symbol=SYMBOL, exchange="RTSX", currency="RUB",
        price_tick=Decimal("10"), tick_value=Decimal("1"),
        contract_size=Decimal("1"), quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("100"), initial_margin_short=Decimal("100"),
        expiration_date=date(2027, 3, 18), last_trade_date=date(2027, 3, 17),
        is_tradable=True,
        metadata_source="FINAM_GET_ASSET+GET_ASSET_PARAMS",
        tick_value_source="FINAM_GET_ASSET_PARAMS",
    )
    runtime = FuturesRuntime(market_data_config={
        "unit_calibration_database_path": str(tmp_path / "units.sqlite3"),
        "paper_state_database_path": str(tmp_path / "paper.sqlite3"),
    })
    runtime.registry.replace([spec])
    runtime._current_moex_lot_volume[SYMBOL] = 1
    runtime.units = {
        "RIH7": {
            "finam_symbol": SYMBOL,
            "quantity_unit": "CONTRACTS",
            "book_unit_status": "VERIFIED",
            "trade_quantity_unit": "CONTRACTS",
            "trade_unit_status": "VERIFIED",
        }
    }

    readiness = runtime._paper_readiness()
    contract = readiness["contracts"][0]
    assert readiness["ready_contract_count"] == 0
    assert "BOOK_QUANTITY_UNITS_UNVERIFIED" in contract["reasons"]
    assert "TRADE_QUANTITY_UNITS_UNVERIFIED" in contract["reasons"]
    assert "BOOK_UNITS_CALIBRATION_PROOF_MISSING_OR_STALE" in contract["reasons"]
    assert "TRADE_UNITS_CALIBRATION_PROOF_MISSING_OR_STALE" in contract["reasons"]


def test_unit_calibration_profile_requires_both_independent_components(tmp_path):
    from app.runtime import FuturesRuntime

    spec = FuturesContractSpec(
        symbol=SYMBOL,
        exchange="RTSX",
        currency="RUB",
        price_tick=Decimal("10"),
        tick_value=Decimal("1"),
        contract_size=Decimal("1"),
        quantity_step=1,
        minimum_quantity=1,
        initial_margin_long=Decimal("100"),
        initial_margin_short=Decimal("100"),
        expiration_date=date(2027, 3, 18),
        last_trade_date=date(2027, 3, 17),
        is_tradable=True,
        metadata_source="FINAM_GET_ASSET+GET_ASSET_PARAMS",
        tick_value_source="FINAM_GET_ASSET_PARAMS",
    )
    runtime = FuturesRuntime(market_data_config={
        "allow_provisional_market_data_units_for_research": True,
        "unit_calibration_database_path": str(tmp_path / "units.sqlite3"),
        "paper_state_database_path": str(tmp_path / "paper.sqlite3"),
    })
    runtime.registry.replace([spec])
    runtime._current_moex_lot_volume[SYMBOL] = 1
    runtime._base_order_flow_units = {
        "RIH7": {
            "finam_symbol": SYMBOL,
            "quantity_unit": "RAW_FEED_UNITS",
            "trade_quantity_unit": "RAW_FEED_UNITS",
            "book_lot_size": 1,
            "book_lot_size_evidence": "PROVISIONAL_FINAM_RTSX_CONTRACT_UNIT_ASSUMPTION",
            "trade_size_multiplier": 1,
            "trade_size_multiplier_evidence": "PROVISIONAL_FINAM_RTSX_CONTRACT_UNIT_ASSUMPTION",
            "price_tick": "10",
        }
    }
    fingerprint = contract_fingerprint(spec)
    runtime.unit_calibration_store.append(
        symbol=SYMBOL, component="BOOK", fingerprint=fingerprint,
        status="VERIFIED", multiplier="10", sample_count=12,
        snapshot_count=3, reference_secid=SECID, lot_volume=1,
        evidence={"test": "book independently reconciled"},
    )
    partial = runtime._apply_unit_calibrations()
    assert partial["changed"] is True
    assert runtime.units["RIH7"]["book_unit_status"] == "VERIFIED"
    assert runtime.units["RIH7"]["trade_unit_status"] != "VERIFIED"
    assert runtime.units["RIH7"]["unit_mapping_status"] != "VERIFIED"

    runtime.unit_calibration_store.append(
        symbol=SYMBOL, component="TRADE", fingerprint=fingerprint,
        status="VERIFIED", multiplier="10", sample_count=15,
        snapshot_count=15, reference_secid=SECID, lot_volume=1,
        evidence={"test": "trade independently reconciled"},
    )
    complete = runtime._apply_unit_calibrations()
    assert complete["changed"] is True
    assert runtime.units["RIH7"]["book_unit_status"] == "VERIFIED"
    assert runtime.units["RIH7"]["trade_unit_status"] == "VERIFIED"
    assert runtime.units["RIH7"]["unit_mapping_status"] == "VERIFIED"

def test_moex_security_metadata_does_not_require_last_trade_date_for_unit_calibration():
    from futures.moex_iss import parse_moex_futures_security
    from futures.moex_reference import get_moex_contract_reference

    payload = {
        "securities": {
            "columns": [
                "SECID", "BOARDID", "DECIMALS", "MINSTEP", "STEPPRICE",
                "LOTVOLUME", "INITIALMARGIN", "IMTIME", "LASTTRADEDATE",
            ],
            "data": [[
                "CRH7", "RFUD", 3, "0.001", "1",
                None, "1218.99", "2026-12-18 10:00:00", None,
            ]],
        },
    }
    parsed = parse_moex_futures_security(payload, "CRH7")
    assert parsed is not None
    assert parsed["last_trade_date"] == ""
    assert parsed["price_tick"] == Decimal("0.001")
    assert parsed["tick_value"] == Decimal("1")
    assert parsed["initial_margin"] == Decimal("1218.99")
    assert parsed["initial_margin_time"] == "2026-12-18 10:00:00"

    reviewed = get_moex_contract_reference("CRH7@RTSX")
    assert reviewed is not None
    assert reviewed["lot_volume"] == 1000


def test_moex_unit_reference_uses_reviewed_lot_volume_only_for_exact_live_row(monkeypatch):
    from futures.moex_iss import fetch_moex_futures_unit_reference

    class FakeResponse:
        status_code = 200

        def __init__(self, payload):
            self._payload = payload

        def raise_for_status(self):
            return None

        def json(self):
            return self._payload

    class FakeClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def get(self, url, params=None):
            if url.endswith("/CRH7.json"):
                return FakeResponse({
                    "securities": {
                        "columns": [
                            "SECID", "BOARDID", "DECIMALS", "MINSTEP",
                            "STEPPRICE", "LOTVOLUME", "INITIALMARGIN",
                            "IMTIME", "LASTTRADEDATE",
                        ],
                        "data": [[
                            "CRH7", "RFUD", 3, "0.001", "1",
                            None, "1218.99", "2026-12-18 10:00:00", None,
                        ]],
                    },
                })
            if url.endswith("/orderbook.json"):
                return FakeResponse({"orderbook": {"columns": [], "data": []}})
            return FakeResponse({"trades": {"columns": [], "data": []}})

    monkeypatch.setattr("futures.moex_iss.httpx.AsyncClient", FakeClient)
    outcome = asyncio.run(fetch_moex_futures_unit_reference("CRH7@RTSX"))

    assert outcome["status"] == "REFERENCE_READY"
    assert outcome["reason"] is None
    assert outcome["metadata"]["symbol"] == "CRH7"
    assert outcome["metadata"]["board"] == "RFUD"
    assert outcome["metadata"]["lot_volume"] == 1000
    assert outcome["metadata"]["lot_volume_source"] == "MOEX_REVIEWED_CONTRACT_REFERENCE"
    assert outcome["metadata"]["initial_margin"] == Decimal("1218.99")
    assert outcome["request_diagnostics"]["metadata"]["status"] == "OK"
    assert outcome["book"] is None


def test_moex_tls_uses_system_trust_and_classifies_certificate_failures():
    import ssl

    from futures.moex_iss import _moex_ssl_context, _request_failure_diagnostics

    context = _moex_ssl_context()
    assert context.verify_mode == ssl.CERT_REQUIRED
    assert context.check_hostname is True
    try:
        raise ssl.SSLCertVerificationError("self-signed certificate in certificate chain")
    except ssl.SSLCertVerificationError as exc:
        diagnostics = _request_failure_diagnostics(exc)
    assert diagnostics["error_category"] == "TLS_CERTIFICATE_VERIFY"
    assert diagnostics["error_type"] == "SSLCertVerificationError"


def test_unit_calibration_backoff_suppresses_repeated_failed_moex_polls(monkeypatch, tmp_path):
    from types import SimpleNamespace
    from app.runtime import FuturesRuntime
    from futures.contracts import FuturesContractSpec

    runtime = FuturesRuntime(market_data_config={
        "unit_calibration_database_path": str(tmp_path / "units.sqlite3"),
        "paper_state_database_path": str(tmp_path / "paper.sqlite3"),
    })
    spec = FuturesContractSpec(
        symbol="RIH7@RTSX", exchange="RTSX", currency="RUB",
        price_tick=Decimal("10"), tick_value=Decimal("1"),
        contract_size=Decimal("1"), quantity_step=1, minimum_quantity=1,
        initial_margin_long=Decimal("100"), initial_margin_short=Decimal("100"),
        expiration_date=date(2027, 3, 18), last_trade_date=date(2027, 3, 17),
        is_tradable=True, metadata_source="FINAM_GET_ASSET+GET_ASSET_PARAMS",
        tick_value_source="FINAM_GET_ASSET_PARAMS",
    )
    runtime.registry.replace([spec])
    runtime._connected = True
    runtime.broker = object()
    runtime.market_manager = SimpleNamespace(
        status=lambda: {"status": "RUNNING", "connected": True}
    )
    runtime.subscription_symbols = lambda: ("RIH7@RTSX",)
    runtime.diagnostic_subscription_symbols = lambda: ()
    calls = []

    async def unavailable(_symbol):
        calls.append(_symbol)
        return {
            "status": "REFERENCE_INCOMPLETE",
            "metadata": None,
            "reason": "MOEX_LOT_VOLUME_MISSING",
            "request_diagnostics": {"metadata": {"status": "OK"}},
        }

    monkeypatch.setattr("app.runtime.fetch_moex_futures_unit_reference", unavailable)
    first = asyncio.run(runtime._refresh_unit_calibration())
    second = asyncio.run(runtime._refresh_unit_calibration())

    assert first["completed"] == 1
    assert first["results"][0]["reason"] == "MOEX_LOT_VOLUME_MISSING"
    assert first["results"][0]["retry_after_sec"] >= 30
    assert second["status"] == "BACKOFF"
    assert second["reason"] == "MOEX_SOURCE_RETRY_BACKOFF"
    assert calls == ["RIH7@RTSX"]


def test_research_classifies_duplicate_trade_ids_separately_from_malformed_events():
    from futures.research import FuturesResearchShadow

    engine = FuturesResearchShadow({
        "RIH7": {
            "finam_symbol": "RIH7@RTSX",
            "quantity_unit": "CONTRACTS",
            "book_lot_size": 1,
            "trade_size_multiplier": 1,
            "price_tick": "10",
        }
    })
    first = {
        "event_type": "INSTRUMENT_TRADE",
        "ticker": "RIH7",
        "symbol": "RIH7@RTSX",
        "price": "100",
        "size": "1",
        "side": "BUY",
        "trade_id": "provider-trade-duplicate",
        "timestamp": "2026-12-18T10:00:00+00:00",
        "received_monotonic": 100.0,
    }
    assert engine.ingest(first) is None
    assert engine.last_ingest_accepted is True

    duplicate = {
        **first,
        "price": "999",
        "timestamp": "2026-12-18T10:00:01+00:00",
        "received_monotonic": 101.0,
    }
    assert engine.ingest(duplicate) is None
    assert engine.last_ingest_accepted is False
    assert engine.last_ingest_rejection_reason == "DUPLICATE_TRADE_ID"
    counts = engine.diagnostics()["counts"]
    assert counts["duplicate_trade_id"] == 1
    assert counts.get("malformed_event", 0) == 0



def test_moex_connection_failure_records_safe_nested_os_error(monkeypatch):
    import httpx

    from futures.moex_iss import fetch_moex_futures_unit_reference

    class FailingClient:
        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def get(self, url, params=None):
            try:
                raise OSError(11001, "getaddrinfo failed")
            except OSError as cause:
                raise httpx.ConnectError(
                    "All connection attempts failed",
                    request=httpx.Request("GET", url),
                ) from cause

    monkeypatch.setattr("futures.moex_iss.httpx.AsyncClient", FailingClient)
    outcome = asyncio.run(fetch_moex_futures_unit_reference("CRH7@RTSX"))

    assert outcome["status"] == "REFERENCE_INCOMPLETE"
    for endpoint in ("metadata", "orderbook", "trades"):
        diagnostics = outcome["request_diagnostics"][endpoint]
        assert diagnostics["status"] == "REQUEST_FAILED"
        assert diagnostics["error_type"] == "ConnectError"
        assert diagnostics["cause_type"] == "OSError"
        assert diagnostics["error_errno"] == 11001
        assert diagnostics["error_detail"] == "[Errno 11001] getaddrinfo failed"
        assert "https://" not in diagnostics["error_detail"]



def test_moex_unit_reference_retries_transient_server_errors(monkeypatch):
    from futures.moex_iss import fetch_moex_futures_unit_reference

    class FakeResponse:
        def __init__(self, status_code, payload):
            self.status_code = status_code
            self._payload = payload

        def raise_for_status(self):
            if self.status_code >= 400:
                import httpx
                request = httpx.Request("GET", "https://iss.moex.com/test")
                response = httpx.Response(self.status_code, request=request)
                raise httpx.HTTPStatusError("server error", request=request, response=response)

        def json(self):
            return self._payload

    class RetryingClient:
        calls = {}

        def __init__(self, *args, **kwargs):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            return False

        async def get(self, url, params=None):
            endpoint = (
                "orderbook" if url.endswith("/orderbook.json")
                else "trades" if url.endswith("/trades.json")
                else "metadata"
            )
            self.calls[endpoint] = self.calls.get(endpoint, 0) + 1
            if self.calls[endpoint] == 1:
                return FakeResponse(503, {})
            if endpoint == "metadata":
                payload = {"securities": {"columns": ["SECID", "BOARDID", "DECIMALS", "MINSTEP"], "data": []}}
            elif endpoint == "orderbook":
                payload = {"orderbook": {"columns": [], "data": []}, "dataversion": {"columns": [], "data": []}}
            else:
                payload = {"trades": {"columns": [], "data": []}}
            return FakeResponse(200, payload)

    monkeypatch.setattr("futures.moex_iss.httpx.AsyncClient", RetryingClient)
    outcome = asyncio.run(fetch_moex_futures_unit_reference("CRH7@RTSX"))

    assert outcome["request_diagnostics"]["metadata"]["status"] == "OK"
    assert outcome["request_diagnostics"]["metadata"]["attempts"] == 2
    assert outcome["request_diagnostics"]["orderbook"]["attempts"] == 2
    assert outcome["request_diagnostics"]["trades"]["attempts"] == 2
    assert RetryingClient.calls == {"metadata": 2, "orderbook": 2, "trades": 2}



def test_moex_invalid_json_diagnostics_capture_bounded_safe_response_details():
    from types import SimpleNamespace
    from futures.moex_iss import _response_body_diagnostics

    body = (
        b"<html><title>Gateway response</title>"
        b"<p>Request blocked; authorization=private-value</p></html>"
    )
    response = SimpleNamespace(
        content=body,
        encoding="utf-8",
        headers={"content-type": "text/html; charset=utf-8", "content-length": str(len(body))},
    )
    diagnostics = _response_body_diagnostics(response)

    assert diagnostics["content_type"].startswith("text/html")
    assert diagnostics["content_length"] == len(body)
    assert diagnostics["body_bytes_received"] == len(body)
    assert len(diagnostics["body_sha256"]) == 64
    assert "Gateway response" in diagnostics["body_preview"]
    assert "private-value" not in diagnostics["body_preview"]
    assert len(diagnostics["body_preview"]) <= 240
