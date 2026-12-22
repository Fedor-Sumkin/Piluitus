from datetime import datetime, timedelta, timezone

import pytest

from futures.paper_soak import FuturesPaperSoakError, FuturesPaperSoakMonitor


START = datetime(2026, 12, 15, 10, tzinfo=timezone.utc)
SYMBOLS = ("SIH7@RTSX",)


def monitor(**kwargs):
    return FuturesPaperSoakMonitor(
        duration_sec=10, sample_interval_sec=5, max_sample_gap_sec=10,
        min_contracts=1, max_queue_depth=10, **kwargs,
    )


def healthy(now=100):
    delivery = {
        "status": "CLEAN",
        "order_book": {
            "received": 20, "enqueued": 20, "processed": 20,
            "not_enqueued": 0, "stale_dropped": 0, "session_dropped": 0,
            "processing_rejected": 0, "processing_errors": 0,
            "queue_saturated": 0, "pending": 0, "loss_events": 0,
            "delivery_complete": True,
        },
        "trades": {
            "received": 30, "enqueued": 30, "processed": 30,
            "not_enqueued": 0, "stale_dropped": 0, "session_dropped": 0,
            "processing_rejected": 0, "processing_errors": 0,
            "queue_saturated": 0, "pending": 0, "loss_events": 0,
            "delivery_complete": True,
        },
    }
    return {
        "market_status": {
            "status": "RUNNING", "connected": True, "queue_depth": 0,
            "symbol_health": {symbol: {"ready_for_paper": True} for symbol in SYMBOLS},
            "delivery_integrity": delivery,
        },
        "paper_status": {
            "worker_started": True, "execution_routed": False,
            "worker": {"counts": {"errors": 0, "position_management_errors": 0}},
        },
        "ledger_audit": {"consistent": True},
        "contract_readiness": {
            "status": "READY_FOR_EXPLICIT_START",
            "market_data_ready": True,
            "contracts": [
                {"symbol": symbol, "ready": True, "selected_for_paper": True}
                for symbol in SYMBOLS
            ],
        },
        "paper_activity": {"orders": 2, "fills": 3, "realized_pnl": "0", "fees_total": "2"},
    }


def observe(target, clock, offset):
    payload = healthy(clock)
    return target.observe(
        **payload, now=clock,
        observed_at=START + timedelta(seconds=offset),
    )


def test_soak_accepts_one_exact_contract_and_requires_timezone_aware_start():
    target = monitor()
    with pytest.raises(FuturesPaperSoakError, match="MINIMUM_CONTRACTS"):
        target.start(symbols=(), now=100, started_at=START)
    with pytest.raises(FuturesPaperSoakError, match="timezone-aware"):
        target.start(symbols=SYMBOLS, now=100, started_at=datetime(2026, 12, 15, 10))
    with pytest.raises(FuturesPaperSoakError, match="exact SYMBOL"):
        target.start(symbols=("SIH7",), now=100, started_at=START)


def test_soak_passes_only_after_full_duration_and_enough_clean_samples():
    target = monitor()
    target.start(symbols=SYMBOLS, now=100, started_at=START)
    assert observe(target, 100, 0)["status"] == "RUNNING"
    assert observe(target, 105, 5)["status"] == "RUNNING"
    result = observe(target, 110, 10)
    assert result["status"] == "PASSED"
    assert result["sample_count"] == 3
    assert result["delivery"]["order_book"]["processed"] == 20
    assert result["paper_activity"]["fees_total"] == "2"
    assert result["upstream_sequence_gap_detection"] == "UNAVAILABLE_WITHOUT_PROVIDER_SEQUENCE"


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        (lambda p: p["market_status"].update(connected=False), "SOAK_MARKET_FEED_DISCONNECTED"),
        (lambda p: p["paper_status"].update(worker_started=False), "SOAK_PAPER_WORKER_NOT_RUNNING_OR_ROUTED"),
        (lambda p: p["paper_status"].update(execution_routed=True), "SOAK_PAPER_WORKER_NOT_RUNNING_OR_ROUTED"),
        (lambda p: p["ledger_audit"].update(consistent=False), "SOAK_PAPER_LEDGER_INCONSISTENT"),
        (lambda p: (p["market_status"]["delivery_integrity"].update(status="DEGRADED"), p["market_status"]["delivery_integrity"]["trades"].update(loss_events=1)), "SOAK_DELIVERY_INTEGRITY_NOT_CLEAN"),
        (lambda p: p["market_status"]["symbol_health"]["SIH7@RTSX"].update(ready_for_paper=False), "SOAK_SYMBOL_NOT_READY:SIH7@RTSX"),
        (lambda p: p["paper_status"]["worker"]["counts"].update(errors=1), "SOAK_PAPER_WORKER_ERRORS:errors"),
    ],
)
def test_soak_fails_closed_on_operational_degradation(change, reason):
    target = monitor()
    target.start(symbols=SYMBOLS, now=100, started_at=START)
    payload = healthy()
    change(payload)
    result = target.observe(
        **payload, now=100,
        observed_at=START,
    )
    assert result["status"] == "FAILED"
    assert result["reasons"] == [reason]


def test_soak_fails_on_sample_gap_and_delivery_counter_reset():
    target = monitor()
    target.start(symbols=SYMBOLS, now=100, started_at=START)
    observe(target, 100, 0)
    gap = observe(target, 111, 11)
    assert gap["status"] == "FAILED"
    assert gap["reasons"] == ["SOAK_SAMPLE_GAP_EXCEEDED"]

    restarted = monitor()
    restarted.start(symbols=SYMBOLS, now=100, started_at=START)
    observe(restarted, 100, 0)
    payload = healthy()
    payload["market_status"]["delivery_integrity"]["order_book"]["received"] = 1
    payload["market_status"]["delivery_integrity"]["order_book"]["enqueued"] = 1
    payload["market_status"]["delivery_integrity"]["order_book"]["processed"] = 1
    reset = restarted.observe(
        **payload, now=105, observed_at=START + timedelta(seconds=5),
    )
    assert reset["status"] == "FAILED"
    assert reset["reasons"] == ["SOAK_DELIVERY_COUNTER_RESET:order_book"]


def test_soak_stop_never_marks_an_incomplete_run_as_passed():
    target = monitor()
    target.start(symbols=SYMBOLS, now=100, started_at=START)
    result = target.stop(finished_at=START + timedelta(seconds=2))
    assert result["status"] == "STOPPED"
    assert result["reasons"] == ["PAPER_SOAK_STOPPED_BEFORE_COMPLETION"]


def test_soak_rejects_invalid_timing_and_queue_configuration():
    with pytest.raises(FuturesPaperSoakError):
        FuturesPaperSoakMonitor(duration_sec=True)
    with pytest.raises(FuturesPaperSoakError):
        FuturesPaperSoakMonitor(sample_interval_sec=0)
    with pytest.raises(FuturesPaperSoakError):
        FuturesPaperSoakMonitor(max_sample_gap_sec=2, sample_interval_sec=5)
    with pytest.raises(FuturesPaperSoakError, match="min_contracts"):
        FuturesPaperSoakMonitor(min_contracts=0)



def test_soak_rechecks_contract_readiness_on_every_sample():
    target = monitor()
    target.start(symbols=SYMBOLS, now=100, started_at=START)
    observe(target, 100, 0)
    payload = healthy()
    payload["contract_readiness"]["contracts"][0]["ready"] = False

    result = target.observe(
        **payload, now=105, observed_at=START + timedelta(seconds=5)
    )

    assert result["status"] == "FAILED"
    assert result["reasons"] == ["SOAK_CONTRACT_NOT_READY:SIH7@RTSX"]


def test_soak_requires_selected_contracts_to_remain_selected():
    target = monitor()
    target.start(symbols=SYMBOLS, now=100, started_at=START)
    payload = healthy()
    payload["contract_readiness"]["contracts"][0]["selected_for_paper"] = False

    result = target.observe(**payload, now=100, observed_at=START)

    assert result["status"] == "FAILED"
    assert result["reasons"] == ["SOAK_CONTRACT_NOT_READY:SIH7@RTSX"]


def test_soak_pass_can_be_revoked_when_final_diagnostic_audit_fails():
    target = monitor()
    target.start(symbols=SYMBOLS, now=100, started_at=START)
    observe(target, 100, 0)
    observe(target, 105, 5)
    assert observe(target, 110, 10)["status"] == "PASSED"

    result = target.invalidate_pass(
        "SOAK_DIAGNOSTIC_JOURNAL_WRITE_FAILED",
        finished_at=START + timedelta(seconds=11),
    )

    assert result["status"] == "FAILED"
    assert result["reasons"] == ["SOAK_DIAGNOSTIC_JOURNAL_WRITE_FAILED"]
