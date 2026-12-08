from types import SimpleNamespace

from futures.research_diagnostics import FuturesResearchDiagnostics
from futures.research import FuturesResearchObservation


def _observation(status="BLOCKED", blockers=("OFI_NOT_SUPPORTIVE",)):
    scenario = SimpleNamespace(
        setup="TREND_CONTINUATION",
        direction="BUY",
        evidence=("SPREAD_ACCEPTABLE",),
        blockers=blockers,
    )
    flow = SimpleNamespace(
        valid=True, spread_ticks=1, queue_imbalance=0.2,
        order_flow_imbalance=-0.1, trade_imbalance=0.3,
        classified_trade_ratio=0.8,
    )
    structure = SimpleNamespace(reason="TREND_CONFIRMED")
    return FuturesResearchObservation(
        symbol="Si-3.27@RTSX", status=status, reason="ORDER_FLOW_CONFIRMATION_FAILED",
        closed_bar_count=12, structure=structure, order_flow=flow, scenario=scenario,
    )


def test_diagnostics_retains_candidate_evidence_and_blockers():
    diagnostics = FuturesResearchDiagnostics(history_limit=2)
    diagnostics.record(_observation())

    result = diagnostics.diagnostics()
    assert result["retained"] == 1
    assert result["recent"][0]["symbol"] == "SI-3.27@RTSX"
    assert result["recent"][0]["setup"] == "TREND_CONTINUATION"
    assert result["recent"][0]["blockers"] == ["OFI_NOT_SUPPORTIVE"]
    assert result["counts"]["BLOCKED"] == 1
    assert result["counts"]["reason:OFI_NOT_SUPPORTIVE"] == 1


def test_diagnostics_history_is_bounded_but_counts_are_cumulative():
    diagnostics = FuturesResearchDiagnostics(history_limit=2)
    diagnostics.record(_observation())
    diagnostics.record(_observation(status="OBSERVE", blockers=()))
    diagnostics.record(_observation(status="SHADOW_READY", blockers=()))

    result = diagnostics.diagnostics()
    assert result["retained"] == 2
    assert result["counts"]["BLOCKED"] == 2
    assert result["counts"]["OBSERVE"] == 1
    assert result["counts"]["SHADOW_READY"] == 1
