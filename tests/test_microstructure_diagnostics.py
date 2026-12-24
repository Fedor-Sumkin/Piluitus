from __future__ import annotations

import math

from strategy.microstructure_diagnostics import build_microstructure_diagnostics


def _build(**overrides):
    args = {
        "side": "BUY",
        "metrics": {
            "queue_imbalance": 0.24,
            "queue_imbalance_available": 1.0,
            "ofi_5s_available": 1.0,
            "ofi_5s": 0.18,
            "ofi_5s_samples": 12,
            "ofi_5s_coverage_sec": 4.5,
        },
        "queue_available": True,
        "queue_imbalance": 0.22,
        "queue_coverage": 3.25,
        "flow_ready": True,
        "flow_imbalance": 0.31,
        "spread_atr_ratio": 0.125,
    }
    args.update(overrides)
    return build_microstructure_diagnostics(**args)


def test_builds_available_queue_flow_ofi_and_spread_diagnostics():
    result = _build()
    assert result == {
        "queue_imbalance": 0.24,
        "queue_imbalance_5s": 0.22,
        "queue_imbalance_5s_coverage_sec": 3.25,
        "trade_flow_imbalance_30s": 0.31,
        "ofi_5s": 0.18,
        "ofi_5s_available": 1.0,
        "ofi_5s_samples": 12,
        "ofi_5s_coverage_sec": 4.5,
        "ofi_directional_alignment": "SUPPORTS",
        "spread_atr_ratio": 0.125,
    }


def test_sell_ofi_alignment_is_directional_and_diagnostic_only():
    result = _build(side="SELL")
    assert result["ofi_directional_alignment"] == "OPPOSES"
    assert result["ofi_5s"] == 0.18


def test_unavailable_measurements_remain_explicitly_null():
    result = _build(
        metrics={"queue_imbalance_available": 0.0, "ofi_5s_available": 0.0},
        queue_available=False,
        flow_ready=False,
        spread_atr_ratio=math.inf,
    )
    assert result["queue_imbalance"] is None
    assert result["queue_imbalance_5s"] is None
    assert result["trade_flow_imbalance_30s"] is None
    assert result["ofi_5s"] is None
    assert result["ofi_directional_alignment"] == "NEUTRAL_OR_UNAVAILABLE"
    assert result["spread_atr_ratio"] is None


def test_nonfinite_ofi_is_neutral_and_invalid_samples_fail_to_zero():
    result = _build(metrics={
        "queue_imbalance_available": 0.0,
        "ofi_5s_available": 1.0,
        "ofi_5s": math.nan,
        "ofi_5s_samples": math.inf,
    })
    assert result["ofi_5s"] == 0.0
    assert result["ofi_5s_samples"] == 0
    assert result["ofi_directional_alignment"] == "NEUTRAL_OR_UNAVAILABLE"


def test_microstructure_diagnostics_do_not_mutate_source_metrics():
    metrics = {"ofi_5s_available": 1.0, "ofi_5s": -0.2}
    original = dict(metrics)
    _build(metrics=metrics)
    assert metrics == original
