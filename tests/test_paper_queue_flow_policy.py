from strategy.paper_queue_flow_policy import build_paper_queue_flow_conflict_reason


def _build(**overrides):
    values = {
        "paper_mode": True,
        "guard_enabled": True,
        "conflict_detected": True,
        "queue_imbalance": 0.4,
        "trade_flow_imbalance": -0.3,
    }
    values.update(overrides)
    return build_paper_queue_flow_conflict_reason(**values)


def test_blocks_persistent_queue_flow_conflict_with_finite_metrics():
    reason = _build()

    assert "queue=+0.400" in reason
    assert "flow=-0.300" in reason
    assert "PAPER-вход заблокирован" in reason


def test_does_not_block_when_not_in_paper_mode():
    assert _build(paper_mode=False) == ""


def test_does_not_block_when_guard_is_disabled():
    assert _build(guard_enabled=False) == ""


def test_does_not_block_without_detected_conflict():
    assert _build(conflict_detected=False) == ""


def test_uses_generic_reason_when_metrics_are_missing_or_non_finite():
    reason = _build(queue_imbalance=float("nan"), trade_flow_imbalance=None)

    assert "queue=" not in reason
    assert "flow=" not in reason
    assert "противоречит потоку сделок" in reason
