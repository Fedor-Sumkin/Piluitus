from execution.paper_fill_ledger import extend_partial_fill_summary


def _fill(**updates):
    result = {
        "quantity_shares": 10,
        "gross_pnl_rub": 10.0,
        "allocated_entry_commission_rub": 0.1,
        "exit_commission_rub": 0.1,
        "net_pnl_rub": 9.8,
    }
    result.update(updates)
    return result


def test_new_partial_fill_creates_complete_cumulative_summary():
    summary = extend_partial_fill_summary({}, _fill(), previous_fills=[])
    assert summary["complete"] is True
    assert summary["fill_count"] == 1
    assert summary["quantity_shares"] == 10
    assert summary["net_pnl_rub"] == 9.8


def test_existing_complete_summary_is_extended_without_losing_totals():
    prior = {
        "version": 1, "complete": True, "fill_count": 1,
        "quantity_shares": 10, "gross_pnl_rub": 10.0,
        "allocated_entry_commission_rub": 0.1,
        "exit_commission_rub": 0.1, "net_pnl_rub": 9.8,
    }
    summary = extend_partial_fill_summary(
        {"exit_partial_fill_count": 1, "exit_partial_fill_summary": prior},
        _fill(), previous_fills=[],
    )
    assert summary["complete"] is True
    assert summary["fill_count"] == 2
    assert summary["quantity_shares"] == 20
    assert summary["net_pnl_rub"] == 19.6


def test_corrupt_existing_summary_remains_incomplete_after_new_fill():
    prior = {
        "version": 1, "complete": True, "fill_count": 1,
        "quantity_shares": 10, "gross_pnl_rub": float("nan"),
        "allocated_entry_commission_rub": 0.1,
        "exit_commission_rub": 0.1, "net_pnl_rub": 9.8,
    }
    summary = extend_partial_fill_summary(
        {"exit_partial_fill_count": 1, "exit_partial_fill_summary": prior},
        _fill(), previous_fills=[],
    )
    assert summary["complete"] is False
    assert summary["fill_count"] == 2


def test_invalid_new_fill_cannot_extend_a_verified_summary():
    summary = extend_partial_fill_summary(
        {}, _fill(quantity_shares=1.5), previous_fills=[],
    )
    assert summary["complete"] is False


def test_legacy_truncated_fill_history_cannot_be_marked_complete():
    summary = extend_partial_fill_summary(
        {"exit_partial_fill_count": 101}, _fill(), previous_fills=[_fill()] * 100,
    )
    assert summary["complete"] is False
    assert summary["fill_count"] == 102
