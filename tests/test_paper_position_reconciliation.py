from strategy.paper_position_reconciliation import audit_open_paper_position


def _trade(**updates):
    trade = {
        "id": "PAPER-1",
        "ticker": "SBER",
        "side": "BUY",
        "status": "OPEN",
        "entry_price": 100.0,
        "initial_stop_loss": 99.0,
        "stop_loss": 100.5,
        "take_profit": 103.0,
        "original_volume": 100,
        "volume": 50,
        "original_lots": 2,
        "lots": 1,
        "lot_size": 50,
        "exit_partial_fills": [{
            "quantity_shares": 50,
            "fill_price_after_slippage": 101.0,
            "net_pnl_rub": 50.0,
        }],
        "exit_partial_fill_count": 1,
        "realized_net_pnl_rub": 50.0,
    }
    trade.update(updates)
    return trade


def test_restored_position_passes_complete_partial_fill_reconciliation():
    result = audit_open_paper_position(_trade(), expected_order_id="PAPER-1")
    assert result["valid"] is True
    assert result["status"] == "VERIFIED"
    assert result["remaining_shares"] == 50
    assert result["original_shares"] == 100
    assert result["partial_fills_verified"] is True


def test_partial_fill_quantity_mismatch_requires_manual_review():
    trade = _trade(exit_partial_fills=[{
        "quantity_shares": 25,
        "fill_price_after_slippage": 101.0,
        "net_pnl_rub": 25.0,
    }])
    result = audit_open_paper_position(trade)
    assert result["valid"] is False
    assert "PARTIAL_FILL_QUANTITY_DOES_NOT_RECONCILE" in result["reasons"]


def test_partial_fill_pnl_mismatch_requires_manual_review():
    trade = _trade(realized_net_pnl_rub=70.0)
    result = audit_open_paper_position(trade)
    assert result["valid"] is False
    assert "PARTIAL_FILL_NET_PNL_DOES_NOT_RECONCILE" in result["reasons"]



def test_fractional_share_quantities_are_not_restored():
    result = audit_open_paper_position(_trade(volume=49.5))
    assert result["valid"] is False
    assert "REMAINING_VOLUME_NOT_WHOLE_SHARES" in result["reasons"]


def test_fractional_original_quantity_is_not_restored():
    result = audit_open_paper_position(_trade(original_volume=100.5))
    assert result["valid"] is False
    assert "ORIGINAL_VOLUME_NOT_WHOLE_SHARES" in result["reasons"]


def test_armed_trailing_stop_requires_a_valid_high_water_mark():
    trade = _trade(paper_trailing_armed=True)
    result = audit_open_paper_position(trade)
    assert result["valid"] is False
    assert "TRAILING_HIGH_WATER_MISSING" in result["reasons"]


def test_buy_trailing_high_water_must_not_be_below_entry():
    trade = _trade(
        paper_trailing_armed=True,
        paper_trailing_high_water_price=99.5,
    )
    result = audit_open_paper_position(trade)
    assert result["valid"] is False
    assert "TRAILING_HIGH_WATER_DIRECTION_MISMATCH" in result["reasons"]


def test_sell_trailing_high_water_must_not_be_above_entry():
    trade = _trade(
        side="SELL",
        initial_stop_loss=101.0,
        stop_loss=100.5,
        take_profit=97.0,
        paper_trailing_armed=True,
        paper_trailing_high_water_price=100.5,
    )
    result = audit_open_paper_position(trade)
    assert result["valid"] is False
    assert "TRAILING_HIGH_WATER_DIRECTION_MISMATCH" in result["reasons"]


def test_invalid_trailing_armed_flag_requires_review():
    result = audit_open_paper_position(
        _trade(paper_trailing_armed="false", paper_trailing_high_water_price=101.0)
    )
    assert result["valid"] is False
    assert "TRAILING_ARMED_FLAG_INVALID" in result["reasons"]


def test_valid_restored_trailing_state_is_preserved():
    result = audit_open_paper_position(
        _trade(paper_trailing_armed=True, paper_trailing_high_water_price=101.0)
    )
    assert result["valid"] is True

def test_wrong_journal_key_is_not_restored_under_another_order_id():
    result = audit_open_paper_position(_trade(), expected_order_id="PAPER-OTHER")
    assert result["valid"] is False
    assert "ORDER_ID_KEY_MISMATCH" in result["reasons"]

def test_truncated_partial_fill_ledger_requires_manual_review():
    fills = [{
        "quantity_shares": 1,
        "fill_price_after_slippage": 101.0,
        "net_pnl_rub": 1.0,
    }] * 100
    trade = _trade(
        original_volume=200, volume=100, original_lots=200, lots=100, lot_size=1,
        exit_partial_fills=fills, exit_partial_fill_count=101,
        realized_net_pnl_rub=100.0,
    )
    result = audit_open_paper_position(trade)
    assert result["valid"] is False
    assert "PARTIAL_FILL_LEDGER_TRUNCATED_REQUIRES_REVIEW" in result["reasons"]


def test_reduced_open_position_without_partial_ledger_requires_review():
    trade = _trade(exit_partial_fills=None, exit_partial_fill_count=0)
    result = audit_open_paper_position(trade)
    assert result["valid"] is False
    assert "PARTIAL_FILL_LEDGER_MISSING_FOR_REDUCED_POSITION" in result["reasons"]



def test_legacy_journal_uses_verified_instrument_lot_size_when_field_is_absent():
    trade = _trade(
        original_volume=10, volume=10, original_lots=1, lots=1,
        exit_partial_fills=[], exit_partial_fill_count=0,
        realized_net_pnl_rub=0.0,
    )
    trade.pop("lot_size")
    result = audit_open_paper_position(trade, fallback_lot_size=10)
    assert result["valid"] is True
    assert result["remaining_shares"] == 10


def test_truncated_detail_window_uses_complete_cumulative_summary():
    fills = [{
        "quantity_shares": 1,
        "fill_price_after_slippage": 101.0,
        "gross_pnl_rub": 1.0,
        "allocated_entry_commission_rub": 0.01,
        "exit_commission_rub": 0.01,
        "net_pnl_rub": 0.98,
    }] * 100
    trade = _trade(
        original_volume=200, volume=100, original_lots=200, lots=100, lot_size=1,
        exit_partial_fills=fills, exit_partial_fill_count=101,
        realized_net_pnl_rub=98.98,
        exit_partial_fill_summary={
            "version": 1, "complete": True, "fill_count": 101,
            "quantity_shares": 100, "gross_pnl_rub": 101.0,
            "allocated_entry_commission_rub": 1.01,
            "exit_commission_rub": 1.01, "net_pnl_rub": 98.98,
        },
    )
    result = audit_open_paper_position(trade)
    assert result["valid"] is True
    assert result["partial_fills_verified"] is True
    assert result["partial_ledger_truncated"] is True


def test_truncated_detail_window_without_complete_summary_requires_review():
    fills = [{
        "quantity_shares": 1,
        "fill_price_after_slippage": 101.0,
        "net_pnl_rub": 1.0,
    }] * 100
    trade = _trade(
        original_volume=200, volume=100, original_lots=4, lots=2,
        exit_partial_fills=fills, exit_partial_fill_count=101,
        realized_net_pnl_rub=100.0,
    )
    result = audit_open_paper_position(trade)
    assert result["valid"] is False
    assert "PARTIAL_FILL_LEDGER_TRUNCATED_REQUIRES_REVIEW" in result["reasons"]


def test_summary_count_and_quantity_mismatch_requires_review():
    trade = _trade(exit_partial_fill_summary={
        "version": 1, "complete": True, "fill_count": 2,
        "quantity_shares": 25, "gross_pnl_rub": 50.0,
        "allocated_entry_commission_rub": 0.0,
        "exit_commission_rub": 0.0, "net_pnl_rub": 50.0,
    })
    result = audit_open_paper_position(trade)
    assert result["valid"] is False
    assert "PARTIAL_FILL_SUMMARY_COUNT_MISMATCH" in result["reasons"]
    assert "PARTIAL_FILL_SUMMARY_QUANTITY_DOES_NOT_RECONCILE" in result["reasons"]


def test_incomplete_cumulative_summary_is_not_reported_as_verified():
    fills = [{
        "quantity_shares": 1,
        "fill_price_after_slippage": 101.0,
        "net_pnl_rub": 1.0,
    }] * 100
    trade = _trade(
        original_volume=200, volume=100, original_lots=200, lots=100, lot_size=1,
        exit_partial_fills=fills, exit_partial_fill_count=101,
        realized_net_pnl_rub=100.0,
        exit_partial_fill_summary={
            "version": 1, "complete": False, "fill_count": 101,
            "quantity_shares": 100, "net_pnl_rub": 100.0,
        },
    )
    result = audit_open_paper_position(trade)
    assert result["valid"] is False
    assert result["partial_fills_verified"] is False
    assert "PARTIAL_FILL_SUMMARY_INCOMPLETE_OR_UNSUPPORTED" in result["reasons"]
