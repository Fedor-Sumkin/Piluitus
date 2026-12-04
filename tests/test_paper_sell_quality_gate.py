from __future__ import annotations

import time
import unittest
from unittest.mock import patch

from strategy.signal_guard import (
    validate_entry_evidence, validate_paper_directional_quality,
    validate_paper_sell_quality, validate_signal_evidence,
)


def sell_metrics() -> dict[str, object]:
    return {
        "price_change_pct": -0.20,
        "price_vs_vwap_pct": -0.12,
        "volume_spike": 2.0,
        "spread_pct": 0.08,
        "spread_available": 1.0,
        "bid_ask_available": 1.0,
        "bid_quote_age_sec": 0.2,
        "ask_quote_age_sec": 0.2,
        "bid": 99.9,
        "ask": 100.0,
        "order_book_valid": 1.0,
        "order_book_age_sec": 0.2,
        "bbo_max_age_sec": 2.0,
        "bar_atr_pct": 0.40,
        "bar_atr": 0.40,
        "current_price": 100.0,
        "bar_pattern_confirmed": 1.0,
        "bar_pattern_direction_code": -1.0,
        "bar_pattern_name": "M1_RANGE_BREAKOUT_SELL",
        "bar_breakout_up": 0.0,
        "bar_breakout_down": 1.0,
        "bar_pullback_buy": 0.0,
        "bar_pullback_sell": 0.0,
        "bar_pattern_quality_score": 90.0,
        "bar_pattern_signal_close": 100.0,
        "_bar_pattern_signal_at_monotonic": time.monotonic(),
        "trade_data_ready": 1.0,
        "trade_metrics_age_sec": 0.5,
        "trade_flow_imbalance_30s": -0.25,
    }


def buy_metrics() -> dict[str, object]:
    metrics = sell_metrics()
    metrics["price_change_pct"] = 0.20
    metrics["price_vs_vwap_pct"] = 0.12
    metrics["trade_flow_imbalance_30s"] = 0.25
    metrics.update({
        "bar_pattern_direction_code": 1.0,
        "bar_pattern_name": "M1_RANGE_BREAKOUT_BUY",
        "bar_breakout_up": 1.0,
        "bar_breakout_down": 0.0,
        "bar_pullback_buy": 0.0,
        "bar_pullback_sell": 0.0,
    })
    return metrics


class PaperSellQualityGateTests(unittest.TestCase):
    def test_sell_passes_only_with_full_direction_and_fresh_seller_flow(self) -> None:
        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_SELL_STRICT_GATE": "true",
            "PILUITUS_PAPER_SELL_MIN_FLOW_IMBALANCE": "0.10",
        }, clear=False):
            valid, reason = validate_paper_sell_quality(sell_metrics())
        self.assertTrue(valid, reason)
        self.assertIn("строгую проверку", reason)

    def test_sell_accepts_neutral_vwap_when_price_impulse_and_seller_flow_align(self) -> None:
        metrics = sell_metrics()
        metrics["price_vs_vwap_pct"] = -0.01
        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_SELL_STRICT_GATE": "true",
            "PILUITUS_PAPER_SELL_MIN_FLOW_IMBALANCE": "0.10",
        }, clear=False):
            valid, reason = validate_paper_sell_quality(metrics)
        self.assertTrue(valid, reason)
        self.assertIn("нейтральном VWAP", reason)

    def test_sell_blocks_neutral_vwap_without_directional_impulse_or_fresh_m1(self) -> None:
        metrics = sell_metrics()
        metrics["price_change_pct"] = -0.005
        metrics["price_vs_vwap_pct"] = -0.01
        metrics["bar_pattern_confirmed"] = 0.0
        metrics["bar_pattern_name"] = ""
        metrics["bar_pattern_direction_code"] = 0.0
        metrics["bar_breakout_down"] = 0.0
        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_SELL_STRICT_GATE": "true",
        }, clear=False):
            valid, reason = validate_paper_sell_quality(metrics)
        self.assertFalse(valid)
        self.assertIn("самостоятельный импульс цены", reason)

    def test_sell_blocks_neutral_vwap_when_m1_pattern_exists_but_price_is_flat(self) -> None:
        metrics = sell_metrics()
        metrics["price_change_pct"] = 0.0
        metrics["price_vs_vwap_pct"] = -0.01
        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_SELL_STRICT_GATE": "true",
            "PILUITUS_PAPER_M1_NEUTRAL_VWAP_ENABLED": "false",
        }, clear=False):
            valid, reason = validate_paper_directional_quality(
                "SELL", metrics, paper_mode=True
            )
        self.assertFalse(valid)
        self.assertIn("самостоятельный импульс цены", reason)

    def test_sell_blocks_ready_but_too_small_aggressor_sample(self) -> None:
        metrics = sell_metrics()
        metrics.update({
            "trade_flow_ready": 1.0,
            "trade_flow_known_trade_count_30s": 9,
            "trade_flow_known_volume_share_30s": 1.0,
            "trade_flow_min_known_trades_30s": 3,
            "trade_flow_min_known_volume_share": 0.50,
        })
        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_SELL_STRICT_GATE": "true",
            "PILUITUS_PAPER_MIN_KNOWN_TRADES_30S": "10",
        }, clear=False):
            valid, reason = validate_paper_directional_quality(
                "SELL", metrics, paper_mode=True
            )
        self.assertFalse(valid)
        self.assertIn("известных сделок=9/10", reason)

    def test_weak_or_opposing_aggressor_flow_blocks_paper_sell(self) -> None:
        metrics = sell_metrics()
        metrics["trade_flow_imbalance_30s"] = 0.05
        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_SELL_STRICT_GATE": "true",
        }, clear=False):
            valid, reason = validate_paper_sell_quality(metrics)
        self.assertFalse(valid)
        self.assertIn("агрессивного потока продавцов", reason)

    def test_incomplete_aggressor_classification_blocks_paper_sell(self) -> None:
        metrics = sell_metrics()
        metrics.update({
            "trade_flow_ready": 0.0,
            "trade_flow_known_trade_count_30s": 2,
            "trade_flow_min_known_trades_30s": 3,
            "trade_flow_known_volume_share_30s": 0.25,
            "trade_flow_min_known_volume_share": 0.50,
        })
        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_SELL_STRICT_GATE": "true",
        }, clear=False):
            valid, reason = validate_paper_directional_quality(
                "SELL", metrics, paper_mode=True
            )
        self.assertFalse(valid)
        self.assertIn("недостаточно данных о стороне агрессора", reason)

    def test_stale_trade_flow_blocks_paper_sell(self) -> None:
        metrics = sell_metrics()
        metrics["trade_metrics_age_sec"] = 5.1
        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_SELL_STRICT_GATE": "true",
        }, clear=False):
            valid, reason = validate_paper_sell_quality(metrics)
        self.assertFalse(valid)
        self.assertIn("устарел", reason)

    def test_gate_does_not_change_live_or_explicitly_disabled_mode(self) -> None:
        with patch.dict("os.environ", {
            "PAPER_TRADING": "false",
            "PILUITUS_PAPER_SELL_STRICT_GATE": "true",
        }, clear=False):
            self.assertTrue(validate_paper_sell_quality({})[0])
        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_SELL_STRICT_GATE": "false",
        }, clear=False):
            self.assertTrue(validate_paper_sell_quality({})[0])

    def test_common_signal_validator_does_not_require_trade_flow_metrics(self) -> None:
        metrics = sell_metrics()
        metrics.pop("trade_data_ready")
        metrics.pop("trade_metrics_age_sec")
        metrics.pop("trade_flow_imbalance_30s")
        valid, reason = validate_signal_evidence("SELL", metrics)
        self.assertTrue(valid, reason)

    def test_strict_sell_gate_is_applied_by_paper_entry_validator(self) -> None:
        metrics = sell_metrics()
        metrics["trade_flow_imbalance_30s"] = 0.0
        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_SELL_STRICT_GATE": "true",
            "PILUITUS_PAPER_COMMISSION_PCT": "0.0354",
            "PILUITUS_PAPER_SLIPPAGE_BPS": "1.0",
            "PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO": "0.50",
        }, clear=False):
            valid, reason = validate_entry_evidence("SELL", metrics, paper_mode=True)
        self.assertFalse(valid)
        self.assertIn("агрессивного потока продавцов", reason)

    def test_paper_entry_requires_a_confirmed_order_book(self) -> None:
        metrics = buy_metrics()
        metrics["order_book_valid"] = 0.0
        with patch.dict("os.environ", {
            "PILUITUS_PAPER_COMMISSION_PCT": "0.0354",
            "PILUITUS_PAPER_SLIPPAGE_BPS": "1.0",
            "PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO": "0.50",
        }, clear=False):
            valid, reason = validate_entry_evidence("BUY", metrics, paper_mode=True)
        self.assertFalse(valid)
        self.assertIn("ORDER_BOOK не подтверждён", reason)

    def test_paper_entry_rejects_stale_order_book(self) -> None:
        metrics = buy_metrics()
        metrics["order_book_age_sec"] = 2.5
        with patch.dict("os.environ", {
            "PILUITUS_PAPER_COMMISSION_PCT": "0.0354",
            "PILUITUS_PAPER_SLIPPAGE_BPS": "1.0",
            "PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO": "0.50",
        }, clear=False):
            valid, reason = validate_entry_evidence("BUY", metrics, paper_mode=True)
        self.assertFalse(valid)
        self.assertIn("стакан устарел", reason)

    def test_paper_entry_blocks_round_trip_costs_that_consume_too_much_atr(self) -> None:
        metrics = buy_metrics()
        metrics["bar_atr_pct"] = 0.15
        with patch.dict("os.environ", {
            "PILUITUS_PAPER_COMMISSION_PCT": "0.0354",
            "PILUITUS_PAPER_SLIPPAGE_BPS": "1.0",
            "PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO": "0.50",
        }, clear=False):
            valid, reason = validate_entry_evidence("BUY", metrics, paper_mode=True)
        self.assertFalse(valid)
        self.assertIn("round-trip издержки слишком велики", reason)

    def test_paper_entry_accepts_confirmed_book_when_known_costs_fit_atr(self) -> None:
        metrics = buy_metrics()
        with patch.dict("os.environ", {
            "PILUITUS_PAPER_COMMISSION_PCT": "0.0354",
            "PILUITUS_PAPER_SLIPPAGE_BPS": "1.0",
            "PILUITUS_MAX_ENTRY_COST_TO_ATR_RATIO": "0.50",
        }, clear=False):
            valid, reason = validate_entry_evidence("BUY", metrics, paper_mode=True)
        self.assertTrue(valid, reason)
        self.assertIn("cost/ATR=", reason)

    def test_paper_entry_validator_does_not_apply_sell_gate_outside_paper_mode(self) -> None:
        metrics = sell_metrics()
        metrics["trade_flow_imbalance_30s"] = 0.0
        with patch.dict("os.environ", {
            "PAPER_TRADING": "true",
            "PILUITUS_PAPER_SELL_STRICT_GATE": "true",
        }, clear=False):
            valid, reason = validate_entry_evidence("SELL", metrics, paper_mode=False)
        self.assertTrue(valid, reason)


if __name__ == "__main__":
    unittest.main()
