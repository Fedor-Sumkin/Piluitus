"""Tests that the LLM prompt cannot invert the locally selected candidate side."""
from __future__ import annotations

import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx

from ai_engine import AIEngine


class AIEngineDirectionContractTests(unittest.TestCase):
    def _prompt(self, direction: str) -> str:
        return AIEngine._build_live_prompt(
            ticker="WUSH",
            price=38.0,
            volume=100,
            candidate_direction=direction,
            metrics={},
            rag_context="",
            max_chars=2100,
            include_rule_text=False,
        )

    def test_buy_candidate_requests_approval_not_direction_choice(self) -> None:
        prompt = self._prompt("BUY")
        self.assertIn("Exact keys: final_decision=APPROVE|HOLD, confidence_score=number 0..1", prompt)
        self.assertNotIn("required final_decision=", prompt)
        self.assertIn("Never select, change, invert, or output BUY/SELL", prompt)
        self.assertIn("APPROVE authorizes only the exact local candidate side", prompt)
        self.assertIn("Ask depletion is supporting evidence, not mandatory for BUY", prompt)
        self.assertNotIn("Bid depletion is supporting evidence", prompt)
        self.assertIn("candidate=BUY", prompt)
        self.assertIn("BUY requires positive 15s trade momentum", prompt)
        self.assertLessEqual(len(prompt), 2100)

    def test_sell_candidate_requests_approval_not_direction_choice(self) -> None:
        prompt = self._prompt("SELL")
        self.assertIn("Exact keys: final_decision=APPROVE|HOLD, confidence_score=number 0..1", prompt)
        self.assertNotIn("required final_decision=", prompt)
        self.assertIn("Never select, change, invert, or output BUY/SELL", prompt)
        self.assertIn("APPROVE authorizes only the exact local candidate side", prompt)
        self.assertIn("Bid depletion is supporting evidence, not mandatory for SELL", prompt)
        self.assertNotIn("Ask depletion is supporting evidence", prompt)
        self.assertIn("candidate=SELL", prompt)
        self.assertIn("SELL requires negative 15s trade momentum", prompt)
        self.assertLessEqual(len(prompt), 2100)

    def test_prompt_includes_raw_volume_spike_and_baseline_quality_metrics(self) -> None:
        prompt = AIEngine._build_live_prompt(
            ticker="SBER",
            price=100.0,
            volume=10,
            candidate_direction="BUY",
            metrics={
                "trade_data_ready": 1.0,
                "volume_spike": 8.0,
                "volume_spike_raw": 8.25,
                "trade_count_5s": 12,
                "trade_baseline_bucket_count": 10,
                "trade_baseline_min_bucket_count": 4,
                "trade_baseline_trade_count": 48,
            },
            rag_context="",
            max_chars=2100,
            include_rule_text=False,
        )
        for expected in (
            "volume_spike_raw=8.25",
            "trade_count_5s=12",
            "trade_baseline_bucket_count=10",
            "trade_baseline_min_bucket_count=4",
            "trade_baseline_trade_count=48",
        ):
            self.assertIn(expected, prompt)

    def test_prompt_includes_confirmed_book_queue_ofi_and_round_trip_costs(self) -> None:
        prompt = AIEngine._build_live_prompt(
            ticker="SBER",
            price=100.0,
            volume=10,
            candidate_direction="BUY",
            metrics={
                "trade_data_mode": 1.0,
                "trade_data_ready": 1.0,
                "trade_metrics_age_sec": 0.2,
                "trade_flow_imbalance_30s": 0.25,
                "trade_flow_ready": 1.0,
                "trade_flow_known_trade_count_30s": 8,
                "trade_flow_known_volume_share_30s": 0.85,
                "trade_flow_min_known_trades_30s": 3,
                "trade_flow_min_known_volume_share": 0.50,
                "order_book_valid": 1.0,
                "order_book_age_sec": 0.3,
                "queue_imbalance_5s": 0.35,
                "queue_imbalance_5s_available": 1.0,
                "queue_imbalance_5s_coverage_sec": 4.0,
                "queue_imbalance_5s_age_sec": 0.2,
                "ofi_5s": 0.18,
                "ofi_5s_available": 1.0,
                "ofi_5s_coverage_sec": 4.0,
                "ofi_5s_age_sec": 0.2,
                "entry_cost_to_atr_ratio": 0.31,
                "entry_cost_to_atr_limit": 0.50,
                "entry_minimum_favorable_move_pct": 0.12,
                "entry_cost_model_status": "INCOMPLETE_OR_ZERO_ASSUMPTION",
            },
            rag_context="",
            max_chars=2100,
            include_rule_text=False,
        )
        for expected in (
            "order_book_valid=1",
            "queue_imbalance_5s=0.35",
            "ofi_5s=0.18",
            "entry_cost_to_atr_ratio=0.31",
            "trade_data_mode=1",
            "trade_flow_ready=1",
            "trade_flow_known_trade_count_30s=8",
            "trade_flow_known_volume_share_30s=0.85",
            "entry_minimum_favorable_move_pct=0.12",
        ):
            self.assertIn(expected, prompt)
        self.assertIn("time-weighted best Bid-vs-Ask size", prompt)
        self.assertIn("depth-normalized best-quote order-flow pressure", prompt)
        self.assertLessEqual(len(prompt), 2100)

    def test_prompt_reserves_rag_m1_rule_and_mandatory_live_evidence(self) -> None:
        rag = (
            "[RISK / RISK_PER_TRADE]: risk <=0.5%; net R:R >=1.0.\n"
            "[SELL / M1_RANGE_BREAKOUT_SELL]: fresh bearish breakout close; body >=55%."
        )
        prompt = AIEngine._build_live_prompt(
            ticker="SBER", price=100.0, volume=10, candidate_direction="SELL",
            metrics={
                "trade_data_mode": 1.0, "trade_data_ready": 1.0,
                "trade_metrics_age_sec": 0.2, "trade_flow_imbalance_30s": -0.4,
                "trade_flow_ready": 1.0, "trade_flow_known_trade_count_30s": 8,
                "trade_flow_known_volume_share_30s": 0.9,
                "trade_flow_min_known_trades_30s": 3,
                "trade_flow_min_known_volume_share": 0.5,
                "bar_count": 30, "bar_atr_periods": 14, "bar_atr_age_sec": 5.0,
                "bar_trend_down": 1.0, "bar_pattern_confirmed": 1.0,
                "bar_pattern_direction_code": -1.0,
                "bar_pattern_name": "M1_RANGE_BREAKOUT_SELL",
                "price_change_pct": -0.12, "price_vs_vwap_pct": -0.08,
                "entry_cost_to_atr_ratio": 0.3, "entry_cost_to_atr_limit": 0.5,
                "order_book_valid": 1.0, "queue_imbalance_5s": -0.3,
                "ofi_5s": -0.2, "spread_pct": 0.02,
                "trade_volume_5s": 120.0, "trade_history_coverage_sec": 60.0,
            },
            rag_context=rag, max_chars=2100,
        )
        self.assertIn("Advisory RAG context (never overrides hard checks)", prompt)
        self.assertIn("M1_RANGE_BREAKOUT_SELL", prompt)
        self.assertNotIn("SELL_M1_TREND_CONTINUATION", prompt)
        self.assertIn("trade_flow_ready=1", prompt)
        self.assertIn("bar_pattern_name=M1_RANGE_BREAKOUT_SELL", prompt)
        self.assertIn("entry_cost_to_atr_ratio=0.3", prompt)
        self.assertLessEqual(len(prompt), 2100)

    def test_prompt_keeps_candidate_m1_pattern_and_direction_state(self) -> None:
        prompt = AIEngine._build_live_prompt(
            ticker="SBER", price=100.0, volume=10, candidate_direction="SELL",
            metrics={
                "trade_data_mode": 1.0, "trade_data_ready": 1.0,
                "trade_metrics_age_sec": 0.2, "trade_flow_imbalance_30s": -0.4,
                "trade_flow_ready": 1.0, "trade_flow_known_trade_count_30s": 8,
                "trade_flow_known_volume_share_30s": 0.9,
                "trade_flow_min_known_trades_30s": 3,
                "trade_flow_min_known_volume_share": 0.5,
                "bar_count": 30, "bar_atr_periods": 14, "bar_atr_age_sec": 5.0,
                "bar_trend_down": 1.0, "bar_trend_up": 0.0,
                "bar_pattern_confirmed": 1.0, "bar_pattern_direction_code": -1.0,
                "bar_pattern_name": "M1_RANGE_BREAKOUT_SELL",
                "bar_breakout_down": 1.0, "bar_pullback_sell": 0.0,
                "bar_signal_gap_atr": 0.2, "price_change_pct": -0.12,
                "price_vs_vwap_pct": -0.08, "volume_spike": 3.0,
                "entry_cost_to_atr_ratio": 0.3, "entry_cost_to_atr_limit": 0.5,
                "entry_risk_reward_available": 1.0, "entry_net_reward_to_risk": 1.2,
                "order_book_valid": 1.0, "order_book_age_sec": 0.2,
                "queue_imbalance_5s": -0.3, "queue_imbalance_5s_available": 1.0,
                "queue_imbalance_5s_coverage_sec": 4.0, "ofi_5s": -0.2,
                "ofi_5s_available": 1.0, "spread_pct": 0.02,
            },
            rag_context="", max_chars=2100, include_rule_text=False,
        )
        self.assertIn("direction_evidence_state=", prompt)
        self.assertIn("bar_pattern_name=M1_RANGE_BREAKOUT_SELL", prompt)
        self.assertIn("bar_pattern_direction_code=-1", prompt)
        self.assertIn("bar_trend_down=1", prompt)

    def test_m1_evidence_uses_same_120_second_atr_freshness_limit_as_entry_guard(self) -> None:
        metrics = {
            "bar_count": 30,
            "bar_atr_periods": 14,
            "bar_atr_age_sec": 121.0,
            "bar_trend_up": 0.0,
            "bar_trend_down": 1.0,
        }
        with patch.dict("os.environ", {"PILUITUS_ATR_MAX_AGE_SEC": "120"}):
            self.assertEqual(AIEngine._m1_evidence_state(metrics, "SELL"), "UNAVAILABLE")

    def test_prompt_distinguishes_neutral_m1_from_opposite_m1(self) -> None:
        prompt = AIEngine._build_live_prompt(
            ticker="SBER", price=100.0, volume=10, candidate_direction="BUY",
            metrics={
                "bar_trend_up": 0.0, "bar_trend_down": 0.0,
                "bar_pattern_direction_code": 0.0, "trade_data_ready": 1.0,
                "trade_flow_imbalance_30s": 0.22, "trade_metrics_age_sec": 0.2,
            }, rag_context="", max_chars=2100, include_rule_text=False,
        )
        self.assertIn("bar_trend_up=0", prompt)
        self.assertIn("bar_trend_down=0", prompt)
        self.assertIn("HOLD_M1_CONTRADICTION only when m1_evidence_state=OPPOSITE", prompt)
        self.assertIn("ALIGNED/NEUTRAL/UNAVAILABLE need another reason", prompt)
        self.assertIn("trade_flow_imbalance_30s=0.22", prompt)

    def test_neutral_m1_cannot_support_contradiction_reason(self) -> None:
        metrics = {
            "bar_count": 30, "bar_atr_periods": 14, "bar_atr_age_sec": 5.0,
            "bar_trend_up": 0.0, "bar_trend_down": 0.0,
            "bar_pattern_confirmed": 0.0, "bar_pattern_direction_code": 0.0,
        }
        self.assertEqual(AIEngine._m1_evidence_state(metrics, "BUY"), "NEUTRAL")
        reason, status = AIEngine._validate_model_reason_code(
            "HOLD", "HOLD_M1_CONTRADICTION", "BUY", metrics
        )
        self.assertEqual(reason, "HOLD_INSUFFICIENT_SUPPORT")
        self.assertEqual(status, "RECLASSIFIED")

    def test_false_m1_contradiction_is_reclassified_to_measured_wide_spread(self) -> None:
        metrics = {
            "bar_count": 30, "bar_atr_periods": 14, "bar_atr_age_sec": 5.0,
            "bar_trend_up": 1.0, "bar_trend_down": 0.0,
            "bar_pattern_confirmed": 0.0, "bar_pattern_direction_code": 0.0,
            "trade_data_ready": 1.0, "trade_metrics_age_sec": 0.5,
            "price_change_pct": 0.12, "price_vs_vwap_pct": 0.08,
            "bid": 100.0, "ask": 100.6,
            "bid_quote_age_sec": 0.3, "ask_quote_age_sec": 0.3,
            "bid_ask_available": 1.0, "spread_available": 1.0,
            "spread_pct": 0.6, "bar_atr_pct": 0.2,
            "volume_spike": 2.0,
        }
        self.assertEqual(AIEngine._m1_evidence_state(metrics, "BUY"), "ALIGNED")
        reason, status = AIEngine._validate_model_reason_code(
            "HOLD", "HOLD_M1_CONTRADICTION", "BUY", metrics
        )
        self.assertEqual(reason, "HOLD_WIDE_SPREAD")
        self.assertEqual(status, "RECLASSIFIED")

    def test_fresh_opposite_closed_m1_pattern_is_a_contradiction(self) -> None:
        metrics = {
            "bar_count": 6, "bar_atr_periods": 5, "bar_atr_age_sec": 2.0,
            "bar_pattern_confirmed": 1.0, "bar_pattern_direction_code": -1.0,
        }
        self.assertEqual(AIEngine._m1_evidence_state(metrics, "BUY"), "OPPOSITE")

    def test_fresh_opposite_m1_is_the_only_m1_contradiction(self) -> None:
        metrics = {
            "bar_count": 30, "bar_atr_periods": 14, "bar_atr_age_sec": 5.0,
            "bar_trend_up": 0.0, "bar_trend_down": 1.0,
            "bar_pattern_confirmed": 0.0, "bar_pattern_direction_code": 0.0,
        }
        self.assertEqual(AIEngine._m1_evidence_state(metrics, "BUY"), "OPPOSITE")
        reason, status = AIEngine._validate_model_reason_code(
            "HOLD", "HOLD_M1_CONTRADICTION", "BUY", metrics
        )
        self.assertEqual(reason, "HOLD_M1_CONTRADICTION")
        self.assertEqual(status, "CONSISTENT")

    def test_m1_without_warmup_or_freshness_is_unavailable_not_opposite(self) -> None:
        metrics = {
            "bar_count": 8, "bar_atr_periods": 5, "bar_atr_age_sec": 5.0,
            "bar_trend_up": 0.0, "bar_trend_down": 1.0,
        }
        self.assertEqual(AIEngine._m1_evidence_state(metrics, "BUY"), "UNAVAILABLE")
        reason, _ = AIEngine._validate_model_reason_code(
            "HOLD", "HOLD_M1_CONTRADICTION", "BUY", metrics
        )
        self.assertEqual(reason, "HOLD_INSUFFICIENT_SUPPORT")

    def test_weak_direction_reason_is_rejected_when_fresh_momentum_and_vwap_align(self) -> None:
        metrics = {
            "trade_data_ready": 1.0, "trade_metrics_age_sec": 0.5,
            "price_change_pct": 0.12, "price_vs_vwap_pct": 0.08,
        }
        reason, status = AIEngine._validate_model_reason_code(
            "HOLD", "HOLD_WEAK_DIRECTION", "BUY", metrics
        )
        self.assertEqual(reason, "HOLD_INSUFFICIENT_SUPPORT")
        self.assertEqual(status, "RECLASSIFIED")

    def test_neutral_vwap_does_not_support_weak_direction_hold_reason(self) -> None:
        metrics = {
            "trade_data_ready": 1.0, "trade_metrics_age_sec": 0.5,
            "price_change_pct": 0.12, "price_vs_vwap_pct": 0.01,
        }
        reason, status = AIEngine._validate_model_reason_code(
            "HOLD", "HOLD_WEAK_DIRECTION", "BUY", metrics
        )
        self.assertEqual(reason, "HOLD_INSUFFICIENT_SUPPORT")
        self.assertEqual(status, "RECLASSIFIED")

    def test_wide_spread_reason_requires_absolute_or_atr_relative_evidence(self) -> None:
        narrow = {"spread_pct": 0.10, "spread_available": 1.0, "bar_atr_pct": 0.40}
        reason, status = AIEngine._validate_model_reason_code(
            "HOLD", "HOLD_WIDE_SPREAD", "BUY", narrow
        )
        self.assertEqual(reason, "HOLD_INSUFFICIENT_SUPPORT")
        self.assertEqual(status, "RECLASSIFIED")
        wide = {"spread_pct": 0.10, "spread_available": 1.0, "bar_atr_pct": 0.10}
        reason, status = AIEngine._validate_model_reason_code(
            "HOLD", "HOLD_WIDE_SPREAD", "BUY", wide
        )
        self.assertEqual(reason, "HOLD_WIDE_SPREAD")
        self.assertEqual(status, "CONSISTENT")

    def test_fresh_bbo_and_sufficient_volume_invalidate_stale_or_weak_reasons(self) -> None:
        metrics = {
            "volume_spike": 2.0, "spread_available": 1.0, "bid_ask_available": 1.0,
            "bid": 100.0, "ask": 100.1, "bid_quote_age_sec": 0.2,
            "ask_quote_age_sec": 0.3, "bbo_max_age_sec": 2.0,
        }
        reason, _ = AIEngine._validate_model_reason_code(
            "HOLD", "HOLD_WEAK_VOLUME", "BUY", metrics
        )
        self.assertEqual(reason, "HOLD_INSUFFICIENT_SUPPORT")
        reason, _ = AIEngine._validate_model_reason_code(
            "HOLD", "HOLD_STALE_BBO", "BUY", metrics
        )
        self.assertEqual(reason, "HOLD_INSUFFICIENT_SUPPORT")

    def test_missing_hold_reason_is_inferred_from_measured_sell_evidence(self) -> None:
        metrics = {
            "trade_data_ready": 1.0, "trade_metrics_age_sec": 0.4,
            "price_change_pct": -0.12, "price_vs_vwap_pct": -0.01,
            "volume_spike": 2.0, "spread_pct": 0.08,
            "spread_available": 1.0, "bid_ask_available": 1.0,
            "bid": 99.9, "ask": 100.0,
            "bid_quote_age_sec": 0.2, "ask_quote_age_sec": 0.3,
            "bar_count": 8, "bar_atr_periods": 5, "bar_atr_age_sec": 2.0,
            "bar_pattern_confirmed": 0.0, "bar_pattern_direction_code": 0.0,
        }
        reason, status = AIEngine._validate_model_reason_code(
            "HOLD", "NOT_PROVIDED", "SELL", metrics
        )
        self.assertEqual(reason, "HOLD_INSUFFICIENT_SUPPORT")
        self.assertEqual(status, "INFERRED")

    def test_missing_hold_reason_identifies_opposing_sell_momentum(self) -> None:
        metrics = {
            "trade_data_ready": 1.0, "trade_metrics_age_sec": 0.4,
            "price_change_pct": 0.12, "price_vs_vwap_pct": 0.01,
        }
        reason = AIEngine._infer_hold_reason_code("SELL", metrics)
        self.assertEqual(reason, "HOLD_WEAK_DIRECTION")

    def test_missing_hold_reason_identifies_stale_bbo(self) -> None:
        metrics = {
            "trade_data_ready": 1.0, "trade_metrics_age_sec": 0.4,
            "price_change_pct": 0.12, "price_vs_vwap_pct": 0.01,
            "volume_spike": 2.0, "spread_pct": 0.08,
            "spread_available": 1.0, "bid_ask_available": 1.0,
            "bid": 99.9, "ask": 100.0,
            "bid_quote_age_sec": 3.0, "ask_quote_age_sec": 0.3,
        }
        self.assertEqual(
            AIEngine._infer_hold_reason_code("BUY", metrics),
            "HOLD_STALE_BBO",
        )

    def test_approved_verdict_has_approved_reason_code(self) -> None:
        reason, status = AIEngine._validate_model_reason_code(
            "APPROVE", "HOLD_WIDE_SPREAD", "BUY", {"spread_pct": 0.1}
        )
        self.assertEqual(reason, "APPROVED")
        self.assertEqual(status, "RECLASSIFIED")

    def test_prompt_includes_derived_spread_to_atr_ratio_and_m1_state(self) -> None:
        prompt = AIEngine._build_live_prompt(
            "SBER", 100.0, 10.0, "BUY",
            {
                "spread_pct": 0.04, "spread_available": 1.0, "bar_atr_pct": 0.08,
                "bar_count": 30, "bar_atr_periods": 14, "bar_atr_age_sec": 5.0,
                "bar_trend_up": 0.0, "bar_trend_down": 0.0,
            },
            "", include_rule_text=False,
        )
        self.assertIn("spread_to_atr_ratio=0.5", prompt)
        self.assertIn("m1_evidence_state=NEUTRAL", prompt)
        self.assertIn("spread/ATR<=0.50", prompt)

    def test_missing_candidate_requires_hold(self) -> None:
        prompt = self._prompt("NONE")
        self.assertIn("candidate=NONE => HOLD", prompt)
        self.assertIn("No local direction: MUST HOLD.", prompt)
        self.assertLessEqual(len(prompt), 2100)

    def test_missing_final_decision_is_flagged_as_contract_violation(self) -> None:
        result = object.__new__(AIEngine)._cpu_intensive_processing({
            "choices": [{
                "message": {"content": '{"candidate":"BUY","confidence_score":0.91}'},
                "finish_reason": "stop",
            }]
        })

        self.assertEqual(result["final_decision"], "HOLD")
        self.assertEqual(result["model_decision"], "HOLD")
        self.assertEqual(result["model_raw_decision"], "INVALID_RESPONSE")
        self.assertTrue(result["model_contract_violation"])
        self.assertEqual(result["contract_error_type"], "schema")
        self.assertFalse(result["confidence_valid"])

    def test_legacy_decision_key_and_echoed_market_fields_are_sanitized(self) -> None:
        result = object.__new__(AIEngine)._cpu_intensive_processing({
            "choices": [{
                "message": {"content": (
                    '{"required_final_decision":"APPROVE","confidence_score":0.95,'
                    '"reason_code":"BUY","candidate":"BUY","ticker":"NVTK",'
                    '"price":"1010","metrics":{"trade_data_ready":1},"status":"READY"}'
                )},
                "finish_reason": "stop",
            }]
        })

        self.assertEqual(result["final_decision"], "APPROVE")
        self.assertEqual(result["model_decision"], "APPROVE")
        self.assertFalse(result["model_contract_violation"])
        self.assertTrue(result["confidence_valid"])
        self.assertTrue(result["decision_key_alias_used"])
        self.assertIn("candidate", result["ignored_model_keys"])
        self.assertIn("metrics", result["ignored_model_keys"])
        self.assertEqual(result["model_reason_code"], "NOT_PROVIDED")

    def test_conflicting_decision_aliases_fail_closed(self) -> None:
        result = object.__new__(AIEngine)._cpu_intensive_processing({
            "choices": [{
                "message": {"content": (
                    '{"final_decision":"APPROVE","required_final_decision":"HOLD",'
                    '"confidence_score":0.9}'
                )},
                "finish_reason": "stop",
            }]
        })

        self.assertEqual(result["final_decision"], "HOLD")
        self.assertTrue(result["model_contract_violation"])
        self.assertEqual(result["contract_error_type"], "schema")

    def test_model_cannot_use_candidate_side_as_the_decision_alias(self) -> None:
        result = object.__new__(AIEngine)._cpu_intensive_processing({
            "choices": [{
                "message": {"content": (
                    '{"required_final_decision":"BUY","confidence_score":0.99,'
                    '"candidate":"BUY","reason_code":"APPROVED"}'
                )},
                "finish_reason": "stop",
            }]
        })

        self.assertEqual(result["final_decision"], "HOLD")
        self.assertTrue(result["model_contract_violation"])
        self.assertEqual(result["contract_error_type"], "invalid_decision")

    def test_truncated_json_is_flagged_as_contract_violation(self) -> None:
        result = object.__new__(AIEngine)._cpu_intensive_processing({
            "choices": [{
                "message": {"content": '{"final_decision":"APPROVE"'},
                "finish_reason": "length",
            }]
        })

        self.assertEqual(result["final_decision"], "HOLD")
        self.assertTrue(result["model_contract_violation"])
        self.assertEqual(result["finish_reason"], "length")

    def test_approval_without_valid_confidence_is_contract_violation(self) -> None:
        engine = object.__new__(AIEngine)
        result = engine._cpu_intensive_processing({
            "choices": [{
                "message": {"content": '{"final_decision":"APPROVE","confidence_score":"unknown"}'},
                "finish_reason": "stop",
            }]
        })

        self.assertEqual(result["final_decision"], "HOLD")
        self.assertEqual(result["model_raw_decision"], "INVALID_RESPONSE")
        self.assertTrue(result["model_contract_violation"])
        self.assertFalse(result["confidence_valid"])

    def test_numeric_confidence_above_one_is_rejected_not_percent_normalized(self) -> None:
        result = object.__new__(AIEngine)._cpu_intensive_processing({
            "choices": [{
                "message": {"content": (
                    '{"final_decision":"APPROVE","confidence_score":89}'
                )},
                "finish_reason": "stop",
            }]
        })
        self.assertEqual(result["final_decision"], "HOLD")
        self.assertTrue(result["model_contract_violation"])
        self.assertEqual(result["contract_error_type"], "invalid_confidence")

    def test_compact_opinion_works_without_constructor_initialization(self) -> None:
        engine = object.__new__(AIEngine)
        self.assertEqual(
            engine._compact_opinion("Импульс недостаточен."),
            "Импульс недостаточен.",
        )

    def test_live_prompt_lists_exact_reason_code_values_without_brace_shorthand(self) -> None:
        prompt = AIEngine._build_live_prompt(
            "SBER", 100.0, 10.0, "BUY", {}, "", include_rule_text=False
        )
        self.assertIn("HOLD_WEAK_DIRECTION", prompt)
        self.assertIn("HOLD_M1_CONTRADICTION", prompt)
        self.assertIn("HOLD_M1_CONTRADICTION only when m1_evidence_state=OPPOSITE", prompt)
        self.assertIn("HOLD_UNCLEAR", prompt)
        self.assertNotIn("HOLD_{", prompt)

    def test_valid_hold_is_not_a_contract_violation(self) -> None:
        result = object.__new__(AIEngine)._cpu_intensive_processing({
            "choices": [{
                "message": {"content": '{"final_decision":"HOLD","confidence_score":0.8}'},
                "finish_reason": "stop",
            }]
        })

        self.assertEqual(result["final_decision"], "HOLD")
        self.assertFalse(result["model_contract_violation"])
        self.assertTrue(result["confidence_valid"])
        self.assertEqual(result["model_reason_code"], "NOT_PROVIDED")

    def test_reason_code_is_preserved_for_valid_enum_value(self) -> None:
        result = object.__new__(AIEngine)._cpu_intensive_processing({
            "choices": [{
                "message": {"content": (
                    '{"final_decision":"HOLD","confidence_score":0.42,'
                    '"reason_code":"HOLD_M1_CONTRADICTION"}'
                )},
                "finish_reason": "stop",
            }]
        })
        self.assertFalse(result["model_contract_violation"])
        self.assertEqual(result["model_reason_code"], "HOLD_M1_CONTRADICTION")

    def test_unknown_reason_code_does_not_break_legacy_decision_contract(self) -> None:
        result = object.__new__(AIEngine)._cpu_intensive_processing({
            "choices": [{
                "message": {"content": (
                    '{"final_decision":"APPROVE","confidence_score":0.9,'
                    '"reason_code":"MODEL_MOOD"}'
                )},
                "finish_reason": "stop",
            }]
        })
        self.assertFalse(result["model_contract_violation"])
        self.assertEqual(result["model_reason_code"], "NOT_PROVIDED")

    def test_prompt_includes_absolute_trade_volume_flow_and_realized_volatility(self) -> None:
        prompt = AIEngine._build_live_prompt(
            ticker="SBER",
            price=100.0,
            volume=500,
            candidate_direction="BUY",
            metrics={
                "trade_data_ready": 1.0,
                "trade_volume_5s": 120.0,
                "trade_volume_baseline_5s": 20.0,
                "trade_count_60s": 32,
                "trade_flow_imbalance_30s": 0.45,
                "trade_buy_volume_30s": 80.0,
                "trade_sell_volume_30s": 20.0,
                "trade_price_change_30s_pct": 0.12,
                "trade_realized_volatility_60s_pct": 0.03,
                "trade_history_coverage_sec": 60.0,
            },
            rag_context="",
            max_chars=2100,
            include_rule_text=False,
        )
        for field in (
            "trade_volume_5s=120",
            "trade_volume_baseline_5s=20",
            "trade_count_60s=32",
            "trade_flow_imbalance_30s=0.45",
            "trade_price_change_30s_pct=0.12",
            "trade_realized_volatility_60s_pct=0.03",
            "trade_history_coverage_sec=60",
        ):
            self.assertIn(field, prompt)
        self.assertIn("provider volume units", prompt)

    def test_contract_retry_retains_live_trade_flow_metrics(self) -> None:
        prompt = AIEngine._build_contract_retry_prompt(
            ticker="SBER",
            price=100.0,
            volume=500,
            candidate_direction="BUY",
            metrics={
                "trade_data_ready": 1.0,
                "trade_volume_5s": 120.0,
                "trade_volume_baseline_5s": 20.0,
                "trade_count_60s": 32,
                "trade_flow_imbalance_30s": 0.45,
                "trade_price_change_30s_pct": 0.12,
                "trade_realized_volatility_60s_pct": 0.03,
                "trade_history_coverage_sec": 60.0,
            },
        )
        self.assertIn("trade_flow_imbalance_30s=0.45", prompt)
        self.assertIn("trade_volume_5s=120", prompt)
        self.assertIn("trade_history_coverage_sec=60", prompt)

    def test_legacy_hold_reason_code_is_normalized_without_warning(self) -> None:
        with self.assertNoLogs("Piluitus.AIEngine", level="WARNING"):
            result = object.__new__(AIEngine)._cpu_intensive_processing({
                "choices": [{
                    "message": {"content": (
                        '{"final_decision":"HOLD","confidence_score":0.8,'
                        '"reason_code":"HOLD_{WEAK_DIRECTION}"}'
                    )},
                    "finish_reason": "stop",
                }]
            })
        self.assertEqual(result["model_reason_code"], "HOLD_WEAK_DIRECTION")
        self.assertFalse(result["model_contract_violation"])

    def test_neutral_m1_legacy_reason_code_maps_to_insufficient_support(self) -> None:
        with self.assertNoLogs("Piluitus.AIEngine", level="WARNING"):
            result = object.__new__(AIEngine)._cpu_intensive_processing({
                "choices": [{
                    "message": {"content": (
                        '{"final_decision":"HOLD","confidence_score":0.8,'
                        '"reason_code":"HOLD_{M1_NEUTRAL/UNAVAILABLE}"}'
                    )},
                    "finish_reason": "stop",
                }]
            })
        self.assertEqual(result["model_reason_code"], "HOLD_INSUFFICIENT_SUPPORT")

    def test_missing_optional_reason_code_does_not_emit_warning(self) -> None:
        with self.assertNoLogs("Piluitus.AIEngine", level="WARNING"):
            result = object.__new__(AIEngine)._cpu_intensive_processing({
                "choices": [{
                    "message": {"content": (
                        '{"final_decision":"HOLD","confidence_score":0.8}'
                    )},
                    "finish_reason": "stop",
                }]
            })
        self.assertEqual(result["model_reason_code"], "NOT_PROVIDED")
        self.assertFalse(result["model_contract_violation"])

    def test_extra_candidate_key_is_ignored_when_decision_is_valid(self) -> None:
        result = object.__new__(AIEngine)._cpu_intensive_processing({
            "choices": [{
                "message": {"content": (
                    '{"final_decision":"APPROVE","confidence_score":0.9,'
                    '"candidate":"BUY"}'
                )},
                "finish_reason": "stop",
            }]
        })
        self.assertEqual(result["final_decision"], "APPROVE")
        self.assertFalse(result["model_contract_violation"])
        self.assertTrue(result["confidence_valid"])
        self.assertIn("candidate", result["ignored_model_keys"])

    def test_json_extractor_prefers_object_with_final_decision(self) -> None:
        parsed = AIEngine._extract_json_object(
            '{"candidate":"BUY","ticker":"SBER"} '
            '{"final_decision":"HOLD","confidence_score":0.8}'
        )
        self.assertEqual(parsed.get("final_decision"), "HOLD")

    def test_nested_payload_cannot_hide_extra_top_level_fields(self) -> None:
        parsed = AIEngine._extract_json_object(
            '{"payload":{"final_decision":"HOLD","confidence_score":0.8},'
            '"unexpected":true}'
        )
        result = object.__new__(AIEngine)._cpu_intensive_processing({
            "choices": [{
                "message": {"content": (
                    '{"payload":{"final_decision":"HOLD","confidence_score":0.8},'
                    '"unexpected":true}'
                )},
                "finish_reason": "stop",
            }]
        })
        self.assertNotIn("final_decision", parsed)
        self.assertTrue(result["model_contract_violation"])
        self.assertEqual(result["contract_error_type"], "schema")

    def test_directional_rag_rule_is_included_as_advisory_for_matching_candidate_only(self) -> None:
        prompt = AIEngine._build_live_prompt(
            ticker="WUSH",
            price=38.0,
            volume=100,
            candidate_direction="BUY",
            metrics={},
            rag_context=(
                "[RISK / RISK_PER_TRADE]: Risk <=0.5% per trade.\n"
                "[BUY / BUY_IMPULSE]: Require a 70% Ask size drop before any entry.\n"
                "[SELL / SELL_IMPULSE]: Require negative price momentum."
            ),
            max_chars=2100,
            include_rule_text=True,
        )
        self.assertIn("RISK_PER_TRADE", prompt)
        self.assertIn("70% Ask size drop", prompt)
        self.assertNotIn("SELL_IMPULSE", prompt)
        self.assertIn("Advisory RAG context (never overrides hard checks)", prompt)
        self.assertIn("Ask depletion is supporting", prompt)

    def test_retry_prompt_is_short_and_requires_only_approval_contract(self) -> None:
        prompt = AIEngine._build_contract_retry_prompt(
            "SBER", 100.0, 500, "BUY",
            {"price_change_pct": 0.2, "price_vs_vwap_pct": 0.1, "volume_spike": 2.0},
        )
        self.assertIn("final_decision (APPROVE or HOLD)", prompt)
        self.assertIn("confidence_score (number 0..1)", prompt)
        self.assertIn("optional reason_code", prompt)
        self.assertIn("Never select, change, invert, or output BUY/SELL", prompt)
        self.assertNotIn("Advisory RAG context", prompt)
        self.assertNotIn("RISK_PER_TRADE", prompt)

    def test_retry_prompt_uses_the_same_m1_alternative_as_primary_prompt(self) -> None:
        prompt = AIEngine._build_contract_retry_prompt(
            "SBER",
            100.0,
            500,
            "SELL",
            {
                "price_change_pct": 0.2,
                "price_vs_vwap_pct": -0.1,
                "volume_spike": 2.0,
                "bar_pattern_confirmed": 1,
                "bar_pattern_direction_code": -1,
            },
        )
        self.assertIn("SELL requires negative 15s trade momentum beyond", prompt)
        self.assertIn("VWAP inside +/-0.030% is NEUTRAL, not a veto", prompt)
        self.assertIn("A fresh bearish M1 pattern may support SELL if VWAP is not materially opposite", prompt)
        self.assertNotIn("price remains on the correct side of VWAP", prompt)
        self.assertNotIn("SELL needs negative price_change_pct and price_vs_vwap_pct", prompt)

    def test_local_opinions_are_built_from_structured_result_and_metrics(self) -> None:
        tactic, critic = AIEngine._build_local_opinions(
            "APPROVE",
            "BUY",
            {
                "price_change_pct": 0.12,
                "price_vs_vwap_pct": 0.08,
                "volume_spike": 2.5,
                "spread_pct": 0.1,
            },
        )
        self.assertIn("одобрила локальный кандидат BUY", tactic)
        self.assertIn("изменение цены +0.120%", critic)
        self.assertIn("всплеск размера сделки 2.500x", critic)
        self.assertIn("ATR и портфельный риск проверяются кодом", critic)

    def test_contract_survives_metric_overflow_at_compact_limit(self) -> None:
        metrics = {
            key: "x" * 200
            for key in (
                "price_change_pct",
                "price_vs_vwap_pct",
                "volume_spike",
                "spread_pct",
                "bid_ask_available",
                "spread_available",
                "bar_pattern_confirmed",
                "bar_pattern_direction_code",
                "bar_breakout_up",
                "bar_pullback_buy",
                "bar_trend_up",
                "ask_size_drop_pct",
                "top_ask_history_samples",
                "ask_size_drop_age_sec",
                "bar_pattern_name",
                "bar_signal_gap_atr",
            )
        }
        prompt = AIEngine._build_live_prompt(
            ticker="WUSH",
            price=38.0,
            volume=100,
            candidate_direction="NONE",
            metrics=metrics,
            rag_context="",
            max_chars=2100,
            include_rule_text=False,
        )
        self.assertIn("candidate=NONE => HOLD", prompt)
        self.assertIn("No local direction: MUST HOLD.", prompt)
        self.assertLessEqual(len(prompt), 2100)


    def test_approval_economics_gate_requires_complete_cost_and_net_rr(self) -> None:
        good = {
            "entry_cost_to_atr_ratio": 0.40, "entry_cost_to_atr_limit": 0.50,
            "entry_cost_model_status": "CONFIGURED", "entry_risk_reward_available": 1,
            "entry_net_reward_to_risk": 1.25, "entry_min_net_reward_to_risk": 1.0,
        }
        self.assertTrue(AIEngine._approval_economics_gate("BUY", good)[0])
        expensive = {**good, "entry_cost_to_atr_ratio": 0.51}
        self.assertEqual(AIEngine._approval_economics_gate("BUY", expensive)[1], "HOLD_ENTRY_COST")
        missing = {**good, "entry_cost_model_status": "INCOMPLETE"}
        self.assertEqual(AIEngine._approval_economics_gate("BUY", missing)[1], "HOLD_ENTRY_COST")
        weak_rr = {**good, "entry_net_reward_to_risk": 0.99}
        self.assertEqual(AIEngine._approval_economics_gate("BUY", weak_rr)[1], "HOLD_RISK_REWARD")
        self.assertEqual(AIEngine._approval_economics_gate("NONE", good)[1], "NO_LOCAL_CANDIDATE")

    def test_structured_vllm_capture_redacts_think_and_keeps_correlation(self) -> None:
        raw = {
            "id": "resp-1", "model": "local-model", "created": 123,
            "usage": {"prompt_tokens": 10, "completion_tokens": 5},
            "choices": [{"finish_reason": "stop", "message": {
                "content": '<think>private reasoning</think>{"final_decision":"HOLD","confidence_score":0.0}'
            }}],
        }
        capture = AIEngine._structured_response_capture(
            raw, candidate_id="candidate-1", ticker="SBER", request_id="request-1", stage="PRIMARY"
        )
        self.assertEqual(capture["candidate_id"], "candidate-1")
        self.assertEqual(capture["request_id"], "request-1")
        self.assertNotIn("private reasoning", capture["content"])
        self.assertIn("[REDACTED_REASONING]", capture["content"])
        self.assertEqual(capture["usage"]["completion_tokens"], 5)

class AIEngineContractRetryTests(unittest.IsolatedAsyncioTestCase):
    @staticmethod
    def _response(content: str) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"content": content}, "finish_reason": "stop"}],
                "usage": {"completion_tokens": 48},
            },
            request=httpx.Request("POST", "http://localhost/v1/chat/completions"),
        )

    async def test_failed_retry_preserves_specific_error_type_without_model_opinion(self) -> None:
        engine = object.__new__(AIEngine)
        engine.api_path = "/v1/chat/completions"
        engine.model_name = "test-model"
        engine.client = SimpleNamespace(post=AsyncMock(side_effect=[
            self._response(
                '{"final_decision":"APPROVE"}'
            ),
            self._response(
                '{"final_decision":"APPROVE","confidence_score":1.2}'
            ),
        ]))
        result = await engine.analyze_market_anomaly({
            "ticker": "SBER",
            "price": 100.0,
            "volume": 500,
            "candidate_direction": "BUY",
            "metrics": {
                "price_change_pct": 0.2,
                "price_vs_vwap_pct": 0.1,
                "volume_spike": 2.0,
                "spread_pct": 0.1,
                "spread_available": 1.0,
                "bid_ask_available": 1.0,
            },
        })
        self.assertEqual(result["final_decision"], "HOLD")
        self.assertTrue(result["model_contract_violation"])
        self.assertEqual(result["contract_error_type"], "invalid_confidence")
        self.assertEqual(result["first_contract_error_type"], "schema")
        self.assertTrue(result["contract_retry_failed"])
        self.assertIn("Повторная проверка не восстановила", result["critic_opinion"])
        self.assertNotIn("unexpected", result["critic_opinion"])

    async def test_malformed_first_response_is_retried_and_recovered(self) -> None:
        engine = object.__new__(AIEngine)
        engine.api_path = "/v1/chat/completions"
        engine.model_name = "test-model"
        engine.client = SimpleNamespace(post=AsyncMock(side_effect=[
            self._response('{"candidate":"BUY","ticker":"SBER","price":"100"}'),
            self._response(
                '{"final_decision":"HOLD","confidence_score":0.8}'
            ),
        ]))
        result = await engine.analyze_market_anomaly({
            "ticker": "SBER",
            "price": 100.0,
            "volume": 500,
            "candidate_direction": "BUY",
            "metrics": {
                "price_change_pct": 0.2,
                "price_vs_vwap_pct": 0.1,
                "volume_spike": 2.0,
                "spread_pct": 0.1,
                "spread_available": 1.0,
                "bid_ask_available": 1.0,
            },
        })
        self.assertEqual(engine.client.post.await_count, 2)
        self.assertEqual(result["model_decision"], "HOLD")
        self.assertFalse(result["model_contract_violation"])
        self.assertTrue(result["contract_retry_attempted"])
        self.assertTrue(result["contract_retry_recovered"])
        self.assertFalse(result["contract_retry_failed"])

    
    def test_model_response_format_is_strict_and_direction_is_not_a_model_field(self) -> None:
        response_format = AIEngine._structured_output_response_format()
        self.assertEqual(response_format["type"], "json_schema")
        schema = response_format["json_schema"]["schema"]
        self.assertEqual(
            schema["properties"]["final_decision"]["enum"], ["APPROVE", "HOLD"]
        )
        reason_codes = schema["properties"]["reason_code"]["enum"]
        self.assertIn("APPROVED", reason_codes)
        self.assertIn("HOLD_UNCLEAR", reason_codes)
        self.assertNotIn("BUY", reason_codes)
        self.assertNotIn("SELL", reason_codes)
        self.assertEqual(
            schema["required"],
            ["final_decision", "confidence_score", "reason_code"],
        )
        self.assertFalse(schema["additionalProperties"])
        self.assertNotIn("candidate", schema["properties"])
        self.assertNotIn("side", schema["properties"])

    def test_response_format_compatibility_fallback_is_bounded(self) -> None:
        original = {
            "response_format": AIEngine._structured_output_response_format(),
            "max_tokens": 768,
        }
        json_mode, mode = AIEngine._next_response_format_fallback(original)
        self.assertEqual(mode, "JSON_OBJECT")
        self.assertEqual(json_mode["response_format"], {"type": "json_object"})
        prompt_only, mode = AIEngine._next_response_format_fallback(json_mode)
        self.assertEqual(mode, "PROMPT_ONLY")
        self.assertNotIn("response_format", prompt_only)
        self.assertEqual(
            AIEngine._next_response_format_fallback(prompt_only),
            (None, "UNAVAILABLE"),
        )



    def test_sell_prompt_exposes_candidate_normalized_signed_metrics(self) -> None:
        prepared = AIEngine._prepare_prompt_metrics(
            {
                "price_change_pct": -0.12,
                "price_vs_vwap_pct": -0.06,
                "trade_flow_imbalance_30s": -0.45,
                "queue_imbalance_5s": -0.25,
                "ofi_5s": -0.08,
                "entry_risk_reward_available": None,
            },
            "SELL",
        )
        self.assertEqual(prepared["candidate_signed_momentum_pct"], 0.12)
        self.assertEqual(prepared["candidate_signed_vwap_pct"], 0.06)
        self.assertEqual(prepared["candidate_signed_trade_flow_imbalance_30s"], 0.45)
        self.assertEqual(prepared["candidate_signed_queue_imbalance_5s"], 0.25)
        self.assertEqual(prepared["candidate_signed_ofi_5s"], 0.08)
        self.assertEqual(prepared["entry_risk_reward_available"], 0.0)

    def test_prompt_explains_candidate_normalized_sign_convention(self) -> None:
        prompt = AIEngine._build_live_prompt(
            "SBER", 100.0, 10.0, "SELL",
            {
                "price_change_pct": -0.10,
                "price_vs_vwap_pct": -0.05,
                "trade_flow_imbalance_30s": -0.30,
            },
            "",
            include_rule_text=False,
        )
        self.assertIn("candidate_signed_momentum_pct=0.1", prompt)
        self.assertIn("Candidate-normalized signed metrics are authoritative", prompt)
        self.assertIn("positive supports this exact candidate", prompt)
        self.assertIn("candidate_signed_trade_flow_imbalance_30s", prompt)
        self.assertIn("only when m1_evidence_state=OPPOSITE", prompt)


    def test_hold_reason_prioritizes_measured_cost_over_generic_model_reason(self) -> None:
        reason = AIEngine._infer_hold_reason_code(
            "SELL",
            {
                "entry_cost_model_status": "CONFIGURED",
                "entry_cost_to_atr_ratio": 0.72,
                "entry_cost_to_atr_limit": 0.50,
                "entry_risk_reward_available": 1.0,
                "entry_net_reward_to_risk": 1.20,
                "entry_min_net_reward_to_risk": 1.0,
            },
        )
        self.assertEqual(reason, "HOLD_ENTRY_COST")

    def test_hold_reason_prioritizes_unavailable_or_insufficient_net_rr(self) -> None:
        reason = AIEngine._infer_hold_reason_code(
            "BUY",
            {
                "entry_cost_model_status": "CONFIGURED",
                "entry_cost_to_atr_ratio": 0.30,
                "entry_cost_to_atr_limit": 0.50,
                "entry_risk_reward_available": 0.0,
                "entry_net_reward_to_risk": None,
                "entry_min_net_reward_to_risk": 1.0,
            },
        )
        self.assertEqual(reason, "HOLD_RISK_REWARD")

if __name__ == "__main__":
    unittest.main()
