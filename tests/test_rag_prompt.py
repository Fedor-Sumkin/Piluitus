from __future__ import annotations

import unittest

from rag_prompt_utils import normalise_rag_context, select_prompt_rules


class RagPromptTests(unittest.TestCase):
    def test_rag_list_is_normalized_without_decorative_prefix(self):
        context = normalise_rag_context(
            ["  - Паттерн: [RISK / RISK_PER_TRADE]: Risk rule", "  - Паттерн: [BUY / BUY_IMPULSE]: Buy rule"]
        )
        self.assertEqual(
            context,
            "[RISK / RISK_PER_TRADE]: Risk rule\n[BUY / BUY_IMPULSE]: Buy rule",
        )

    def test_prompt_rule_selection_keeps_risk_and_candidate_direction(self):
        context = normalise_rag_context(
            [
                "[RISK / RISK_PER_TRADE]: Risk <=0.5% per trade.",
                "[SELL / SELL_IMPULSE]: Sell rule.",
                "[BUY / BUY_IMPULSE]: Price up, above VWAP, ask size drop.",
            ]
        )
        prompt_rules = select_prompt_rules("BUY", context)
        self.assertIn("[RISK / RISK_PER_TRADE]", prompt_rules)
        self.assertIn("[BUY / BUY_IMPULSE]", prompt_rules)
        self.assertNotIn("[SELL / SELL_IMPULSE]", prompt_rules)

    def test_rule_text_is_bounded_without_removing_its_prefix(self):
        context = "[RISK / RISK_PER_TRADE]: " + ("very long risk condition " * 100)
        selected = select_prompt_rules("NONE", context, max_chars=80)
        self.assertLessEqual(len(selected), 80)
        self.assertEqual(selected, "")  # never pass a partial mandatory rule

    def test_rag_rules_are_never_cut_mid_sentence(self):
        risk = "[RISK / RISK_PER_TRADE]: max risk 0.5%; R:R >= 1:1."
        buy = "[BUY / BUY_TRADE_FLOW]: trade imbalance >= 0.15; VWAP aligned; spread <= 0.5%."
        selected = select_prompt_rules("BUY", risk + "\n" + buy, max_chars=900)
        self.assertIn(risk, selected)
        self.assertIn(buy, selected)
        self.assertNotIn("...", selected)

    def test_directional_m1_rule_has_priority_when_prompt_budget_is_tight(self):
        risk = "[RISK / RISK_PER_TRADE]: risk <=0.5%."
        flow = "[SELL / SELL_TRADE_FLOW_MOMENTUM]: signed flow <= -0.10."
        m1 = "[SELL / SELL_M1_TREND_CONTINUATION]: EMA9 < EMA21 and fresh bearish M1 close."
        selected = select_prompt_rules(
            "SELL", "\n".join((risk, flow, m1)),
            max_chars=len(risk) + len(m1) + 1,
        )
        self.assertIn(risk, selected)
        self.assertIn(m1, selected)
        self.assertNotIn(flow, selected)



    def test_range_breakout_variant_does_not_send_trend_continuation_rule(self):
        risk = "[RISK / RISK_PER_TRADE]: risk <=0.5%."
        breakout = "[SELL / M1_RANGE_BREAKOUT_SELL]: fresh bearish breakout close."
        trend = "[SELL / SELL_M1_TREND_CONTINUATION]: EMA9 < EMA21."
        flow = "[SELL / SELL_TRADE_FLOW_MOMENTUM]: signed flow <= -0.15."
        selected = select_prompt_rules(
            "SELL",
            "\\n".join((risk, breakout, trend, flow)),
            strategy_variant="RANGE_BREAKOUT_PULLBACK",
            m1_pattern="M1_RANGE_BREAKOUT_SELL",
        )
        self.assertIn(risk, selected)
        self.assertIn(breakout, selected)
        self.assertIn(flow, selected)
        self.assertNotIn(trend, selected)

    def test_trend_variant_does_not_send_range_breakout_rule(self):
        risk = "[RISK / RISK_PER_TRADE]: risk <=0.5%."
        breakout = "[SELL / M1_RANGE_BREAKOUT_SELL]: fresh bearish breakout close."
        trend = "[SELL / SELL_M1_TREND_CONTINUATION]: EMA9 < EMA21."
        selected = select_prompt_rules(
            "SELL",
            "\\n".join((risk, breakout, trend)),
            strategy_variant="TREND_CONTINUATION",
        )
        self.assertIn(trend, selected)
        self.assertNotIn(breakout, selected)

if __name__ == "__main__":
    unittest.main()
