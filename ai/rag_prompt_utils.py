"""Small pure helpers for formatting curated RAG rules in the vLLM prompt."""
from __future__ import annotations

import re


def normalise_rag_context(value: object) -> str:
    """Remove decorative list prefixes while preserving one rule per line."""
    if isinstance(value, str):
        raw_lines = value.splitlines()
    elif isinstance(value, (list, tuple)):
        raw_lines = [str(item) for item in value if item is not None]
    else:
        raw_lines = [str(value)] if value is not None else []

    lines: list[str] = []
    for raw_line in raw_lines:
        line = str(raw_line).strip()
        line = re.sub(r"^[-*]\s*(?:Паттерн:\s*)?", "", line, flags=re.IGNORECASE).strip()
        if line:
            lines.append(line)
    return "\n".join(lines)


def select_prompt_rules(
    direction: str,
    rag_context: str,
    max_chars: int = 900,
    *,
    strategy_variant: str | None = None,
    m1_pattern: str | None = None,
) -> str:
    """Keep the always-on risk rule plus the candidate's BUY/SELL rule."""
    direction = str(direction or "NONE").strip().upper()
    prefixes = ["[RISK /"]
    if direction in {"BUY", "SELL"}:
        prefixes.append(f"[{direction} /")
    matched_lines = [
        line.strip()
        for line in str(rag_context or "").splitlines()
        if any(line.strip().startswith(prefix) for prefix in prefixes)
    ]

    # Use one M1 hypothesis per candidate. A range breakout must not be sent
    # alongside an EMA/trend-continuation rule (and vice versa): those rules
    # describe different entry setups and otherwise create contradictory advice.
    variant = str(strategy_variant or "").strip().upper()
    pattern = str(m1_pattern or "").strip().upper()
    expected_m1 = ""
    if "RANGE_BREAKOUT" in pattern or variant == "RANGE_BREAKOUT_PULLBACK":
        expected_m1 = "M1_RANGE_BREAKOUT"
    elif "EMA_PULLBACK" in pattern:
        expected_m1 = "M1_EMA_PULLBACK"
    elif variant == "TREND_CONTINUATION":
        expected_m1 = "M1_TREND_CONTINUATION"

    directional = [line for line in matched_lines if line.startswith(f"[{direction} /")]
    m1_rules = [line for line in directional if "_M1_" in line.upper()]
    other_rules = [line for line in directional if "_M1_" not in line.upper()]
    if expected_m1:
        m1_rules = [line for line in m1_rules if expected_m1 in line.upper()]
    # Keep one matching M1 rule only; conditions for any alternative pattern
    # are not interchangeable, even when both share the same direction.
    selected_m1 = m1_rules[:1]
    other_rules.sort(key=lambda line: (
        0 if "_TRADE_FLOW_" in line.upper() else
        1 if "_IMPULSE_" in line.upper() else 2
    ))
    directional = selected_m1 + other_rules

    # Preserve complete rule records. Keep mandatory risk first, then the
    # exact candidate-side M1 hypothesis and supporting flow rules.
    limit = max(0, int(max_chars))
    selected: list[str] = []
    risk = next((line for line in matched_lines if line.startswith("[RISK /")), None)
    if risk and len(risk) <= limit:
        selected.append(risk)
    remaining = limit - sum(len(item) for item in selected) - max(0, len(selected) - 1)
    for line in directional:
        extra = len(line) + (1 if selected else 0)
        if extra <= remaining:
            selected.append(line)
            remaining -= extra
    return " ".join(selected)
