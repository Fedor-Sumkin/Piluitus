"""Contract checks for the deterministic stock operations dashboard."""
from pathlib import Path


DASHBOARD = (
    Path(__file__).resolve().parents[1]
    / "interface"
    / "templates"
    / "index.html"
)


def test_dashboard_exposes_operational_strategy_market_and_risk_sections():
    source = DASHBOARD.read_text(encoding="utf-8")
    required_ids = {
        "strategy-evaluated",
        "strategy-eligible",
        "strategy-blocked",
        "strategy-risk-blocked",
        "market-feed-state",
        "market-bbo-state",
        "market-symbols-state",
        "market-queue-state",
        "risk-diagnostic-mode",
        "risk-loss-streak",
        "risk-drawdown-state",
        "risk-trading-allowed",
        "guardian-state",
        "active-positions-table",
        "closed-trades-table",
    }
    for element_id in required_ids:
        assert f'id="{element_id}"' in source


def test_dashboard_does_not_render_legacy_ai_verdict_feed():
    source = DASHBOARD.read_text(encoding="utf-8")
    forbidden_legacy_fragments = (
        "ВЕРДИКТЫ КОНСИЛИУМА",
        "verdicts-list",
        "appendVerdictUI",
        "updateVerdictExecutionUI",
        "КАНДИДАТ ИИ",
    )
    for fragment in forbidden_legacy_fragments:
        assert fragment not in source


def test_missing_numeric_telemetry_is_not_coerced_to_zero():
    source = DASHBOARD.read_text(encoding="utf-8")
    assert 'value !== null && value !== undefined && value !== "" && typeof value !== "boolean"' in source
    assert "Number.isFinite(Number(value)) ? Number(value) : null" in source
    assert 'risk.current_drawdown_pct) * 100' in source
    assert "100000.0" not in source
    assert 'typeof value !== "boolean"' in source
    assert ".verdict-item" not in source
    assert 'id="balance-margin" class="balance-value">—' in source
