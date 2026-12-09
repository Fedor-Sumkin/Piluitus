from pathlib import Path


def test_futures_console_exposes_safe_volume_reconciliation_view():
    template = (
        Path(__file__).resolve().parents[1]
        / "interface"
        / "templates"
        / "futures_console.html"
    ).read_text(encoding="utf-8")

    assert 'id="volumeReport"' in template
    assert 'id="volumeSummary"' in template
    assert "/api/v1/futures/diagnostics/volume" in template
    assert "WAITING_FOR_BOTH_FEEDS" in template
    assert "INSUFFICIENT_OBSERVATIONS" in template
    assert "MANUAL_REVIEW_AVAILABLE" in template
    assert "UNVERIFIED" in template
    assert "Автовывод: запрещён" in template
    assert "textContent" in template
    assert "innerHTML" not in template
