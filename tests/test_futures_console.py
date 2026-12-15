from pathlib import Path


def _template() -> str:
    return (
        Path(__file__).resolve().parents[1]
        / "interface"
        / "templates"
        / "futures_console.html"
    ).read_text(encoding="utf-8")


def test_console_is_one_operator_screen_without_raw_json_panels():
    template = _template()
    assert "<h1>Рыночные данные</h1>" in template
    assert 'id="finamIndicator"' in template
    assert 'id="feedIndicator"' in template
    assert 'id="paperIndicator"' in template
    assert 'id="contractsTable"' in template
    assert "<pre" not in template
    assert "JSON.stringify" not in template
    assert "<summary>Техническая информация и файлы для анализа</summary>" in template


def test_console_uses_automatic_data_collection_without_manual_connection_controls():
    template = _template()
    assert "АВТОМАТИЧЕСКАЯ ИНИЦИАЛИЗАЦИЯ" in template
    assert 'id="startPaper"' in template
    assert 'id="stopPaper"' in template
    assert 'id="startSoak"' in template
    assert 'id="stopSoak"' in template
    assert "/api/v1/futures/connect" not in template
    assert "/api/v1/futures/contracts/refresh" not in template
    assert "/api/v1/futures/market-data/start" not in template
    assert "window.setInterval(refresh,5000)" in template


def test_console_keeps_paper_manual_and_disables_controls_until_readiness():
    template = _template()
    assert 'readiness.status === "READY_FOR_EXPLICIT_START"' in template
    assert "paper.execution_routed === false" in template
    assert "LOCAL_PAPER_SIMULATOR_ONLY" in template
    assert 'id="startPaper" disabled' in template


def test_console_exposes_soak_only_after_paper_and_two_ready_contracts():
    template = _template()
    assert "Number(readiness.ready_contract_count || 0) < 2" in template
    assert 'soak.status === "RUNNING"' in template
    assert "/api/v1/futures/paper/soak/start" in template
    assert "/api/v1/futures/paper/soak/stop" in template
