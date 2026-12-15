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



def test_futures_console_polls_status_safely_and_tracks_freshness():
    template = (
        Path(__file__).resolve().parents[1]
        / "interface"
        / "templates"
        / "futures_console.html"
    ).read_text(encoding="utf-8")

    assert 'id="updatedAt"' in template
    assert "window.setInterval" in template
    assert "},3000)" in template
    assert "document.visibilityState==='visible'" in template
    assert "document.addEventListener('visibilitychange'" in template
    assert "refreshInFlight" in template
    assert "actionBusy.size" in template
    assert "actionBusy.has('startPaper')" in template
    assert "await refresh();" in template
    assert "Статус обновлён:" in template
    assert "Ошибка обновления:" in template


def test_futures_console_renders_per_contract_feed_freshness_and_subscription_state():
    template = (
        Path(__file__).resolve().parents[1]
        / "interface"
        / "templates"
        / "futures_console.html"
    ).read_text(encoding="utf-8")

    assert 'id="marketSummary"' in template
    assert 'id="marketContracts"' in template
    assert "d.symbol_health" in template
    assert "health.order_book" in template
    assert "health.trades" in template
    assert "readiness_reasons" in template
    assert "subscription_diagnostics" in template
    assert "missing_requests" in template
    assert "broker_acknowledged" in template
    assert "Object.keys(subs).length>0" in template
    assert "renderMarket(d.market_data||{})" in template
    assert "innerHTML" not in template


def test_futures_console_does_not_unconditionally_reenable_paper_controls():
    template = (
        Path(__file__).resolve().parents[1]
        / "interface"
        / "templates"
        / "futures_console.html"
    ).read_text(encoding="utf-8")

    assert "finally{b.disabled=false" not in template
    assert "p.readiness?.status!=='READY_FOR_EXPLICIT_START'" in template
    assert "p.readiness?.market_data_ready!==true" in template



def test_futures_console_exposes_explicit_paper_soak_controls():
    template = (
        Path(__file__).resolve().parents[1]
        / "interface"
        / "templates"
        / "futures_console.html"
    ).read_text(encoding="utf-8")

    assert 'id="startSoak"' in template
    assert 'id="stopSoak"' in template
    assert "/api/v1/futures/paper/soak/start" in template
    assert "/api/v1/futures/paper/soak/stop" in template
    assert "soak.status==='RUNNING'" in template
    assert "p.readiness?.ready_contract_count<2" in template
