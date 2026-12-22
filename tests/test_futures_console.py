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
    assert "JSON.stringify(buildDiagnosticSnapshot(latestStatusSnapshot),null,2)" in template
    assert "<summary>Техническая информация и файлы для анализа</summary>" in template


def test_console_uses_automatic_data_collection_without_manual_connection_controls():
    template = _template()
    assert "АВТОМАТИЧЕСКАЯ ИНИЦИАЛИЗАЦИЯ" in template
    assert 'id="paperAutoState"' in template
    assert 'id="stopPaper"' in template
    assert 'id="paperBalance"' in template
    assert 'id="openPositionsTable"' in template
    assert 'id="completedTradesTable"' in template
    assert 'id="startSoak"' in template
    assert 'id="stopSoak"' in template
    assert "/api/v1/futures/connect" not in template
    assert "/api/v1/futures/contracts/refresh" not in template
    assert "/api/v1/futures/market-data/start" not in template
    assert "window.setInterval(refresh,5000)" in template


def test_console_uses_automatic_paper_start_and_keeps_real_orders_disabled():
    template = _template()
    assert "autoStart.status" in template
    assert "COLLECTING_STRATEGY_HISTORY" in template
    assert "paper.execution_routed === false" in template
    assert "LOCAL_PAPER_SIMULATOR_ONLY" in template
    assert 'id="startPaper"' in template
    assert 'id="stopPaper"' in template
    assert "Возобновить входы / запустить PAPER" in template
    assert "/api/v1/futures/paper/start" in template
    assert "/api/v1/futures/paper/pause" in template
    assert "position_management_active" in template
    assert "positionManagementActive" in template


def test_console_offers_a_curated_git_log_upload_without_stopping_position_management():
    template = _template()
    assert 'id="pushLogs"' in template
    assert "/api/v1/futures/logs/push" in template
    assert "futures.log" in template
    assert "diagnostics.jsonl" in template
    assert "SQLite и состояние счёта исключены" in template
    assert "согласованный снимок" in template
    assert '$("pushLogs").disabled = actionsBusy.has("pushLogs");' in template


def test_console_uses_readable_byte_units_without_binary_prefixes():
    template = _template()
    assert 'const units = ["КБ","МБ","ГБ","ТБ"]' in template
    assert '"КиБ","МиБ","ГиБ"' not in template


def test_console_exposes_soak_only_after_paper_and_two_ready_contracts():
    template = _template()
    assert "Number(readiness.ready_contract_count || 0) < 2" in template
    assert 'soak.status === "RUNNING"' in template
    assert "/api/v1/futures/paper/soak/start" in template
    assert "/api/v1/futures/paper/soak/stop" in template



def test_console_explains_current_automation_step_and_system_errors():
    template = _template()
    assert 'id="automationStage"' in template
    assert 'id="automationMessage"' in template
    assert 'id="paperGateStatus"' in template
    assert 'id="systemIssues"' in template
    assert 'id="healthSummary"' in template
    assert "Фоновая автоматизация" in template
    assert "Нормализация данных и потока заявок (Order Flow)" in template
    assert "Целостность виртуального счёта" in template
    assert "Маршрутизация реальных заявок" in template
    assert "delivery_integrity" in template
    assert "task_state" in template
    assert "systemMessage" in template


def test_console_exposes_application_uptime_and_live_resource_metrics():
    template = _template()
    assert 'id="runtimePanel"' in template
    assert 'id="agentSessionDuration"' in template
    assert 'id="agentCpuUsage"' in template
    assert 'id="agentMemoryUsage"' in template
    assert 'id="hostCpuUsage"' in template
    assert 'id="hostMemoryAvailable"' in template
    assert 'id="hostDiskFree"' in template
    assert 'id="agentThreadCount"' in template
    assert "renderSessionAndResources(data)" in template
    assert "window.setInterval(updateSessionDuration,1000)" in template


def test_console_reports_operational_log_segments_and_sqlite_health():
    template = _template()
    assert "operational_logs" in template
    assert "diagnostics.jsonl" in template
    assert "oversized_files" in template
    assert "oversized_legacy_shards" in template
    assert "queue_dropped" in template
    assert "write_errors" in template



def test_console_exposes_per_contract_paper_gate_diagnostics():
    template = _template()
    assert 'id="paperContractDiagnostics"' in template
    assert "renderPaperContractDiagnostics(readiness)" in template
    assert "gateFeedAge(feed)" in template
    assert "max_age_sec" in template
    assert "Единицы объёма" in template
    assert "Комиссия биржи" in template
    assert "Торговое расписание" in template
    assert "Временные ожидания" in template
    assert "Требуют настройки или подтверждения" in template
    assert 'item.category==="TEMPORARY"' in template



def test_console_handles_missing_feed_age_and_displays_session_state():
    template = _template()
    assert 'feed.age_sec===null' in template
    assert 'OPEN:"Торговая сессия открыта"' in template
    assert 'CLOSED:"Торговая сессия закрыта"' in template
    assert "session_next_open_at" in template
    assert "следующее открытие:" in template

def test_console_exposes_live_data_acquisition_telemetry_and_copyable_snapshot():
    template = _template()
    assert 'id="acquisitionDiagnostics"' in template
    assert 'id="catalogTelemetryProgress"' in template
    assert 'id="metadataTelemetryProgress"' in template
    assert 'id="calendarTelemetryProgress"' in template
    assert 'id="streamTelemetryStatus"' in template
    assert 'id="feedDeliveryTable"' in template
    assert 'id="feedSymbolHealthTable"' in template
    assert 'id="calendarFailuresTable"' in template
    assert 'id="copyDiagnosticSnapshot"' in template
    assert "buildDiagnosticSnapshot" in template
    assert "session_refresh_progress" in template
    assert "connection_diagnostics" in template
    assert "ACK брокера: недоступен" in template
    assert "execution_routed" in template

def test_console_distinguishes_broker_commission_from_exchange_fee_and_shows_unit_reconciliation():
    template = _template()
    assert "Комиссия биржи" in template
    assert "Комиссия брокера" in template
    assert 'id="volumeReconciliationTable"' in template
    assert "book_quantity_samples_with_ingress_timestamp" in template
    assert "trade_quantity_samples_without_ingress_timestamp" in template
    assert "processed_order_book" in template
    assert "processed_trades" in template

def test_console_labels_per_symbol_event_counts_as_current_connection_counts():
    template = _template()
    assert "Принято стаканов · текущее соединение" in template
    assert "Принято сделок · текущее соединение" in template
    assert "сбрасываются при переподключении" in template

def test_subsystem_cards_use_full_status_colored_borders():
    template = _template()
    assert ".health-card[data-state=good]{border-color:rgba(87,213,138,.78)" in template
    assert ".health-card[data-state=warn]{border-color:rgba(240,189,79,.82)" in template
    assert ".health-card[data-state=bad]{border-color:rgba(239,119,119,.82)" in template
    assert ".health-card{display:grid;" in template
    assert "border-left:2px solid #536985" not in template



def test_console_exposes_paper_execution_counts_and_moex_fee_refresh_state():
    template = _template()
    assert "paperWorkerCounts.signals_processed" in template
    assert "paperWorkerCounts.paper_filled" in template
    assert "paperWorkerCounts.position_exit_fills" in template
    assert "paperWorkerCounts.blocked" in template
    assert "paperWorkerCounts.errors" in template
    assert "paperLastReasons" in template
    assert "moexFees.status" in template
    assert "commission_diagnostics:paper.readiness?.commission_diagnostics" in template


def test_console_displays_recent_paper_orders_with_actual_filled_quantity():
    template = _template()
    assert 'id="recentPaperOrders"' in template
    assert "renderRecentOrders(paper.recent_orders)" in template
    assert "order.filled_quantity" in template
    assert "Частично исполнена" in template
    assert "Локальные заявки симулятора" in template
    assert "recent_orders:paper.recent_orders||[]" in template


def test_console_reads_exit_fill_count_from_position_management_status():
    template = _template()
    assert "const positionCounts=positionManagement.counts||{};" in template
    assert "positionCounts.exit_fills??0" in template
    assert "paperWorkerCounts.position_exit_fills" not in template
