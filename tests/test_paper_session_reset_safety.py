import ast
from pathlib import Path


def test_paper_session_reset_archives_unresolved_positions_and_deletes_old_session_data():
    source_path = Path(__file__).resolve().parents[1] / "storage" / "db_manager.py"
    module = ast.parse(source_path.read_text(encoding="utf-8"))
    manager = next(
        node for node in ast.walk(module)
        if isinstance(node, ast.ClassDef) and node.name == "DBManager"
    )
    reset = next(
        node for node in manager.body
        if isinstance(node, ast.AsyncFunctionDef) and node.name == "clear_paper_session"
    )
    source = ast.get_source_segment(source_path.read_text(encoding="utf-8"), reset)

    assert 'if status != "CLOSED":' in source
    assert "piluitus:paper:archive:position:" in source
    assert '"realized_pnl_created": False' in source
    assert '"exit_price_created": False' in source
    assert "archived_open_paper_positions" in source
    assert "archived_stale_paper_positions" in source
    assert "archived_unknown_paper_positions" in source
    assert "preserved_open_trade_ids" not in source
    assert "preserved_stale_trade_ids" not in source


def test_paper_startup_does_not_restore_positions_from_previous_run():
    main_path = Path(__file__).resolve().parents[1] / "main.py"
    source = main_path.read_text(encoding="utf-8")
    startup_start = source.index("reset_result = await db_manager.clear_paper_session(")
    startup_end = source.index("paper_performance_tracker.clear()", startup_start)
    startup = source[startup_start:startup_end]

    assert "run_id=execution_engine.session_id" in startup
    assert "restore_archived_paper_positions" not in startup
    assert 'piluitus:paper:session:active' in startup

    db_path = Path(__file__).resolve().parents[1] / "storage" / "db_manager.py"
    db_source = db_path.read_text(encoding="utf-8")
    assert 'closed_journal_raw = await self._read_list_raw(' in db_source
    assert '"piluitus:paper:closed_trades"' in db_source
    assert 'deleted_paper_performance_keys = await client.delete(' in db_source
