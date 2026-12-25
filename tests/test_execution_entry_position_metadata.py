import ast
from pathlib import Path


def test_paper_entry_preserves_original_position_size_without_exit_scope_variables():
    source_path = Path(__file__).resolve().parents[1] / "execution" / "entry_execution.py"
    module = ast.parse(source_path.read_text(encoding="utf-8"))

    trade_log = next(
        node.value
        for node in ast.walk(module)
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "trade_log" for target in node.targets)
        and isinstance(node.value, ast.Dict)
    )
    fields = {
        key.value: value
        for key, value in zip(trade_log.keys, trade_log.values)
        if isinstance(key, ast.Constant) and isinstance(key.value, str)
    }

    assert ast.unparse(fields["original_volume"]) == "int(lots * lot_multiplier)"
    assert ast.unparse(fields["original_lots"]) == "int(lots)"

    for field in ("original_volume", "original_lots"):
        assert not any(
            isinstance(node, ast.Name) and node.id in {"trade", "share_qty"}
            for node in ast.walk(fields[field])
        )


def test_entry_trade_record_persists_explicit_broker_identity_without_paper_ids():
    source_path = Path(__file__).resolve().parents[1] / "execution" / "entry_execution.py"
    module = ast.parse(source_path.read_text(encoding="utf-8"))

    trade_log = next(
        node.value
        for node in ast.walk(module)
        if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "trade_log" for target in node.targets)
        and isinstance(node.value, ast.Dict)
    )
    fields = {
        key.value: value
        for key, value in zip(trade_log.keys, trade_log.values)
        if isinstance(key, ast.Constant) and isinstance(key.value, str)
    }

    assert ast.unparse(fields["broker_identity_version"]) == "1"
    assert ast.unparse(fields["entry_broker_order_id"]) == (
        "order_id if not self.paper_mode else None"
    )
    assert ast.unparse(fields["entry_broker_client_id"]) == (
        "client_id if not self.paper_mode else None"
    )
