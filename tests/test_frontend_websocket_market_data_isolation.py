"""Guard the frontend WebSocket against client-injected market data.

The dashboard socket is intentionally unauthenticated on the local network.
It must remain a read/control channel and must never feed synthetic quotes into
the trading pipeline.
"""
import ast
from pathlib import Path


def test_frontend_websocket_never_routes_client_payloads_to_market_pipeline():
    source = Path(__file__).resolve().parents[1].joinpath("main.py").read_text(
        encoding="utf-8"
    )
    module = ast.parse(source)
    endpoint = next(
        node for node in ast.walk(module)
        if isinstance(node, ast.AsyncFunctionDef)
        and node.name == "websocket_frontend_endpoint"
    )

    calls = [
        node for node in ast.walk(endpoint)
        if isinstance(node, ast.Call)
    ]
    called_names = {
        node.func.id for node in calls if isinstance(node.func, ast.Name)
    }
    assert "process_market_event" not in called_names
    assert "SimpleNamespace" not in called_names

    # Preserve the two explicit dashboard controls while rejecting all other
    # client messages, including ticker/price/volume payloads.
    endpoint_source = ast.get_source_segment(source, endpoint) or ""
    assert "USER_COMMAND_CLOSE_ALL" in endpoint_source
    assert "USER_COMMAND_SET_RISK" in endpoint_source
    assert "ignored unsupported client message" in endpoint_source
