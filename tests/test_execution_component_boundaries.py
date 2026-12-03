"""Architecture smoke tests for the execution package boundaries."""
from execution.execution_layer import BaseExecutionEngine
from execution.portfolio_risk import ExecutionPortfolioRiskMixin


def test_execution_engine_uses_portfolio_risk_component() -> None:
    assert issubclass(BaseExecutionEngine, ExecutionPortfolioRiskMixin)
    assert callable(BaseExecutionEngine._reserve_order_size)
    assert callable(BaseExecutionEngine._open_stop_risk)
