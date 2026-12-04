"""Architecture smoke tests for the execution package boundaries."""
from execution.execution_layer import BaseExecutionEngine
from execution.portfolio_risk import ExecutionPortfolioRiskMixin
from execution.position_management import ExecutionPositionManagementMixin
from execution.entry_execution import ExecutionEntryMixin


def test_execution_engine_uses_portfolio_risk_component() -> None:
    assert issubclass(BaseExecutionEngine, ExecutionPortfolioRiskMixin)
    assert issubclass(BaseExecutionEngine, ExecutionPositionManagementMixin)
    assert issubclass(BaseExecutionEngine, ExecutionEntryMixin)
    assert callable(BaseExecutionEngine.execute_order)
    assert callable(BaseExecutionEngine.monitor_paper_positions)
    assert callable(BaseExecutionEngine.close_all_positions)
    assert callable(BaseExecutionEngine._reserve_order_size)
    assert callable(BaseExecutionEngine._open_stop_risk)
