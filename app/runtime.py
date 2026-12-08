"""Isolated Futures runtime: no equity strategy, Telegram, or order routing imports."""
from __future__ import annotations

import json
import logging
from typing import Any, Callable, Mapping

from exchange.finam_client import FinamBrokerClient
from futures.contract_registry import FuturesContractRegistry
from futures.research import FuturesResearchShadow
from futures.research_diagnostics import FuturesResearchDiagnostics

logger = logging.getLogger("Piluitus.FuturesApp")


def load_order_flow_units(raw: str | Mapping[str, Any] | None) -> dict[str, Any]:
    """Parse explicitly configured per-contract units; never infer a contract MIC."""
    if isinstance(raw, Mapping):
        value = dict(raw)
    elif isinstance(raw, str) and raw.strip():
        try:
            value = json.loads(raw)
        except (TypeError, ValueError):
            logger.error("Invalid Futures order-flow unit map; Research Shadow stays disabled.")
            return {}
    else:
        return {}
    if not isinstance(value, dict):
        logger.error("Futures order-flow unit map must be a JSON object.")
        return {}
    return value


class FuturesRuntime:
    """Owns only Futures research state and a read-only Finam authentication client.

    Market-data subscription orchestration is intentionally added in the next
    package. This runtime never starts PAPER workers or exposes order methods.
    """

    def __init__(
        self,
        *,
        finam_token: str = "",
        finam_demo: bool = True,
        order_flow_units: str | Mapping[str, Any] | None = None,
        broker_factory: Callable[..., Any] = FinamBrokerClient,
    ) -> None:
        self._finam_token = str(finam_token or "").strip()
        self._finam_demo = bool(finam_demo)
        self._broker_factory = broker_factory
        self.broker: Any | None = None
        self.registry = FuturesContractRegistry()
        self.units = load_order_flow_units(order_flow_units)
        self.research = FuturesResearchShadow(self.units) if self.units else None
        self.diagnostics = FuturesResearchDiagnostics(history_limit=100)
        self._connection_status = "NOT_CONNECTED"
        self._connection_error: str | None = None
        self._connected = False
        self._closed = False

    async def connect_finam(self) -> dict[str, Any]:
        """Explicitly obtain a Finam JWT; no account or trading endpoint is called."""
        if self._closed:
            return self.status()
        if not self._finam_token:
            self._connection_status = "NOT_CONFIGURED"
            self._connection_error = "FINAM_TOKEN is not configured"
            return self.status()
        try:
            if self.broker is None:
                self.broker = self._broker_factory(
                    token=self._finam_token, is_demo=self._finam_demo
                )
            await self.broker.connect()
            self._connected = bool(str(getattr(self.broker, "jwt_token", "") or "").strip())
            self._connection_status = "CONNECTED" if self._connected else "AUTH_FAILED"
            self._connection_error = None if self._connected else "Finam JWT was not returned"
        except Exception as exc:  # Keep credential/response details out of the API.
            self._connected = False
            self._connection_status = "AUTH_FAILED"
            self._connection_error = type(exc).__name__
            logger.warning("Finam authentication failed: %s", type(exc).__name__)
        return self.status()

    def status(self) -> dict[str, Any]:
        return {
            "application": "FUTURES_ONLY",
            "finam": {
                "status": self._connection_status,
                "jwt_available": self._connected,
                "error": self._connection_error,
            },
            "research": {
                "enabled": self.research is not None,
                "configured_symbols": sorted(self.units),
                "diagnostics": self.research.diagnostics() if self.research else {},
                "candidate_diagnostics": self.diagnostics.diagnostics(),
            },
            "paper": {
                "status": "DISARMED",
                "worker_started": False,
                "order_submission_enabled": False,
            },
            "market_data": {
                "status": "NOT_STARTED",
                "reason": "FUTURES_SUBSCRIPTION_MANAGER_PENDING",
            },
        }

    async def close(self) -> None:
        """Stop owned resources; this phase owns no background tasks or workers."""
        self._closed = True
        self._connected = False
        self.broker = None
