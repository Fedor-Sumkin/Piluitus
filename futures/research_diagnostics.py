"""Bounded, thread-safe diagnostics for Futures Research Shadow candidates."""
from __future__ import annotations

from collections import Counter, deque
from threading import Lock
from typing import Any

from futures.research import FuturesResearchObservation


class FuturesResearchDiagnostics:
    """Retain compact candidate evidence and blocker reasons without storing raw feeds."""

    def __init__(self, *, history_limit: int = 100) -> None:
        if isinstance(history_limit, bool) or not isinstance(history_limit, int) or history_limit < 1:
            raise ValueError("history_limit must be a positive integer")
        self._history = deque(maxlen=history_limit)
        self._counts: Counter[str] = Counter()
        self._lock = Lock()

    def record(self, observation: FuturesResearchObservation) -> None:
        if not isinstance(observation, FuturesResearchObservation):
            raise TypeError("observation must be FuturesResearchObservation")
        scenario = observation.scenario
        flow = observation.order_flow
        row = {
            "symbol": str(observation.symbol).upper(),
            "status": str(observation.status),
            "reason": str(observation.reason),
            "closed_bar_count": int(observation.closed_bar_count),
            "setup": scenario.setup if scenario else None,
            "direction": scenario.direction if scenario else None,
            "evidence": list(scenario.evidence) if scenario else [],
            "blockers": list(scenario.blockers) if scenario else [],
            "structure_reason": observation.structure.reason if observation.structure else None,
            "flow_valid": bool(flow.valid) if flow else False,
            "book_quantity_unit": getattr(flow, "quantity_unit", None) if flow else None,
            "trade_quantity_unit": getattr(flow, "trade_quantity_unit", None) if flow else None,
            "spread_ticks": str(flow.spread_ticks) if flow and flow.spread_ticks is not None else None,
            "queue_imbalance": flow.queue_imbalance if flow else None,
            "order_flow_imbalance": flow.order_flow_imbalance if flow else None,
            "normalized_order_flow_imbalance": (
                getattr(flow, "normalized_order_flow_imbalance", None) if flow else None
            ),
            "book_depth_bid": str(flow.depth_bid) if flow else None,
            "book_depth_ask": str(flow.depth_ask) if flow else None,
            "trade_delta": str(flow.trade_delta) if flow else None,
            "trade_imbalance": flow.trade_imbalance if flow else None,
            "classified_trade_ratio": flow.classified_trade_ratio if flow else None,
        }
        reasons = row["blockers"] or ([row["reason"]] if row["reason"] else ["UNSPECIFIED"])
        with self._lock:
            self._counts[row["status"]] += 1
            for reason in reasons:
                self._counts["reason:" + str(reason)] += 1
            self._history.append(row)

    def diagnostics(self) -> dict[str, Any]:
        with self._lock:
            return {
                "retained": len(self._history),
                "history_limit": self._history.maxlen,
                "counts": dict(sorted(self._counts.items())),
                "recent": list(self._history),
            }
