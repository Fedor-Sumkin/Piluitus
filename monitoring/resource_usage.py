"""Cross-platform process and host resource telemetry for the Futures dashboard."""
from __future__ import annotations

import copy
import os
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

try:
    import psutil
except ImportError:  # pragma: no cover - exercised on minimal installations
    psutil = None  # type: ignore[assignment]


class ProcessResourceMonitor:
    """Collect non-blocking, bounded-frequency resource snapshots for this process."""

    def __init__(
        self,
        *,
        root_path: str | Path | None = None,
        sample_interval_sec: float = 5.0,
    ) -> None:
        self._root_path = Path(root_path) if root_path is not None else Path(__file__).resolve().parents[1]
        self._sample_interval_sec = max(1.0, float(sample_interval_sec))
        self._lock = threading.Lock()
        self._last_sample_monotonic = 0.0
        self._cached_snapshot: dict[str, Any] | None = None
        self._process = psutil.Process(os.getpid()) if psutil is not None else None
        if psutil is not None:
            # Prime non-blocking CPU counters. Later samples report usage since
            # the previous request without sleeping in the HTTP request thread.
            try:
                self._process.cpu_percent(interval=None)
                psutil.cpu_percent(interval=None)
            except (psutil.Error, AttributeError):
                pass

    def snapshot(self, *, force: bool = False) -> dict[str, Any]:
        """Return a JSON-safe cached snapshot; never block waiting for a CPU sample."""
        with self._lock:
            now = time.monotonic()
            if (
                not force
                and self._cached_snapshot is not None
                and now - self._last_sample_monotonic < self._sample_interval_sec
            ):
                return copy.deepcopy(self._cached_snapshot)

            result = self._collect()
            self._cached_snapshot = result
            self._last_sample_monotonic = now
            return copy.deepcopy(result)

    def _collect(self) -> dict[str, Any]:
        if psutil is None or self._process is None:
            return {
                "available": False,
                "sampled_at": datetime.now(timezone.utc).isoformat(),
                "error": "PSUTIL_NOT_INSTALLED",
                "process": {},
                "system": {},
            }

        try:
            cpu_count = max(1, int(psutil.cpu_count(logical=True) or 1))
            with self._process.oneshot():
                process_cpu_cores_percent = max(
                    0.0, float(self._process.cpu_percent(interval=None))
                )
                memory_info = self._process.memory_info()
                process_memory_percent = max(0.0, float(self._process.memory_percent()))
                thread_count = max(0, int(self._process.num_threads()))
                pid = int(self._process.pid)

            host_memory = psutil.virtual_memory()
            disk = psutil.disk_usage(str(self._root_path))
            host_cpu_percent = max(0.0, float(psutil.cpu_percent(interval=None)))
            return {
                "available": True,
                "sampled_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                "process": {
                    "pid": pid,
                    # Normalized to total logical CPU capacity. The raw per-core
                    # value is also exposed so a saturated single core is visible.
                    "cpu_percent": round(process_cpu_cores_percent / cpu_count, 2),
                    "cpu_cores_percent": round(process_cpu_cores_percent, 2),
                    "memory_rss_bytes": max(0, int(memory_info.rss)),
                    "memory_percent": round(process_memory_percent, 2),
                    "thread_count": thread_count,
                },
                "system": {
                    "cpu_count": cpu_count,
                    "cpu_percent": round(host_cpu_percent, 2),
                    "memory_total_bytes": max(0, int(host_memory.total)),
                    "memory_available_bytes": max(0, int(host_memory.available)),
                    "memory_used_percent": round(max(0.0, float(host_memory.percent)), 2),
                    "disk_total_bytes": max(0, int(disk.total)),
                    "disk_free_bytes": max(0, int(disk.free)),
                    "disk_used_percent": round(max(0.0, float(disk.percent)), 2),
                },
            }
        except Exception as exc:
            return {
                "available": False,
                "sampled_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
                "error": f"RESOURCE_SNAPSHOT_FAILED:{type(exc).__name__}",
                "process": {},
                "system": {},
            }
