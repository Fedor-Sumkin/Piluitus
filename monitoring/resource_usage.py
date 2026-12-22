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
    """Collect bounded-frequency process and host metrics without hiding partial data."""

    def __init__(
        self,
        *,
        root_path: str | Path | None = None,
        sample_interval_sec: float = 5.0,
    ) -> None:
        self._root_path = (
            Path(root_path) if root_path is not None
            else Path(__file__).resolve().parents[1]
        )
        self._sample_interval_sec = max(1.0, float(sample_interval_sec))
        self._lock = threading.Lock()
        self._last_sample_monotonic = 0.0
        self._cached_snapshot: dict[str, Any] | None = None
        self._process = None
        self._initialization_error: str | None = None

        if psutil is not None:
            try:
                self._process = psutil.Process(os.getpid())
                # Prime non-blocking CPU counters. Later samples report usage since
                # the previous request without sleeping in the HTTP request thread.
                self._process.cpu_percent(interval=None)
            except Exception as exc:  # the dashboard must survive telemetry failures
                self._process = None
                self._initialization_error = (
                    f"PROCESS_INITIALIZATION_FAILED:{type(exc).__name__}"
                )
            try:
                psutil.cpu_percent(interval=None)
            except Exception:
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
        sampled_at = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
        if psutil is None:
            return {
                "available": False,
                "status": "UNAVAILABLE",
                "provider": "psutil",
                "sampled_at": sampled_at,
                "error": "PSUTIL_NOT_INSTALLED",
                "errors": ["PSUTIL_NOT_INSTALLED"],
                "process": {},
                "system": {},
            }

        errors: list[str] = []
        process: dict[str, Any] = {}
        system: dict[str, Any] = {}

        if self._initialization_error:
            errors.append(self._initialization_error)
        if self._process is not None:
            try:
                cpu_count = max(1, int(psutil.cpu_count(logical=True) or 1))
                with self._process.oneshot():
                    process_cpu_cores_percent = max(
                        0.0, float(self._process.cpu_percent(interval=None))
                    )
                    memory_info = self._process.memory_info()
                    process_memory_percent = max(
                        0.0, float(self._process.memory_percent())
                    )
                    thread_count = max(0, int(self._process.num_threads()))
                    pid = int(self._process.pid)
                process = {
                    "pid": pid,
                    "cpu_percent": round(process_cpu_cores_percent / cpu_count, 2),
                    "cpu_cores_percent": round(process_cpu_cores_percent, 2),
                    "memory_rss_bytes": max(0, int(memory_info.rss)),
                    "memory_percent": round(process_memory_percent, 2),
                    "thread_count": thread_count,
                }
            except Exception as exc:
                errors.append(f"PROCESS_METRICS_FAILED:{type(exc).__name__}")
        else:
            if not self._initialization_error:
                errors.append("PROCESS_METRICS_UNAVAILABLE")

        try:
            system["cpu_count"] = max(1, int(psutil.cpu_count(logical=True) or 1))
        except Exception as exc:
            errors.append(f"SYSTEM_CPU_COUNT_FAILED:{type(exc).__name__}")

        try:
            system["cpu_percent"] = round(
                max(0.0, float(psutil.cpu_percent(interval=None))), 2
            )
        except Exception as exc:
            errors.append(f"SYSTEM_CPU_METRICS_FAILED:{type(exc).__name__}")

        try:
            host_memory = psutil.virtual_memory()
            system.update({
                "memory_total_bytes": max(0, int(host_memory.total)),
                "memory_available_bytes": max(0, int(host_memory.available)),
                "memory_used_percent": round(
                    max(0.0, float(host_memory.percent)), 2
                ),
            })
        except Exception as exc:
            errors.append(f"SYSTEM_MEMORY_METRICS_FAILED:{type(exc).__name__}")

        try:
            disk = psutil.disk_usage(str(self._root_path))
            system.update({
                "disk_total_bytes": max(0, int(disk.total)),
                "disk_free_bytes": max(0, int(disk.free)),
                "disk_used_percent": round(max(0.0, float(disk.percent)), 2),
            })
        except Exception as exc:
            # Disk telemetry is optional: an inaccessible path must not erase
            # otherwise-valid CPU and memory measurements.
            errors.append(f"DISK_METRICS_FAILED:{type(exc).__name__}")

        process_complete = all(
            key in process for key in (
                "pid", "cpu_percent", "cpu_cores_percent",
                "memory_rss_bytes", "memory_percent", "thread_count",
            )
        )
        system_core_complete = all(
            key in system for key in (
                "cpu_count", "cpu_percent", "memory_total_bytes",
                "memory_available_bytes", "memory_used_percent",
            )
        )
        disk_complete = all(
            key in system for key in (
                "disk_total_bytes", "disk_free_bytes", "disk_used_percent",
            )
        )
        if process_complete and system_core_complete and disk_complete and not errors:
            status = "AVAILABLE"
        elif process_complete or system_core_complete:
            status = "PARTIAL"
        else:
            status = "UNAVAILABLE"

        errors = list(dict.fromkeys(errors))
        available = status != "UNAVAILABLE"
        return {
            "available": available,
            "status": status,
            "provider": "psutil",
            "sampled_at": sampled_at,
            "error": ";".join(errors) if errors else None,
            "errors": errors,
            "process": process,
            "system": system,
        }
