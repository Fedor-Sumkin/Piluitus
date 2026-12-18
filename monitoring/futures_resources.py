"""Low-overhead process and host resource telemetry for the Futures runtime."""
from __future__ import annotations

from collections import deque
from datetime import datetime, timezone
import math
import os
from pathlib import Path
import threading
import time
from typing import Any

import psutil


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _positive_seconds(value: Any, name: str) -> float:
    if isinstance(value, bool):
        raise ValueError(f"{name} must be finite and positive")
    try:
        parsed = float(value)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(f"{name} must be finite and positive") from None
    if not math.isfinite(parsed) or parsed <= 0:
        raise ValueError(f"{name} must be finite and positive")
    return parsed


def _integer(value: Any, default: int = 0) -> int:
    try:
        parsed = int(value)
    except (TypeError, ValueError, OverflowError):
        return default
    return max(0, parsed)


def _percentile(values: list[float], percentile: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    index = max(0, min(len(ordered) - 1, math.ceil(percentile * len(ordered)) - 1))
    return round(ordered[index], 2)


class FuturesResourceMonitor:
    """Track this Python process separately from the machine hosting it.

    Process CPU capacity is normalized across logical CPUs (100% means all
    logical CPU capacity assigned to the host). A rolling sample window is
    bounded in memory; session peaks remain available until process restart.
    """

    def __init__(
        self,
        *,
        sample_interval_sec: float = 5.0,
        window_sec: float = 3600.0,
        process: Any | None = None,
    ) -> None:
        self.sample_interval_sec = _positive_seconds(sample_interval_sec, "sample_interval_sec")
        self.window_sec = _positive_seconds(window_sec, "window_sec")
        self._process = process or psutil.Process(os.getpid())
        self._cpu_count = max(1, _integer(psutil.cpu_count(logical=True), 1))
        sample_limit = max(2, min(17280, int(math.ceil(self.window_sec / self.sample_interval_sec))))
        self._samples: deque[dict[str, float]] = deque(maxlen=sample_limit)
        self._lock = threading.Lock()
        self._started_monotonic = time.monotonic()
        self._started_at = _utc_now()
        self._last_io_sample: tuple[float, int, int] | None = None
        self._peak_cpu_capacity_percent = 0.0
        self._peak_rss_bytes = 0
        self._sample_count = 0
        self._last_snapshot: dict[str, Any] = {
            "available": False,
            "sample_interval_sec": self.sample_interval_sec,
            "started_at": self._started_at,
            "process": {},
            "host": {},
            "window": {"sample_count": 0, "window_sec": 0.0},
            "last_error": "NOT_SAMPLED",
        }
        try:
            self._process.cpu_percent(interval=None)
        except Exception:
            pass
        try:
            psutil.cpu_percent(interval=None)
        except Exception:
            pass

    @staticmethod
    def _process_handle_count(process: Any) -> tuple[int | None, str | None]:
        for method_name, label in (("num_handles", "handles"), ("num_fds", "file_descriptors")):
            method = getattr(process, method_name, None)
            if callable(method):
                try:
                    return _integer(method()), label
                except Exception:
                    return None, label
        return None, None

    def sample(self) -> dict[str, Any]:
        now = time.monotonic()
        process_error: str | None = None
        process_payload: dict[str, Any] = {}
        cpu_capacity = 0.0
        rss_bytes = 0

        try:
            cpu_one_core = max(0.0, float(self._process.cpu_percent(interval=None) or 0.0))
            if not math.isfinite(cpu_one_core):
                cpu_one_core = 0.0
            memory = self._process.memory_info()
            rss_bytes = _integer(getattr(memory, "rss", 0))
            vms_bytes = _integer(getattr(memory, "vms", 0))
            cpu_capacity = cpu_one_core / self._cpu_count
            threads = _integer(self._process.num_threads())
            handle_count, handle_kind = self._process_handle_count(self._process)
            process_payload = {
                "pid": _integer(getattr(self._process, "pid", 0)),
                "cpu_percent_one_core": round(cpu_one_core, 2),
                "cpu_capacity_percent": round(cpu_capacity, 2),
                "rss_bytes": rss_bytes,
                "vms_bytes": vms_bytes,
                "thread_count": threads,
                "handle_count": handle_count,
                "handle_kind": handle_kind,
            }
        except Exception as exc:
            process_error = type(exc).__name__

        read_total: int | None = None
        write_total: int | None = None
        read_rate: float | None = None
        write_rate: float | None = None
        io_available = False
        if process_error is None:
            try:
                io = self._process.io_counters()
                read_total = _integer(getattr(io, "read_bytes", 0))
                write_total = _integer(getattr(io, "write_bytes", 0))
                io_available = True
                previous = self._last_io_sample
                if previous is not None:
                    elapsed = max(0.001, now - previous[0])
                    if read_total >= previous[1] and write_total >= previous[2]:
                        read_rate = round((read_total - previous[1]) / elapsed, 2)
                        write_rate = round((write_total - previous[2]) / elapsed, 2)
                self._last_io_sample = (now, read_total, write_total)
            except Exception:
                io_available = False
        process_payload.update({
            "io_available": io_available,
            "read_bytes_total": read_total,
            "write_bytes_total": write_total,
            "read_bytes_per_sec": read_rate,
            "write_bytes_per_sec": write_rate,
        })

        host_error: str | None = None
        host_payload: dict[str, Any] = {"cpu_count": self._cpu_count}
        try:
            host_cpu = float(psutil.cpu_percent(interval=None))
            vm = psutil.virtual_memory()
            host_payload.update({
                "cpu_percent": round(host_cpu, 2) if math.isfinite(host_cpu) else None,
                "memory_total_bytes": _integer(getattr(vm, "total", 0)),
                "memory_available_bytes": _integer(getattr(vm, "available", 0)),
                "memory_percent": round(float(getattr(vm, "percent", 0.0)), 2),
            })
        except Exception as exc:
            host_error = type(exc).__name__

        try:
            volume_root = Path.cwd().anchor or os.path.abspath(os.sep)
            disk = psutil.disk_usage(volume_root)
            host_payload.update({
                "disk_total_bytes": _integer(getattr(disk, "total", 0)),
                "disk_used_bytes": _integer(getattr(disk, "used", 0)),
                "disk_free_bytes": _integer(getattr(disk, "free", 0)),
                "disk_percent": round(float(getattr(disk, "percent", 0.0)), 2),
            })
        except Exception as exc:
            host_error = host_error or type(exc).__name__

        with self._lock:
            self._sample_count += 1
            if process_error is None:
                self._peak_cpu_capacity_percent = max(
                    self._peak_cpu_capacity_percent, cpu_capacity
                )
                self._peak_rss_bytes = max(self._peak_rss_bytes, rss_bytes)
                self._samples.append({
                    "sample_monotonic": now,
                    "cpu_capacity_percent": cpu_capacity,
                    "rss_bytes": float(rss_bytes),
                })
            process_payload.update({
                "peak_cpu_capacity_percent": round(self._peak_cpu_capacity_percent, 2),
                "peak_rss_bytes": self._peak_rss_bytes,
            })
            snapshot = {
                "available": process_error is None,
                "sample_interval_sec": self.sample_interval_sec,
                "started_at": self._started_at,
                "last_sample_at": _utc_now(),
                "last_sample_monotonic": now,
                "uptime_sec": round(max(0.0, now - self._started_monotonic), 2),
                "process": process_payload,
                "host": host_payload,
                "last_error": process_error or host_error,
            }
            self._last_snapshot = snapshot
        return self.status()

    def status(self) -> dict[str, Any]:
        with self._lock:
            snapshot = dict(self._last_snapshot)
            snapshot["process"] = dict(self._last_snapshot.get("process", {}))
            snapshot["host"] = dict(self._last_snapshot.get("host", {}))
            samples = list(self._samples)
            peak_cpu = self._peak_cpu_capacity_percent
            peak_rss = self._peak_rss_bytes
        cpu_values = [float(item["cpu_capacity_percent"]) for item in samples]
        rss_values = [float(item["rss_bytes"]) for item in samples]
        now = time.monotonic()
        first_sample = samples[0]["sample_monotonic"] if samples else now
        last_sample_monotonic = snapshot.pop("last_sample_monotonic", None)
        snapshot["last_sample_age_sec"] = (
            round(max(0.0, now - float(last_sample_monotonic)), 2)
            if last_sample_monotonic is not None else None
        )
        snapshot["window"] = {
            "configured_sec": self.window_sec,
            "sample_count": len(samples),
            "observed_sec": round(max(0.0, now - first_sample), 2) if samples else 0.0,
            "cpu_capacity_avg_percent": round(sum(cpu_values) / len(cpu_values), 2)
            if cpu_values else None,
            "cpu_capacity_p95_percent": _percentile(cpu_values, 0.95),
            "rss_avg_bytes": int(sum(rss_values) / len(rss_values)) if rss_values else None,
            "rss_p95_bytes": int(_percentile(rss_values, 0.95) or 0) if rss_values else None,
            "session_peak_cpu_capacity_percent": round(peak_cpu, 2),
            "session_peak_rss_bytes": peak_rss,
        }
        return snapshot
