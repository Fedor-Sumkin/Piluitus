"""Local process supervisor for the independent Guardian watchdog.

Only the Guardian child process created by this supervisor can be stopped here.
Piluitus/PAPER processes are never signalled or controlled by this module.
"""
from __future__ import annotations

from datetime import datetime, timezone
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
from typing import Any

from .config import load_config
from .telemetry import read_snapshot


class GuardianSupervisor:
    """Start, observe, and stop one explicitly owned Guardian watchdog child."""

    def __init__(self, project_root: str | Path, *, python_executable: str | None = None) -> None:
        self.project_root = Path(project_root).expanduser().resolve()
        self.python_executable = python_executable or sys.executable
        self._lock = threading.RLock()
        self._process: subprocess.Popen[bytes] | None = None
        self._log_handle: Any = None
        self._started_at: str | None = None
        self._started_monotonic: float | None = None
        self._last_exit_code: int | None = None
        self._last_error: str | None = None
        self._log_path: Path | None = None

    def _resolve_config(self, config_path: str | Path) -> Path:
        candidate = Path(config_path).expanduser()
        resolved = (candidate if candidate.is_absolute() else self.project_root / candidate).resolve()
        try:
            resolved.relative_to(self.project_root)
        except ValueError as exc:
            raise ValueError("Guardian config must be inside the Piluitus project") from exc
        if not resolved.is_file():
            raise ValueError("Guardian config file does not exist")
        return resolved

    def _close_log(self) -> None:
        handle, self._log_handle = self._log_handle, None
        if handle is not None:
            try:
                handle.close()
            except OSError:
                pass

    def _refresh_locked(self) -> None:
        if self._process is None:
            return
        exit_code = self._process.poll()
        if exit_code is not None:
            self._last_exit_code = int(exit_code)
            self._process = None
            self._started_monotonic = None
            self._close_log()

    def status(self) -> dict[str, Any]:
        with self._lock:
            self._refresh_locked()
            running = self._process is not None
            uptime = (
                max(0, int(time.monotonic() - self._started_monotonic))
                if running and self._started_monotonic is not None else None
            )
            return {
                "state": "running" if running else ("error" if self._last_error else "stopped"),
                "pid": self._process.pid if running else None,
                "started_at_utc": self._started_at if running else None,
                "uptime_seconds": uptime,
                "exit_code": self._last_exit_code,
                "log_path": str(self._log_path) if self._log_path else None,
                "message": (
                    "Guardian watchdog работает."
                    if running else self._last_error or "Guardian watchdog остановлен."
                ),
            }

    def start(self, config_path: str | Path = "guardian.toml") -> dict[str, Any]:
        with self._lock:
            self._refresh_locked()
            if self._process is not None:
                return self.status()

            resolved_config = self._resolve_config(config_path)
            config = load_config(resolved_config)
            telemetry_path = Path(config.telemetry_path).expanduser()
            if not telemetry_path.is_absolute():
                telemetry_path = resolved_config.parent / telemetry_path
            snapshot = read_snapshot(telemetry_path)
            if str(snapshot.get("trading", {}).get("mode", "")).upper() != "PAPER":
                raise ValueError("Guardian can start only with a fresh PAPER telemetry snapshot")

            data_dir = self.project_root / "guardian_data"
            data_dir.mkdir(parents=True, exist_ok=True)
            self._log_path = data_dir / "guardian-watchdog.log"
            self._log_handle = self._log_path.open("ab", buffering=0)
            command = [
                self.python_executable, "-m", "guardian", "watch",
                "--config", str(resolved_config),
            ]
            creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0) if os.name == "nt" else 0
            try:
                process = subprocess.Popen(
                    command,
                    cwd=str(self.project_root),
                    stdin=subprocess.DEVNULL,
                    stdout=self._log_handle,
                    stderr=subprocess.STDOUT,
                    env={
                        **os.environ,
                        "PYTHONPATH": os.pathsep.join(
                            part for part in (
                                str(Path(__file__).resolve().parent.parent),
                                os.environ.get("PYTHONPATH", ""),
                            ) if part
                        ),
                    },
                    close_fds=True,
                    creationflags=creationflags,
                )
            except OSError as exc:
                self._close_log()
                self._last_error = f"Не удалось запустить Guardian: {type(exc).__name__}: {exc}"
                raise RuntimeError(self._last_error) from exc

            # Give the child a brief chance to fail on startup before reporting success.
            time.sleep(0.15)
            if process.poll() is not None:
                self._last_exit_code = int(process.returncode or 0)
                self._close_log()
                self._last_error = (
                    f"Guardian завершился при запуске (код {self._last_exit_code}). "
                    "Проверьте guardian_data/guardian-watchdog.log."
                )
                raise RuntimeError(self._last_error)

            self._process = process
            self._started_at = datetime.now(timezone.utc).isoformat()
            self._started_monotonic = time.monotonic()
            self._last_exit_code = None
            self._last_error = None
            return self.status()

    def stop(self, *, timeout_seconds: float = 5.0) -> dict[str, Any]:
        with self._lock:
            self._refresh_locked()
            process = self._process
            if process is None:
                return self.status()
            # Popen.terminate/kill is deliberately applied only to our exact child handle.
            process.terminate()
            try:
                process.wait(timeout=timeout_seconds)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=timeout_seconds)
            self._last_exit_code = int(process.returncode or 0)
            self._process = None
            self._started_monotonic = None
            self._close_log()
            self._last_error = None
            return self.status()
