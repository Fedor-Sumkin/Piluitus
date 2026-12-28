"""Read-only, cross-platform process observation.

This module deliberately exposes no process termination, signalling, or restart API.
"""
from __future__ import annotations

import ctypes
from datetime import datetime, timezone
import os
import sys

from .models import ProcessObservation, ProcessState


def _observe_windows_process(pid: int, observed_at: str) -> ProcessObservation:
    """Use Win32 process-query APIs; never call TerminateProcess or OpenThread."""
    from ctypes import wintypes

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    open_process = kernel32.OpenProcess
    open_process.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
    open_process.restype = wintypes.HANDLE
    get_exit_code = kernel32.GetExitCodeProcess
    get_exit_code.argtypes = (wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD))
    get_exit_code.restype = wintypes.BOOL
    close_handle = kernel32.CloseHandle
    close_handle.argtypes = (wintypes.HANDLE,)
    close_handle.restype = wintypes.BOOL

    # PROCESS_QUERY_LIMITED_INFORMATION is sufficient for a liveness check.
    handle = open_process(0x1000, False, pid)
    if not handle:
        error = ctypes.get_last_error()
        if error in (87, 1168):  # ERROR_INVALID_PARAMETER / ERROR_NOT_FOUND
            return ProcessObservation(pid, ProcessState.STOPPED, observed_at, "process does not exist")
        if error == 5:  # ERROR_ACCESS_DENIED: existence cannot be established safely.
            return ProcessObservation(pid, ProcessState.UNKNOWN, observed_at, "permission denied")
        return ProcessObservation(
            pid, ProcessState.UNKNOWN, observed_at, f"OpenProcess failed with WinError {error}"
        )

    try:
        exit_code = wintypes.DWORD()
        if not get_exit_code(handle, ctypes.byref(exit_code)):
            error = ctypes.get_last_error()
            return ProcessObservation(
                pid, ProcessState.UNKNOWN, observed_at, f"GetExitCodeProcess failed with WinError {error}"
            )
        if exit_code.value == 259:  # STILL_ACTIVE
            return ProcessObservation(pid, ProcessState.RUNNING, observed_at)
        return ProcessObservation(pid, ProcessState.STOPPED, observed_at, "process has exited")
    finally:
        close_handle(handle)


def observe_process(pid: int) -> ProcessObservation:
    """Check whether a PID exists without modifying or taking ownership of it."""
    if isinstance(pid, bool) or not isinstance(pid, int) or pid <= 0:
        raise ValueError("pid must be a positive integer")
    observed_at = datetime.now(timezone.utc).isoformat()

    if sys.platform == "win32":
        try:
            return _observe_windows_process(pid, observed_at)
        except (OSError, AttributeError, TypeError, ValueError) as exc:
            # API/interop failures are uncertainty, never evidence of a live process.
            return ProcessObservation(
                pid, ProcessState.UNKNOWN, observed_at, f"{type(exc).__name__}: {exc}"
            )

    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return ProcessObservation(pid, ProcessState.STOPPED, observed_at, "process does not exist")
    except PermissionError:
        return ProcessObservation(pid, ProcessState.UNKNOWN, observed_at, "permission denied")
    except (OSError, SystemError) as exc:
        # Some runtimes/platforms surface low-level probe failures as SystemError.
        return ProcessObservation(pid, ProcessState.UNKNOWN, observed_at, f"{type(exc).__name__}: {exc}")
    return ProcessObservation(pid, ProcessState.RUNNING, observed_at)
