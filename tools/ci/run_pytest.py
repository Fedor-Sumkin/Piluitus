"""Run pytest in an isolated Windows console process group for CI.

The GitHub-hosted Windows runner may deliver CTRL+C to the shell's console
process group. Keep pytest in its own group so it doesn't receive an unrelated
parent-console event while starting executor threads. If the wrapper itself is
interrupted, explicitly forward CTRL_BREAK to pytest and wait for shutdown.
"""
from __future__ import annotations

import os
import signal
import subprocess
import sys


def _stop_child(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is not None:
        return

    if os.name == "nt":
        try:
            process.send_signal(signal.CTRL_BREAK_EVENT)
        except (OSError, ValueError):
            process.terminate()
    else:
        process.terminate()

    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


def main() -> int:
    command = [
        sys.executable,
        "-m",
        "pytest",
        "-vv",
        "--full-trace",
    ]
    creationflags = (
        subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0
    )
    child = subprocess.Popen(command, creationflags=creationflags)
    try:
        return child.wait()
    except KeyboardInterrupt:
        _stop_child(child)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
