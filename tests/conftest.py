"""Pytest-only diagnostics for unexpected Windows console interrupts.

The CI runner has delivered SIGINT while pytest was executing an async test.
Keep normal interrupt semantics, but print the exact main-thread stack at the
point where Python receives SIGINT so the originating operation can be found.
"""
from __future__ import annotations

import os
import signal
import sys
import traceback


def pytest_sessionstart(session) -> None:
    if os.name != "nt":
        return

    def _report_sigint(signum, frame) -> None:
        sys.stderr.write(
            "\n[CI INTERRUPT DIAGNOSTIC] Windows pytest process received SIGINT. "
            "Main-thread stack at delivery follows:\n"
        )
        if frame is not None:
            traceback.print_stack(frame, file=sys.stderr)
        sys.stderr.flush()
        raise KeyboardInterrupt("CI runner delivered SIGINT during pytest")

    signal.signal(signal.SIGINT, _report_sigint)
