from __future__ import annotations

import logging
import sys
from types import SimpleNamespace

import pytest

from monitoring.futures_server import run_futures_uvicorn


pytestmark = pytest.mark.smoke


def test_ctrl_c_is_reported_as_clean_operator_shutdown(monkeypatch, caplog):
    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setitem(sys.modules, "uvicorn", SimpleNamespace(run=interrupt))

    with caplog.at_level(logging.INFO, logger="uvicorn.error"):
        run_futures_uvicorn(object(), host="127.0.0.1", port=5813)

    assert "Futures server stopped by operator." in caplog.text
