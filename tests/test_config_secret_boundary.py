from __future__ import annotations

import pytest

from config import get_parameter, get_secret


def test_runtime_parameters_ignore_environment_overrides(monkeypatch):
    monkeypatch.setenv("BBO_MAX_AGE_SEC", "99.0")
    monkeypatch.setenv("PILUITUS_BBO_MAX_AGE_SEC", "88.0")

    assert get_parameter("BBO_MAX_AGE_SEC") == 2.0


def test_secret_accessor_reads_allowlisted_credentials(monkeypatch):
    monkeypatch.setenv("PILUITUS_GITHUB_TOKEN", "test-token")
    assert get_secret("PILUITUS_GITHUB_TOKEN") == "test-token"


def test_secret_accessor_rejects_non_secret_setting_names():
    with pytest.raises(ValueError, match="not an allowlisted secret"):
        get_secret("BBO_MAX_AGE_SEC")
