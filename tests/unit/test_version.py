import pytest

from pipeline.common import version as version_module
from pipeline.common.version import git_commit


def test_commit_aus_umgebung(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("PIPELINE_GIT_COMMIT", "a1e1dc3")
    assert git_commit() == "a1e1dc3"


def test_ohne_umgebung_und_git_unknown(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setenv("PIPELINE_GIT_COMMIT", "unknown")
    monkeypatch.setattr(version_module, "_git_describe", lambda: None)
    assert git_commit() == "unknown"


def test_lokal_aus_git(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.delenv("PIPELINE_GIT_COMMIT", raising=False)
    monkeypatch.setattr(version_module, "_git_describe", lambda: "a1e1dc3-dirty")
    assert git_commit() == "a1e1dc3-dirty"
