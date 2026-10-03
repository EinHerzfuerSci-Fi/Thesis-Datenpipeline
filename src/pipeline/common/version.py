"""Version der Pipeline für die Startmeldung, ``pipeline_build_info`` und später
``raw_processing.processor_version``: Paketversion + Git-Stand, z. B. ``0.1.0+a1e1dc3``.

Der Git-Stand kommt im Image aus ``PIPELINE_GIT_COMMIT`` (Build-Argument ``GIT_COMMIT``,
siehe Dockerfile), lokal aus ``git describe``. ``-dirty`` heißt: Es gab nicht
committete Änderungen. Ist beides nicht verfügbar, steht ``unknown`` da.
"""

import os
import shutil
import subprocess
from functools import cache
from importlib.metadata import version
from pathlib import Path

PACKAGE = "thesis-datenpipeline"


@cache
def pipeline_version() -> str:
    return f"{version(PACKAGE)}+{git_commit()}"


def git_commit() -> str:
    commit = os.environ.get("PIPELINE_GIT_COMMIT", "").strip()
    if commit and commit != "unknown":
        return commit
    return _git_describe() or "unknown"


def _git_describe() -> str | None:
    git = shutil.which("git")
    if git is None:
        return None
    try:
        # Feste Argumente, kein Shell-Aufruf; im Image gibt es kein .git.
        result = subprocess.run(  # noqa: S603
            [git, "describe", "--always", "--dirty", "--abbrev=7"],
            cwd=Path(__file__).parent,
            capture_output=True,
            text=True,
            timeout=5,
            check=True,
        )
    except OSError, subprocess.SubprocessError:
        return None
    return result.stdout.strip() or None
