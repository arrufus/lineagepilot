"""The workspace the workflow tests write in (task 10.8)."""

from __future__ import annotations

from pathlib import Path

import pytest
from github_support import make_repo


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return make_repo(tmp_path / "repo")
