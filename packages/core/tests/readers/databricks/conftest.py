"""The workspace the job tests write their bundles in (task 10.5)."""

from __future__ import annotations

from pathlib import Path

import pytest
from databricks_support import make_repo


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    return make_repo(tmp_path / "repo")
