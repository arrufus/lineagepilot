"""The coverage gate (scripts/check_coverage.mjs): the total, and each file's floor (LP-el1).

Run from extension/ with the language server's environment, which has pytest. Needs Node.
"""

from __future__ import annotations

import json
import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[1] / "check_coverage.mjs"
NODE = shutil.which("node")
pytestmark = pytest.mark.skipif(NODE is None, reason="needs Node")


def lines(pct: float | str, total: int = 10) -> dict:
    return {"lines": {"pct": pct, "total": total}, "branches": {"pct": pct}, "functions": {"pct": pct}}


def gate(tmp_path: Path, files: dict, *args: str) -> subprocess.CompletedProcess[str]:
    summary = tmp_path / "coverage-summary.json"
    summary.write_text(json.dumps({"total": lines(80), **{k: lines(*v) for k, v in files.items()}}))
    return subprocess.run(
        [NODE, str(SCRIPT), str(summary), *args], capture_output=True, text=True, check=False
    )


def test_every_file_at_or_above_the_floor_passes(tmp_path):
    found = gate(tmp_path, {"a.ts": (40,), "b.ts": (100,), "empty.ts": ("Unknown", 0)}, "75", "40")
    assert found.returncode == 0, found.stderr
    assert "40.0%  a.ts" in found.stdout


def test_a_file_below_the_floor_fails_though_the_total_passes(tmp_path):
    found = gate(tmp_path, {"a.ts": (39.9,), "new.ts": (0,), "b.ts": (100,)}, "75", "40")
    assert found.returncode == 1
    assert "line coverage of 2 file(s) is below the 40% floor" in found.stderr
    assert "a.ts: 39.9%" in found.stderr and "new.ts: 0%" in found.stderr


def test_without_a_floor_only_the_total_counts(tmp_path):
    assert gate(tmp_path, {"new.ts": (0,)}, "75").returncode == 0
    assert gate(tmp_path, {"new.ts": (0,)}, "81").returncode == 1
