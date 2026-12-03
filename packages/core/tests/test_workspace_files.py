"""``dbt_project.yml`` and the rule pack: only regular files inside the workspace are read (LP-o6t).

A repository can make either one a link to a FIFO, which blocks for ever when opened, to a device,
which reports a size of 0 and never ends, or to a file outside the repository. Each hostile read
below runs in a thread with a deadline, so a regression fails the test instead of hanging the suite.
"""

from __future__ import annotations

import os
import sys
import threading
from pathlib import Path

import pytest

from lineagepilot_core.project import DEFAULT_TARGET_PATH, read_project
from lineagepilot_core.readers.common import safe_io
from lineagepilot_core.rules.pack import load_rule_pack

POSIX = pytest.mark.skipif(sys.platform == "win32", reason="no FIFOs or /dev/zero on Windows")
VALID_PACK = "version: 1\ndisable: [DBT_003]\n"


def within(seconds: float, fn, *args, **kwargs):
    """``fn(*args, **kwargs)``, failing if it has not returned after ``seconds``."""
    result = {}

    def run() -> None:
        result["value"] = fn(*args, **kwargs)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    thread.join(seconds)
    assert not thread.is_alive(), f"{fn.__name__} did not return within {seconds} s"
    return result["value"]


def link(at: Path, to: str | Path) -> None:
    try:
        at.symlink_to(to)
    except OSError:
        pytest.skip("symlinks are not allowed here")


@pytest.fixture
def ws(tmp_path):
    """A workspace, with a folder beside it that is outside it."""
    (tmp_path / "ws").mkdir()
    (tmp_path / "outside").mkdir()
    return tmp_path / "ws"


class TestReadSmall:
    def test_a_regular_file_inside_is_read(self, ws):
        (ws / "f.yml").write_bytes(b"a: 1\n")
        assert safe_io.read_small(str(ws / "f.yml"), 100, str(ws)) == (b"a: 1\n", None)

    def test_a_missing_file(self, ws):
        assert safe_io.read_small(str(ws / "nope.yml"), 100, str(ws)) == (None, safe_io.MISSING)

    def test_a_file_over_the_cap(self, ws):
        (ws / "f.yml").write_text("x" * 101)
        assert safe_io.read_small(str(ws / "f.yml"), 100, str(ws)) == (None, safe_io.TOO_LARGE)

    def test_a_folder_is_not_regular(self, ws):
        (ws / "d").mkdir()
        assert safe_io.read_small(str(ws / "d"), 100, str(ws)) == (None, safe_io.NOT_REGULAR)

    @POSIX
    def test_a_fifo_is_not_opened(self, ws):
        os.mkfifo(ws / "f.yml")
        assert within(5, safe_io.read_small, str(ws / "f.yml"), 100, str(ws)) == (
            None,
            safe_io.NOT_REGULAR,
        )

    @POSIX
    def test_a_link_to_a_fifo_inside_is_not_opened(self, ws):
        os.mkfifo(ws / "fifo")
        link(ws / "f.yml", "fifo")
        assert within(5, safe_io.read_small, str(ws / "f.yml"), 100, str(ws)) == (
            None,
            safe_io.NOT_REGULAR,
        )

    @POSIX
    def test_a_link_to_a_device_leads_outside(self, ws):
        link(ws / "f.yml", "/dev/zero")
        assert within(5, safe_io.read_small, str(ws / "f.yml"), 100, str(ws)) == (
            None,
            safe_io.OUTSIDE,
        )

    def test_a_link_out_of_the_root_leads_outside(self, ws):
        (ws.parent / "outside" / "secret.yml").write_bytes(b"a: 1\n")
        link(ws / "f.yml", ws.parent / "outside" / "secret.yml")
        assert safe_io.read_small(str(ws / "f.yml"), 100, str(ws)) == (None, safe_io.OUTSIDE)

    def test_a_path_outside_the_root_is_refused_as_a_string(self, ws):
        (ws.parent / "outside" / "f.yml").write_bytes(b"a: 1\n")
        for path in (ws.parent / "outside" / "f.yml", ws / ".." / "outside" / "f.yml"):
            assert safe_io.read_small(str(path), 100, str(ws)) == (None, safe_io.OUTSIDE)

    def test_a_root_spelled_through_a_link_is_read(self, ws):
        # As macOS's /var is a link to /private/var: the editor's spelling still works
        (ws / "f.yml").write_bytes(b"a: 1\n")
        link(ws.parent / "alias", ws)
        alias = ws.parent / "alias"
        assert safe_io.read_small(str(alias / "f.yml"), 100, str(alias)) == (b"a: 1\n", None)


class TestDbtProjectFile:
    @POSIX
    def test_a_fifo_is_reported_and_the_defaults_used(self, ws):
        os.mkfifo(ws / "dbt_project.yml")
        project = within(5, read_project, ws)
        assert project.problems == ("dbt_project.yml is not a regular file; using dbt's defaults",)
        assert project.target_path == DEFAULT_TARGET_PATH

    @POSIX
    def test_a_link_to_a_device_is_reported(self, ws):
        link(ws / "dbt_project.yml", "/dev/zero")
        project = within(5, read_project, ws)
        assert project.problems == (
            "dbt_project.yml leads outside the project; using dbt's defaults",
        )

    def test_a_link_out_of_the_project_is_not_read(self, ws):
        # Not even a parse error's snippet of the file outside reaches the problems
        (ws.parent / "outside" / "x.yml").write_text("name: [SECRET\n")
        link(ws / "dbt_project.yml", ws.parent / "outside" / "x.yml")
        project = read_project(ws)
        assert project.problems == (
            "dbt_project.yml leads outside the project; using dbt's defaults",
        )
        assert project.name is None

    def test_a_link_inside_the_project_is_followed(self, ws):
        (ws / "config").mkdir()
        (ws / "config" / "dbt_project.yml").write_text("name: shop\n")
        link(ws / "dbt_project.yml", "config/dbt_project.yml")
        project = read_project(ws)
        assert (project.name, project.problems) == ("shop", ())

    def test_a_project_spelled_through_a_link_is_read(self, ws):
        (ws / "dbt_project.yml").write_text("name: shop\ntarget-path: out\n")
        link(ws.parent / "alias", ws)
        project = read_project(ws.parent / "alias")
        assert (project.name, project.target_path, project.problems) == ("shop", "out", ())


class TestRulePackFile:
    @POSIX
    def test_a_fifo_is_reported_not_loaded(self, ws):
        (ws / ".lineagepilot").mkdir()
        os.mkfifo(ws / ".lineagepilot" / "rules.yml")
        path = ws / ".lineagepilot" / "rules.yml"
        pack = within(5, load_rule_pack, path, root=ws)
        assert pack.problems == [f"{path}: not a regular file; not loaded"]

    def test_a_link_out_of_the_workspace_is_not_read(self, ws):
        (ws / ".lineagepilot").mkdir()
        (ws.parent / "outside" / "x.yml").write_text("rules: [SECRET\n")
        link(ws / ".lineagepilot" / "rules.yml", ws.parent / "outside" / "x.yml")
        pack = load_rule_pack(ws / ".lineagepilot" / "rules.yml", root=ws)
        assert pack.problems == [
            f"{ws / '.lineagepilot' / 'rules.yml'}: leads outside the workspace; not loaded"
        ]
        assert "SECRET" not in " ".join(pack.problems)

    def test_a_link_elsewhere_in_the_workspace_is_followed(self, ws):
        (ws / ".lineagepilot").mkdir()
        (ws / "shared").mkdir()
        (ws / "shared" / "rules.yml").write_text(VALID_PACK)
        link(ws / ".lineagepilot" / "rules.yml", "../shared/rules.yml")
        pack = load_rule_pack(ws / ".lineagepilot" / "rules.yml", root=ws)
        assert (pack.problems, pack.disabled) == ([], {"DBT_003"})

    def test_without_a_root_the_pack_stays_in_its_folder(self, ws):
        (ws / "shared").mkdir()
        (ws / "shared" / "rules.yml").write_text(VALID_PACK)
        (ws / ".lineagepilot").mkdir()
        link(ws / ".lineagepilot" / "rules.yml", "../shared/rules.yml")
        pack = load_rule_pack(ws / ".lineagepilot" / "rules.yml")
        assert pack.problems[0].endswith("leads outside the workspace; not loaded")
