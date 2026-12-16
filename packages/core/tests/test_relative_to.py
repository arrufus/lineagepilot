"""A path the repository names is placed in the project without the system resolving it (LP-j5h).

``relative_to`` takes paths from git, the editor and the manifest, and a repository's links can
lead them anywhere. On Windows, resolving a link to ``//host/share`` opens an SMB connection to that
host with the user's credentials (LP-SEC-03). So each link is read as a string and checked before
it is followed, as ``safe_io`` does, and each test records the paths handed to the filesystem.
``dbt_project.yml``'s paths and the manifest's compiled paths are placed the same way.
"""

from __future__ import annotations

import builtins
import io
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from support import copy_impact_shop, project_config

from lineagepilot_core.gitdiff import git_changes
from lineagepilot_core.graph.column_lineage import compiled_sql
from lineagepilot_core.parsers import DbtParser
from lineagepilot_core.project import read_project, relative_to, relative_to_project

REMOTE = "//evil-host/share"


def _from_coverage() -> bool:
    frame = sys._getframe(2)
    while frame is not None:
        if f"{os.sep}coverage{os.sep}" in frame.f_code.co_filename:
            return True
        frame = frame.f_back
    return False


@pytest.fixture
def touched(monkeypatch):
    """Every path handed to the filesystem while the test runs, by anything but coverage."""
    seen: list[str] = []

    def trace(module, name):
        real = getattr(module, name)

        def traced(*args, **kwargs):
            if args and isinstance(args[0], (str, os.PathLike)) and not _from_coverage():
                seen.append(os.fspath(args[0]))
            return real(*args, **kwargs)

        monkeypatch.setattr(module, name, traced)

    for name in ("stat", "lstat", "open", "scandir", "listdir", "readlink"):
        trace(os, name)
    trace(os.path, "realpath")
    trace(builtins, "open")
    trace(io, "open")
    return seen


def remote(touched: list[str]) -> list[str]:
    return [p for p in touched if "evil-host" in p]


def outside(touched: list[str], root: Path) -> list[str]:
    """Paths neither inside ``root`` nor one of its ancestors, which resolving it walks."""
    base = os.path.realpath(root)
    found = []
    for p in touched:
        full = os.path.normpath(os.path.abspath(p))
        if not (full == base or full.startswith(base + os.sep) or base.startswith(full + os.sep)):
            found.append(p)
    return found


def link(at: Path, to: str | Path) -> None:
    try:
        at.symlink_to(to)
    except OSError:
        pytest.skip("symlinks are not allowed here")


@pytest.fixture
def project(tmp_path):
    """A project, with a folder beside it that is outside it."""
    (tmp_path / "project" / "models").mkdir(parents=True)
    (tmp_path / "project" / "models" / "a.sql").write_text("select 1\n")
    (tmp_path / "outside").mkdir()
    return tmp_path / "project"


class TestRelativeTo:
    def test_a_link_to_another_machine_is_not_followed(self, project, touched):
        link(project / "models" / "remote.sql", f"{REMOTE}/x.sql")
        link(project / "models" / "share", REMOTE)
        touched.clear()
        assert relative_to(project / "models" / "remote.sql", project) is None
        assert relative_to(project / "models" / "share" / "x.sql", project) is None
        assert remote(touched) == []

    def test_a_path_naming_another_machine_is_refused_as_a_string(self, project, touched):
        for path in (f"{REMOTE}/x.sql", r"\\evil-host\share\x.sql", r"\\?\UNC\evil-host\share"):
            assert relative_to(Path(path), project) is None
        assert remote(touched) == []

    def test_nothing_behind_a_link_out_of_the_project_is_looked_at(self, project, touched):
        (project.parent / "outside" / "secret.sql").write_text("select 2\n")
        link(project / "models" / "secret.sql", project.parent / "outside" / "secret.sql")
        link(project / "models" / "away", project.parent / "outside")
        touched.clear()
        assert relative_to(project / "models" / "secret.sql", project) is None
        assert relative_to(project / "models" / "away" / "secret.sql", project) is None
        assert outside(touched, project) == []

    def test_a_link_inside_the_project_is_followed(self, project):
        (project / "real").mkdir()
        link(project / "models" / "b.sql", project / "models" / "a.sql")
        link(project / "models" / "rel.sql", "a.sql")
        link(project / "alias", "real")
        assert relative_to(project / "models" / "b.sql", project) == "models/a.sql"
        assert relative_to(project / "models" / "rel.sql", project) == "models/a.sql"
        assert relative_to(project / "alias" / "new.sql", project) == "real/new.sql"
        assert relative_to(project, project) == "."
        assert relative_to(project / "models" / "gone.sql", project) == "models/gone.sql"

    def test_dot_dot_after_a_link_goes_up_from_where_the_link_leads(self, project):
        # As the system opens it: the caller reads the path it passed, not what came back
        (project.parent / "outside" / "deep").mkdir()
        link(project / "away", project.parent / "outside" / "deep")
        assert (
            relative_to(project / "away" / ".." / "project" / "models" / "a.sql", project) is None
        )
        (project / "sub" / "deeper").mkdir(parents=True)
        link(project / "inner", project / "sub" / "deeper")
        assert relative_to(project / "inner" / ".." / "a.sql", project) == "sub/a.sql"
        assert relative_to(project / "models" / ".." / ".." / "outside", project) is None

    def test_either_spelling_of_the_root_is_the_same_place(self, tmp_path, project):
        # As macOS's /var is a link to /private/var: the editor and git spell it differently
        alias = tmp_path / "alias"
        link(alias, project)
        assert relative_to(project / "models" / "a.sql", alias) == "models/a.sql"
        assert relative_to(alias / "models" / "a.sql", project) == "models/a.sql"
        assert relative_to(alias / "models" / "a.sql", alias) == "models/a.sql"
        assert relative_to(alias / ".." / "outside", project) is None

    def test_a_link_to_another_machine_under_another_spelling_is_not_followed(
        self, tmp_path, project, touched
    ):
        alias = tmp_path / "alias"
        link(alias, project)
        link(project / "models" / "share", REMOTE)
        touched.clear()
        assert relative_to(alias / "models" / "share" / "x.sql", project) is None
        assert remote(touched) == []


class TestRelativeToProject:
    """A file beside the project, in the workspace, as the graph writes a reader's files (U3)."""

    def test_inside_the_project_it_is_relative_to(self, project):
        workspace = project.parent
        assert relative_to_project(project / "models" / "a.sql", project, workspace) == (
            "models/a.sql"
        )
        assert relative_to_project(project / "models" / "a.sql", project, None) == "models/a.sql"

    def test_beside_the_project_it_goes_up_from_it(self, project):
        workspace = project.parent
        dag = workspace / "outside" / "dag.py"
        assert relative_to_project(dag, project, workspace) == "../outside/dag.py"
        assert relative_to_project(workspace / "README.md", project, workspace) == "../README.md"
        # Without a workspace, the project is the workspace
        assert relative_to_project(dag, project, None) is None

    def test_a_project_deeper_in_the_workspace(self, tmp_path):
        project = tmp_path / "repo" / "data" / "dbt"
        project.mkdir(parents=True)
        workspace = tmp_path / "repo"
        assert relative_to_project(workspace / "dags" / "x.py", project, workspace) == (
            "../../dags/x.py"
        )
        assert relative_to_project(workspace / "data" / "y.py", project, workspace) == "../y.py"

    def test_outside_the_workspace_it_is_none(self, project, tmp_path):
        workspace = project.parent / "outside"
        workspace.mkdir(exist_ok=True)
        # A workspace that does not hold the project holds nothing beside it
        assert relative_to_project(workspace / "dag.py", project, workspace) is None
        assert (
            relative_to_project(tmp_path.parent / "elsewhere.py", project, project.parent) is None
        )

    def test_a_link_beside_the_project_to_another_machine_is_not_followed(self, project, touched):
        workspace = project.parent
        link(workspace / "outside" / "remote.py", f"{REMOTE}/x.py")
        link(workspace / "share", REMOTE)
        touched.clear()
        assert relative_to_project(workspace / "outside" / "remote.py", project, workspace) is None
        assert relative_to_project(workspace / "share" / "x.py", project, workspace) is None
        assert remote(touched) == []

    def test_a_link_out_of_the_workspace_is_outside_it(self, tmp_path):
        workspace = tmp_path / "repo"
        (workspace / "dbt").mkdir(parents=True)
        (tmp_path / "away").mkdir()
        link(workspace / "dags", tmp_path / "away")
        assert (
            relative_to_project(workspace / "dags" / "x.py", workspace / "dbt", workspace) is None
        )


class TestCallers:
    def test_dbt_project_yml_paths_through_a_link_out_are_ignored(self, project, touched):
        link(project / "share", REMOTE)
        link(project / "away", project.parent / "outside")
        (project / "dbt_project.yml").write_text(
            "name: x\ntarget-path: share/target\nmodel-paths: [models, away/models]\n"
        )
        touched.clear()
        read = read_project(project)
        assert read.target_path == "target" and read.source_paths[0] == "models"
        assert "away/models" not in read.source_paths
        assert read.problems == (
            "target-path 'share/target' leaves the project; ignored",
            "model-paths 'away/models' leaves the project; ignored",
        )
        assert remote(touched) == [] and outside(touched, project) == []

    def test_compiled_sql_through_a_link_out_is_not_read(self, project, touched):
        result = DbtParser().parse(project_config("pilot-1.12", True))
        node = next(n for n in result.nodes if n.unique_id == "model.pilot_shop.customers")
        node.compiled_code, node.compiled_path = None, "share/customers.sql"
        link(project / "share", REMOTE)
        touched.clear()
        assert node.unique_id not in compiled_sql(result, project_root=project)
        assert remote(touched) == []

    @pytest.mark.skipif(shutil.which("git") is None, reason="needs git")
    def test_a_changed_link_to_another_machine_is_outside_the_project(self, tmp_path, touched):
        root = copy_impact_shop(tmp_path / "impact_shop")
        for args in (["init", "-q", "-b", "main"], ["add", "-A"], ["commit", "-qm", "x"]):
            env = {**os.environ, "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com"}
            env |= {"GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.com"}
            subprocess.run(["git", *args], cwd=root, env=env, check=True, capture_output=True)
        link(root / "models" / "remote.sql", f"{REMOTE}/x.sql")
        touched.clear()
        changes = git_changes(read_project(root))
        assert changes.files == [] and changes.outside_workspace == 1
        assert remote(touched) == []
