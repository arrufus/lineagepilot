"""A dbt command's project and the nodes it runs, from plain strings (task 10.3, S1).

The Airflow reader's DAG tests run all of this through DAG files. These tests call it as Phase
10's readers will, with the strings a Databricks ``dbt_task`` or a GitHub Actions step gives.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from lineagepilot_core.readers.common.dbt_commands import (
    RESOURCE_TYPES_FOR_COMMAND,
    SELECTABLE,
    Container,
    command_link,
    find_project,
    select_nodes,
    why,
)
from lineagepilot_core.readers.common.projects import ProjectIndex
from lineagepilot_core.readers.common.shell import parse_dbt_argv
from lineagepilot_core.readers.dagster.selection import ASSET_TYPES

FIXTURES = Path(__file__).parent.parent / "fixtures" / "airflow"


def record() -> dict:
    return {
        "confidence": "declared",
        "notes": [],
        "unknown_reasons": [],
        "categories": [],
        "manifest": None,
        "resolved_models": None,
        "resolved_nodes": None,
    }


def project(root: Path, path: str) -> Path:
    (root / path).mkdir(parents=True)
    (root / path / "dbt_project.yml").write_text("name: x\n")
    return root / path


@pytest.fixture
def two(tmp_path) -> Path:
    """A workspace with two dbt projects, so none is taken as the only one."""
    root = tmp_path.resolve()
    project(root, "repo/analytics")
    project(root, "repo/other")
    return root


@pytest.fixture
def one(tmp_path) -> Path:
    root = tmp_path.resolve()
    project(root, "p")
    return root


def found(root: Path, *args, **kwargs) -> tuple[str | None, dict]:
    rec = record()
    path = find_project(rec, *args, ProjectIndex(str(root)), **kwargs)
    return (Path(path).relative_to(root).as_posix() if path else None), rec


class TestFindProject:
    def test_a_path_from_the_working_directory(self, two):
        path, rec = found(two, "analytics", "repo")
        assert path == "repo/analytics" and rec["project_path_raw"] == "analytics"
        assert rec["confidence"] == "heuristic" and "mapped to repo/analytics" in rec["notes"][0]
        assert rec["unknown_reasons"] == []

    def test_no_path_is_the_working_directory_s_project(self, two):
        path, rec = found(two, None, "/opt/airflow/repo/analytics")
        assert path == "repo/analytics" and "project_path_raw" not in rec
        assert rec["notes"][0].startswith(
            "project taken from the working directory /opt/airflow/repo/analytics; "
        )

    def test_no_path_and_no_known_working_directory(self, two):
        path, rec = found(two, None, "/nowhere", label="project_directory")
        assert path is None and rec["categories"] == ["no_project"]
        assert rec["unknown_reasons"] == [
            "no project_directory and the working directory is unknown"
        ]
        assert rec["notes"][0].startswith("the working directory /nowhere is not known: ")
        assert found(two, None, None)[1]["categories"] == ["no_project"]

    def test_no_path_with_one_project_is_that_project(self, one):
        path, rec = found(one, None, None)
        assert path == "p" and rec["confidence"] == "heuristic"
        assert rec["notes"] == [
            "no project_dir: dbt uses its working directory; "
            "assumed the only dbt project in the workspace"
        ]

    def test_a_template_is_not_followed(self, one):
        path, rec = found(one, "{{ var('dir') }}", None)
        assert path is None and rec["categories"] == ["jinja"]
        assert rec["unknown_reasons"] == ["project_dir contains a Jinja template: {{ var('dir') }}"]
        assert rec["project_path_raw"] == "{{ var('dir') }}"

    def test_a_path_that_names_no_project(self, two):
        path, rec = found(two, "/srv/x", None)
        assert path is None and rec["categories"] == ["no_project"]
        assert rec["unknown_reasons"] == ["project path '/srv/x' matches no dbt project here"]

    def test_a_container_s_path_goes_through_its_mount(self, two):
        """A path whose own folders name no project here: only the mount finds it."""
        mounts = Container((("/workdir/proj", str(two / "repo" / "other")),))
        assert found(two, "/workdir/proj", None)[0] is None
        path, rec = found(two, "/workdir/proj", None, container=mounts)
        assert path == "repo/other" and rec["confidence"] == "heuristic"
        assert rec["notes"][0].startswith(
            "container path '/workdir/proj' is mounted from the host folder "
        )
        # A working directory in the container, and a path relative to one
        assert found(two, None, "/workdir/proj", container=mounts)[0] == "repo/other"
        assert found(two, "proj", "/workdir", container=mounts)[0] == "repo/other"

    def test_a_mount_holds_only_the_paths_below_it(self, two):
        """``/d`` holds ``/d/other``, not ``/dother``."""
        mounts = Container((("/d", str(two / "repo")),))
        assert found(two, "/d/other", None, container=mounts)[0] == "repo/other"
        assert found(two, "/dother", None, container=mounts)[0] is None

    def test_the_longest_mount_decides(self, two):
        mounts = Container(
            (("/w", str(two / "repo" / "analytics")), ("/w/p", str(two / "repo" / "other")))
        )
        assert found(two, "/w/p", None, container=mounts)[0] == "repo/other"

    def test_a_container_s_path_with_one_project_is_that_project(self, one):
        path, rec = found(one, "/image/dbt", None, container=Container())
        assert path == "p" and rec["confidence"] == "heuristic"
        assert "is a path in the container" in rec["notes"][0]
        # Not without a container, and not with two projects
        assert found(one, "/image/dbt", None)[0] is None

    def test_a_container_s_path_with_two_projects_stays_unknown(self, two):
        path, rec = found(two, "/image/dbt", None, container=Container())
        assert path is None and rec["categories"] == ["no_project"]


@pytest.fixture(scope="module")
def index() -> ProjectIndex:
    return ProjectIndex(str(FIXTURES))


SHOP = str((FIXTURES / "dbt" / "shop").resolve())
MINI = str((FIXTURES / "dbt" / "mini").resolve())


def selected(index, command, select=(), exclude=(), selector=None, where=SHOP) -> dict:
    rec = record()
    choice = index.manifest_for(where)
    select_nodes(rec, choice, command, list(select), list(exclude), selector, index)
    return rec


class TestSelectNodes:
    def test_run_runs_the_selected_models(self, index):
        rec = selected(index, "run", ["stg_orders", "country_codes"])
        assert rec["resolved_nodes"] == rec["resolved_models"] == ["model.shop.stg_orders"]
        assert rec["manifest"]["kind"] == "target"
        assert rec["manifest"]["path"] == "dbt/shop/target/manifest.json"
        assert rec["confidence"] == "inferred" and rec["unknown_reasons"] == []

    def test_seed_and_build(self, index):
        assert selected(index, "seed", ["country_codes"])["resolved_nodes"] == [
            "seed.shop.country_codes"
        ]
        built = selected(index, "build", ["country_codes", "stg_orders"])
        assert built["resolved_nodes"] == ["model.shop.stg_orders", "seed.shop.country_codes"]
        assert built["resolved_models"] == ["model.shop.stg_orders"]

    def test_test_is_the_selected_nodes_that_have_a_test(self, index):
        rec = selected(index, "test", ["stg_orders", "stg_payments"])
        assert rec["resolved_nodes"] == ["model.shop.stg_orders"]
        assert rec["notes"][-1] == "dbt test: linked to selected nodes that have at least one test"

    def test_a_command_that_runs_no_node(self, index):
        rec = selected(index, "deps")
        assert rec["resolved_nodes"] == rec["resolved_models"] == []
        assert rec["manifest"]["kind"] == "target"

    def test_a_selector_the_engine_does_not_run(self, index):
        rec = selected(index, "run", ["result:error"])
        assert rec["categories"] == ["unsupported_selector"]
        assert rec["unknown_reasons"][0].startswith("selector not supported: ")
        assert rec["resolved_nodes"] is None

    def test_state_modified_is_what_changed_which_a_scan_does_not_know(self, index):
        rec = selected(index, "build", ["state:modified+"])
        assert rec["categories"] == ["unsupported_selector"]
        assert rec["unknown_reasons"] == [
            "state:modified+ selects what differs from the manifest --state names: the nodes a "
            "change touches, so they are known for a given change only"
        ]
        assert rec["resolved_nodes"] is None

    def test_no_manifest(self, tmp_path):
        root = tmp_path.resolve()
        (root / "p" / "target").mkdir(parents=True)
        (root / "p" / "dbt_project.yml").write_text("name: p\n")
        (root / "p" / "target" / "manifest.json").write_text("{broken")
        rec = selected(ProjectIndex(str(root)), "run", where=str(root / "p"))
        assert rec["categories"] == ["no_project"] and rec["manifest"] is None

    def test_a_stand_in_with_no_model_files_is_said_to_be_generated(self, tmp_path):
        root = tmp_path.resolve()
        (root / "p" / "seeds").mkdir(parents=True)
        (root / "p" / "dbt_project.yml").write_text("name: p\n")
        (root / "p" / "seeds" / "codes.csv").write_text("code\nGB\n")
        rec = selected(ProjectIndex(str(root)), "seed", where=str(root / "p"))
        assert rec["categories"][0] == "generated_project"
        assert rec["manifest"]["kind"] == "stand_in" and rec["confidence"] == "heuristic"
        # A stand-in with models is not, and the selection over it says what it ran over
        mini = selected(index_of(MINI), "run", ["base"], where=MINI)
        assert "generated_project" not in mini["categories"]
        assert mini["resolved_models"] == ["model.mini.base"]
        assert mini["notes"][0].startswith("no manifest: an approximate stand-in was built")
        assert "model set computed over an approximate stand-in manifest" in mini["notes"]


def index_of(project_dir: str) -> ProjectIndex:
    return ProjectIndex(str(Path(project_dir).parent))


def test_what_each_command_runs():
    assert RESOURCE_TYPES_FOR_COMMAND["run"] == ("model",)
    assert set(RESOURCE_TYPES_FOR_COMMAND["build"]) == set(SELECTABLE)
    assert ASSET_TYPES == SELECTABLE == ("model", "seed", "snapshot")


def test_why_adds_a_reason_and_its_category():
    from lineagepilot_core.readers.common.categories import UnknownCategory

    rec = record()
    why(rec, UnknownCategory.JINJA, "a")
    why(rec, UnknownCategory.NO_PROJECT, "b")
    assert rec["unknown_reasons"] == ["a", "b"] and rec["categories"] == ["jinja", "no_project"]


class TestCommandLink:
    """A whole command, as Phase 10's readers give one (tasks 10.5 and 10.8)."""

    def link(self, index, argv, cwd=str(SHOP), **more):
        invocation = parse_dbt_argv(argv, cwd)
        return command_link(invocation, index, file="x.yml", line=3, text=" ".join(argv), **more)

    def test_the_nodes_it_runs(self, index):
        link = self.link(index, ["run", "--select", "stg_orders"])
        assert (link["file"], link["line"]) == ("x.yml", 3)
        assert link["command"] == "run --select stg_orders" and link["dbt_command"] == "run"
        assert (link["status"], link["resolved_nodes"]) == ("resolved", ["model.shop.stg_orders"])
        assert "resolved_models" not in link and "category" not in link

    def test_why_they_cannot_be_known(self, index):
        link = self.link(index, ["run", "--select", "$MODELS"])
        assert (link["status"], link["resolved_nodes"]) == ("unknown", None)
        assert link["category"] == "not_literal" and "$MODELS" in link["reason"]

    def test_a_command_that_cannot_be_told_has_no_nodes(self, index):
        link = self.link(index, ["$COMMAND"])
        assert link["status"] == "unknown" and "sub-command" in link["reason"]

    def test_another_project_of_the_workspace(self, two):
        index = ProjectIndex(str(two), focus=str(two / "repo" / "analytics"))
        link = self.link(index, ["run"], str(two / "repo" / "other"))
        assert link["other_project"] is True and link["project_path"] == "repo/other"

    def test_what_the_project_is_called_where_it_is_not_found(self, two):
        index = ProjectIndex(str(two))
        link = self.link(index, ["run"], None, label="project_directory")
        assert link["category"] == "no_project" and "project_directory" in link["reason"]

    def test_a_command_is_cut_to_be_shown(self, index):
        assert len(self.link(index, ["run", "--select", "x" * 900])["command"]) == 500
