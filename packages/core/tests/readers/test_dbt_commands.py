"""A dbt command's project and the nodes it runs, from plain strings (task 10.3, S1).

The Airflow reader's DAG tests run all of this through DAG files. These tests call it as Phase
10's readers will, with the strings a Databricks ``dbt_task`` or a GitHub Actions step gives.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

from lineagepilot_core.readers.common.dbt_commands import (
    RESOURCE_TYPES_FOR_COMMAND,
    RUNS,
    SELECTABLE,
    Container,
    command_link,
    find_project,
    runs_of,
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
        assert rec["unknown_reasons"] == [
            "project path '/srv/x' matches no dbt project here; map it to one with path_map in "
            ".lineagepilot/lineage.yml"
        ]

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


def selected(index, command, select=(), exclude=(), selector=None, where=SHOP, **more) -> dict:
    rec = record()
    choice = index.manifest_for(where)
    select_nodes(rec, choice, command, list(select), list(exclude), selector, index, **more)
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
        rec = selected(index, "test", ["stg_orders", "stg_products"])
        assert rec["resolved_nodes"] == ["model.shop.stg_orders"]
        assert rec["notes"][-1] == "dbt test: linked to selected nodes that have at least one test"

    def test_a_singular_or_a_unit_test_is_a_test_too(self, index):
        """stg_payments has a singular test alone, and fct_revenue unit tests alone."""
        assert selected(index, "test", ["stg_payments", "fct_revenue"])["resolved_nodes"] == [
            "model.shop.fct_revenue.v1",
            "model.shop.fct_revenue.v2",
            "model.shop.stg_payments",
        ]

    def test_a_node_whose_tests_are_all_excluded_is_not_tested(self, index):
        kept = selected(index, "test", ["fct_revenue", "fct_orders"], ["test_type:unit"])
        assert kept["resolved_nodes"] == ["model.shop.fct_orders"]
        # An excluded node takes the tests it shares: stg_payments has no other
        shared = selected(index, "test", ["stg_payments", "stg_orders"], ["fct_orders"])
        assert shared["resolved_nodes"] == ["model.shop.stg_orders"]

    @pytest.mark.parametrize("command", ["run", "build", "seed", "snapshot"])
    def test_leaving_unit_tests_out_changes_nothing_that_is_built(self, index, command):
        """LP-9329: the flag most CI uses with ``test_type:``, which made the command unknown."""
        without = selected(index, command, exclude=["test_type:unit"])
        assert without["resolved_nodes"] == selected(index, command)["resolved_nodes"]
        assert without["resolved_nodes"] and without["unknown_reasons"] == []

    @pytest.mark.parametrize("command", ["test", "build"])
    def test_tests_selected_without_their_nodes_are_read_as_those_nodes(self, index, command):
        """``dbt test -s test_type:unit`` selects no model, and tests three, one in two versions."""
        rec = selected(index, command, ["test_type:unit"])
        assert rec["resolved_nodes"] == [
            "model.shop.customer_ltv",
            "model.shop.fct_orders",
            "model.shop.fct_revenue.v1",
            "model.shop.fct_revenue.v2",
        ]
        note = "selects tests without the nodes they test: linked to those nodes"
        assert rec["notes"][-1] == note
        one = selected(index, command, ["fct_orders,test_type:unit"])
        assert one["resolved_nodes"] == ["model.shop.fct_orders"]
        named = selected(index, command, ["assert_every_customer_has_ltv"])
        assert named["resolved_nodes"] == ["model.shop.customer_ltv", "model.shop.dim_customers"]
        # One that is selected with a node it tests leads to no other
        assert note not in selected(index, command, ["fct_orders"])["notes"]
        both = selected(index, "build", ["fct_orders", "test_type:unit"])
        assert "model.shop.customer_ltv" in both["resolved_nodes"]
        assert "model.shop.stg_payments" not in both["resolved_nodes"]

    def test_a_node_is_tested_by_the_tests_its_indirect_selection_leaves(self, index):
        """stg_payments has one test, which tests fct_orders too (LP-ishc)."""

        def tested(*chosen, **more):
            return selected(index, "test", chosen, **more)["resolved_nodes"]

        payments, orders = "model.shop.stg_payments", "model.shop.fct_orders"
        assert tested("stg_payments") == tested("stg_payments", indirect="eager") == [payments]
        assert tested("stg_payments", indirect="cautious") == []
        assert tested("stg_payments", "fct_orders", indirect="cautious") == [orders, payments]
        assert tested("fct_orders", indirect="empty") == []
        rec = selected(index, "test", ["fct_orders"], indirect="buildable")
        assert "which tests it selects: --indirect-selection buildable" in rec["notes"]

    @pytest.mark.parametrize("kind", ["eager", "cautious", "buildable", "empty"])
    def test_it_changes_nothing_that_is_built(self, index, kind):
        for command in ("build", "run"):
            usual = selected(index, command, ["+fct_orders"], ["stg_payments"])
            rec = selected(index, command, ["+fct_orders"], ["stg_payments"], indirect=kind)
            assert rec["resolved_nodes"] == usual["resolved_nodes"] != []

    def test_a_command_that_runs_no_test_does_not_follow_one(self, index):
        rec = selected(index, "run", ["test_type:unit"])
        assert rec["resolved_nodes"] == [] and rec["unknown_reasons"] == []

    def test_a_command_that_runs_no_node(self, index):
        rec = selected(index, "deps")
        assert rec["resolved_nodes"] == rec["resolved_models"] == []
        assert rec["manifest"]["kind"] == "target"

    def test_retry_runs_what_failed_which_a_scan_does_not_know(self, index):
        """It was read as a command that runs no node, in silence (LP-pvr6)."""
        rec = selected(index, "retry")
        assert rec["categories"] == ["unsupported_selector"] and rec["resolved_nodes"] is None
        assert rec["unknown_reasons"][0].startswith("dbt retry runs again what failed, or was ")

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

    @pytest.mark.parametrize(
        "argv",
        [
            ["run", "-s", "no_such_model+"],
            ["build", "-s", "tag:gone", "path:models/gone"],
            ["test", "-s", "no_such_model"],
            ["run", "-s", "no_such_model", "--exclude", "stg_orders"],
            ["run", "-s", "source:raw"],  # a source, which no command runs
        ],
    )
    def test_a_selection_that_matches_nothing_is_said_so(self, index, argv):
        """As Airflow's and Dagster's linkers say it (LP-2stu): a model may be renamed, or be
        disabled in this manifest and switched on by a variable where the command runs."""
        link = self.link(index, argv)
        assert (link["status"], link["resolved_nodes"]) == ("unknown", None)
        assert link["category"] == "selects_nothing"
        chosen = " ".join(a for a in argv[2:] if a not in ("--exclude", "stg_orders"))
        assert link["reason"].startswith(f"{chosen} matches nothing dbt runs in this manifest: ")

    @pytest.mark.parametrize(
        "argv",
        [
            ["seed", "-s", "stg_orders"],  # a model, which dbt seed does not run
            ["test", "-s", "stg_products"],  # a model with no test
            ["run", "-s", "test_type:unit"],
            ["run", "-s", "stg_orders", "--exclude", "stg_orders"],
            ["run", "--exclude", "path:models"],
            ["deps"],
            ["ls", "-s", "no_such_model"],  # runs no node, whatever it selects
        ],
    )
    def test_a_command_that_runs_nothing_is_not_an_unknown(self, index, argv):
        link = self.link(index, argv)
        assert (link["status"], link["resolved_nodes"]) == ("resolved", [])

    def test_a_retry_of_what_the_task_itself_runs_adds_nothing(self, index):
        """What it runs again is already the task's. Not so after a command that runs no node, or
        one of another project."""
        ran: set[str] = set()
        self.link(index, ["deps"], ran=ran)
        self.link(index, ["build"], MINI, ran=ran)
        link = self.link(index, ["retry"], ran=ran)
        assert (link["status"], link["category"]) == ("unknown", "unsupported_selector")
        self.link(index, ["build"], ran=ran)
        assert ran == {"dbt/mini", "dbt/shop"}
        link = self.link(index, ["retry"], ran=ran)
        assert (link["status"], link["resolved_nodes"]) == ("resolved", [])
        assert link["notes"][-1] == "dbt retry: linked by the task's earlier dbt commands"

    def test_a_yaml_selector_that_matches_nothing(self, shop_selector):
        link = self.link(shop_selector, ["run", "--selector", "gone"], None)
        assert link["category"] == "selects_nothing"
        assert link["reason"].startswith("gone matches nothing dbt runs in this manifest: ")

    @pytest.fixture
    def shop_selector(self, tmp_path):
        """The shop, with a YAML selector that matches nothing."""
        raw = json.loads((Path(SHOP) / "target" / "manifest.json").read_text(encoding="utf-8"))
        raw["selectors"] = {"gone": {"definition": {"method": "tag", "value": "gone"}}}
        (project(tmp_path.resolve(), "shop") / "target").mkdir()
        manifest = tmp_path.resolve() / "shop" / "target" / "manifest.json"
        manifest.write_text(json.dumps(raw), encoding="utf-8")
        return ProjectIndex(str(tmp_path.resolve()))

    @pytest.fixture
    def flagged(self, tmp_path):
        """The shop, with what its ``dbt_project.yml`` sets under ``flags:``."""

        def build(written: str, version: str | None = None) -> ProjectIndex:
            root = tmp_path.resolve() / "shop"
            (root / "target").mkdir(parents=True)
            (root / "dbt_project.yml").write_text(f"name: shop\n{written}", encoding="utf-8")
            raw = json.loads((Path(SHOP) / "target" / "manifest.json").read_text("utf-8"))
            if version is not None:
                raw["metadata"]["dbt_version"] = version
            raw["selectors"]["alone"] = {
                "name": "alone",
                "definition": {
                    "method": "fqn",
                    "value": "fct_orders",
                    "indirect_selection": "empty",
                },
            }
            (root / "target" / "manifest.json").write_text(json.dumps(raw), encoding="utf-8")
            return ProjectIndex(str(tmp_path.resolve()))

        return build

    def test_the_project_says_which_tests_unless_the_command_does(self, flagged):
        """LP-ishc: a flag, then the environment, then the project, as dbt reads it."""
        index = flagged("flags: {indirect_selection: cautious}\n")
        link = self.link(index, ["test", "-s", "stg_payments"], None)
        assert (link["status"], link["resolved_nodes"]) == ("resolved", [])
        note = "which tests it selects: --indirect-selection cautious, in dbt_project.yml"
        assert note in link["notes"]
        link = self.link(
            index, ["test", "-s", "stg_payments", "--indirect-selection", "EAGER"], None
        )
        assert link["resolved_nodes"] == ["model.shop.stg_payments"]
        assert "which tests it selects: --indirect-selection eager" in link["notes"]
        # A command that runs no test says nothing of it
        link = self.link(index, ["run", "-s", "stg_payments"], None)
        assert link["resolved_nodes"] == ["model.shop.stg_payments"]
        assert not any("indirect" in note for note in link["notes"])

    def test_fusion_does_not_read_the_projects(self, flagged):
        """dbt Fusion takes no kind from ``flags:`` in dbt_project.yml (2.0.9, LP-7747)."""
        index = flagged("flags: {indirect_selection: cautious}\n", version="2.0.9")
        link = self.link(index, ["test", "-s", "stg_payments"], None)
        assert link["resolved_nodes"] == ["model.shop.stg_payments"]
        note = (
            "dbt_project.yml's flags: set indirect_selection: cautious, which dbt Fusion does "
            "not read (2.0.9)"
        )
        assert note in link["notes"]
        link = self.link(
            index, ["test", "-s", "stg_payments", "--indirect-selection", "cautious"], None
        )
        assert link["resolved_nodes"] == [] and note not in link["notes"]

    @pytest.mark.parametrize("version, eager", [("2.0.9", True), ("1.12.6", False)])
    def test_the_commands_kind_and_a_selectors_own(self, flagged, version, eager):
        """dbt Fusion takes the command's over the selector's, and dbt Core does not (LP-7747)."""
        index = flagged("", version=version)
        link = self.link(index, ["test", "--selector", "alone"], None)
        assert link["resolved_nodes"] == []
        link = self.link(
            index, ["test", "--selector", "alone", "--indirect-selection", "eager"], None
        )
        assert link["resolved_nodes"] == (["model.shop.fct_orders"] if eager else [])

    @pytest.mark.parametrize(
        "written",
        [
            "flags: {indirect_selection: 3}\n",  # dbt then ignores them all
            "flags: [indirect_selection]\n",
            "flags: {other: 1}\nvars: {indirect_selection: cautious}\n",
            "flags: {indirect_selection: cautious\n",  # not YAML
            "- indirect_selection\n",
        ],
    )
    def test_a_project_that_says_nothing_dbt_reads(self, flagged, written):
        link = self.link(flagged(written), ["test", "-s", "stg_payments"], None)
        assert link["resolved_nodes"] == ["model.shop.stg_payments"]

    @pytest.mark.parametrize("written", ["Cautious", "'{{ env_var(\"X\") }}'"])
    def test_a_project_that_says_what_dbt_fails_on(self, flagged, written):
        index = flagged(f"flags: {{indirect_selection: {written}}}\n")
        link = self.link(index, ["test"], None)
        assert link["category"] == "unsupported_selector"
        assert "invalid indirect selection" in link["reason"]

    def test_which_tests_a_command_selects_may_be_unknown(self, index):
        link = self.link(index, ["test", "-s", "fct_orders", "--indirect-selection", "$MODE"])
        assert (link["status"], link["category"]) == ("unknown", "not_literal")
        assert link["reason"] == "shell variable in --indirect-selection: $MODE"
        link = self.link(index, ["run", "-s", "fct_orders", "--indirect-selection", "$MODE"])
        assert link["resolved_nodes"] == ["model.shop.fct_orders"]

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


class TestTheDefaultSelector:
    """A command that selects nothing, in a project whose ``selectors.yml`` marks a selector
    ``default: true``: dbt runs that one, and not every node (LP-66uw)."""

    USUAL = "selectors:\n  - name: usual\n    default: true\n    definition: {definition}\n"
    ORDERS = USUAL.format(definition="fct_orders")

    @pytest.fixture
    def shop(self, tmp_path):
        """The shop with a ``selectors.yml``, and the manifest dbt writes of it, or none."""

        def build(
            written: str | None, default=None, definition="fct_orders", manifest=True, version=None
        ):
            root = tmp_path.resolve() / "shop"
            (root / "target").mkdir(parents=True)
            (root / "models").mkdir()
            (root / "dbt_project.yml").write_text("name: shop\n", encoding="utf-8")
            for name in ("fct_orders", "stg_orders"):
                (root / "models" / f"{name}.sql").write_text("select 1 as id", encoding="utf-8")
            if written is not None:
                (root / "selectors.yml").write_text(written, encoding="utf-8")
            if manifest:
                raw = json.loads((Path(SHOP) / "target" / "manifest.json").read_text("utf-8"))
                if default is not None:
                    raw["selectors"]["usual"] = {
                        "name": "usual",
                        "default": default,
                        "definition": definition,
                    }
                if version is not None:
                    raw["metadata"]["dbt_version"] = version
                    raw["selectors"]["usual"].pop("default", None)
                made = root / "target" / "manifest.json"
                made.write_text(json.dumps(raw), encoding="utf-8")
            return ProjectIndex(str(tmp_path.resolve()))

        return build

    def link(self, index, *argv):
        invocation = parse_dbt_argv(list(argv), None)
        return command_link(invocation, index, file="x.yml", line=3, text=" ".join(argv))

    @pytest.mark.parametrize("command", ["run", "build", "test"])
    def test_is_what_runs(self, shop, command):
        link = self.link(shop(self.ORDERS, True), command)
        assert (link["status"], link["resolved_nodes"]) == ("resolved", ["model.shop.fct_orders"])
        assert link["default_selector"] == "usual" and link["selector"] is None
        assert "nothing selected: dbt runs the default selector, 'usual'" in link["notes"]

    def test_is_not_what_runs_where_the_command_says(self, shop):
        index = shop(self.ORDERS, True)
        every = self.link(index, "run", "--select", "fqn:*")["resolved_nodes"]
        assert len(every) > 10
        for argv, runs in (
            (["--select", "stg_orders"], ["model.shop.stg_orders"]),
            (["--exclude", "stg_orders"], [i for i in every if i != "model.shop.stg_orders"]),
            (["--selector", "usual", "--select", "stg_orders"], None),
        ):
            link = self.link(index, "run", *argv)
            assert link["status"] == "resolved" and "default_selector" not in link
            assert not any("default selector" in note for note in link["notes"])
            assert runs is None or link["resolved_nodes"] == runs

    def test_of_a_command_that_runs_none_of_it(self, shop):
        link = self.link(shop(self.ORDERS, True), "seed")
        assert (link["status"], link["resolved_nodes"]) == ("resolved", [])

    def test_that_matches_nothing_is_said_so(self, shop):
        index = shop(self.USUAL.format(definition="gone"), True, "gone")
        link = self.link(index, "run")
        assert link["category"] == "selects_nothing"
        assert link["reason"].startswith("usual matches nothing dbt runs in this manifest: ")
        link = self.link(index, "run", "--exclude", "path:models")
        assert (link["status"], link["resolved_nodes"]) == ("resolved", [])

    @pytest.mark.parametrize(
        "version, written, status",
        [
            ("2.0.9", ORDERS, "resolved"),
            ("2.0.9", ORDERS.replace("true", "'{{ x }}'"), "unknown"),
            ("1.12.6", ORDERS, "unknown"),  # a manifest from before it was marked
        ],
    )
    def test_fusion_leaves_it_out_of_its_manifest(self, shop, version, written, status):
        """And runs it all the same (dbt 2.0.9)."""
        link = self.link(shop(written, True, version=version), "run")
        assert link["status"] == status
        assert status == "unknown" or link["resolved_nodes"] == ["model.shop.fct_orders"]

    def test_fusion_with_no_default_runs_every_node(self, shop):
        index = shop(self.ORDERS.replace("true", "false"), True, version="2.0.9")
        assert len(self.link(index, "run")["resolved_nodes"]) > 10

    @pytest.mark.parametrize("default", [True, False])
    def test_that_depends_on_the_target_is_unknown(self, shop, default):
        """dbt's documentation marks a default for production alone so. The manifest has what it was
        for its own target."""
        written = self.ORDERS.replace("true", "\"{{ target.name == 'prod' | as_bool }}\"")
        index = shop(written, default)
        link = self.link(index, "run")
        assert (link["status"], link["category"]) == ("unknown", "unsupported_selector")
        assert "'usual' when nothing is selected is known only when the command" in link["reason"]
        assert "target.name == 'prod'" in link["reason"]
        assert self.link(index, "run", "-s", "stg_orders")["status"] == "resolved"
        assert self.link(index, "deps")["status"] == "resolved"

    @pytest.mark.parametrize(
        "written, default, words",
        [
            (ORDERS, None, "the manifest has none while selectors.yml has 'usual'"),
            (ORDERS, False, "the manifest has none while selectors.yml has 'usual'"),
            (ORDERS.replace("true", "false"), True, "has 'usual' while selectors.yml has none"),
            (ORDERS.replace("usual", "other"), True, "has 'usual' while selectors.yml has 'other'"),
            ("", True, "has 'usual' while selectors.yml has none"),
            (None, True, "has 'usual' while selectors.yml has none"),
        ],
    )
    def test_the_manifest_may_be_from_before_it(self, shop, written, default, words):
        """dbt runs by ``selectors.yml``. Parsing partially, as it does by default, it leaves the
        selectors in the manifest as they were when nothing else changed (dbt 1.9.10, 1.12.6)."""
        index = shop(written, default)
        link = self.link(index, "build")
        assert (link["status"], link["category"]) == ("unknown", "unsupported_selector")
        assert words in link["reason"] and "dbt parse --no-partial-parse" in link["reason"]
        assert self.link(index, "build", "-s", "stg_orders")["status"] == "resolved"

    @pytest.mark.parametrize(
        "written", ["selectors: [a\n", "- default\n", "selectors: [default]\n"]
    )
    def test_a_selectors_file_that_cannot_be_read(self, shop, written):
        """The manifest is then all there is to go by, and without one it is not known."""
        link = self.link(shop(written, True), "run")
        assert link["resolved_nodes"] == ["model.shop.fct_orders"]

    @pytest.mark.parametrize(
        "written, words",
        [
            (
                USUAL.format(definition="\"{{ var('m') }}\""),
                "YAML selector 'usual' is defined in Jinja, which dbt renders",
            ),
            (
                "selectors:\n  - name: usual\n    default: true\n",
                "dbt runs the default selector, 'usual', and a stand-in manifest",
            ),
            (ORDERS.replace("true", "'{{ x }}'"), "is known only when the command runs"),
            ("selectors: [a\n", "selectors.yml cannot be read"),
            ("- default\n", "selectors.yml cannot be read"),
            ("selectors:\n", "selectors.yml cannot be read"),
            # An ID of its own: pytest puts it in the environment, where Windows has a limit
            pytest.param("# " + "x" * 1_000_000, "selectors.yml cannot be read", id="too large"),
        ],
    )
    def test_a_stand_in_manifest_does_not_have_it(self, shop, written, words):
        index = shop(written, manifest=False)
        link = self.link(index, "run")
        assert (link["status"], link["category"]) == ("unknown", "unsupported_selector")
        assert words in link["reason"] and link["manifest"]["kind"] == "stand_in"
        assert self.link(index, "run", "-s", "stg_orders")["resolved_nodes"] == [
            "model.shop.stg_orders"
        ]

    @pytest.mark.parametrize("command", ["run", "build"])  # the shop here has no tests
    def test_a_stand_in_manifest_has_it(self, shop, command):
        """Read from ``selectors.yml`` as dbt reads it, when it has no Jinja (LP-t2zz)."""
        link = self.link(shop(self.ORDERS, manifest=False), command)
        assert (link["status"], link["resolved_nodes"]) == ("resolved", ["model.shop.fct_orders"])
        assert link["default_selector"] == "usual" and link["manifest"]["kind"] == "stand_in"

    @pytest.mark.parametrize(
        "written", [None, "", "# default: true\n", ORDERS.replace("true", "false"), "selectors: []"]
    )
    def test_a_stand_in_for_a_project_without_one(self, shop, written):
        link = self.link(shop(written, manifest=False), "run")
        assert link["resolved_nodes"] == ["model.shop.fct_orders", "model.shop.stg_orders"]

    def test_a_selectors_file_outside_the_workspace_is_not_read(self, shop, tmp_path):
        index = shop(None, manifest=False)
        outside = tmp_path / "shop" / "selectors.yml"
        try:
            outside.symlink_to(tmp_path.parent / "elsewhere.yml")
        except OSError:
            pytest.skip("no symbolic links here")
        (tmp_path.parent / "elsewhere.yml").write_text(self.ORDERS, encoding="utf-8")
        link = self.link(index, "run")
        assert "selectors.yml cannot be read" in link["reason"]


class TestASelectorThatNamesAnother:
    """In a manifest of dbt 1.12 or later, a command follows the children of what it runs of the
    selector that is named (LP-9xqb). What dbt itself picks is in the engine's recorded cases."""

    def link(self, tmp_path, *argv, version="1.12.6"):
        root = tmp_path.resolve() / "shop"
        (root / "target").mkdir(parents=True)
        (root / "dbt_project.yml").write_text("name: shop\n", encoding="utf-8")
        raw = json.loads((Path(SHOP) / "target" / "manifest.json").read_text("utf-8"))
        raw["metadata"]["dbt_version"] = version
        for name, definition in {
            "orders": "fct_orders",
            "below": {"method": "selector", "value": "orders", "children": True},
            "raw": "source:raw",
            "raw_below": {"method": "selector", "value": "raw", "children": True},
        }.items():
            raw["selectors"][name] = {"name": name, "definition": definition}
        (root / "target" / "manifest.json").write_text(json.dumps(raw), encoding="utf-8")
        index = ProjectIndex(str(tmp_path.resolve()))
        invocation = parse_dbt_argv(list(argv), None)
        return command_link(invocation, index, file="x.yml", line=3, text=" ".join(argv))

    @pytest.mark.parametrize("command", ["run", "build"])
    def test_links_to_the_children_it_runs(self, tmp_path, command):
        link = self.link(tmp_path, command, "--selector", "below")
        assert link["status"] == "resolved"
        assert "model.shop.fct_orders" in link["resolved_nodes"]
        assert "model.shop.customer_ltv" in link["resolved_nodes"]

    def test_dbt_test_links_to_the_one_that_is_named(self, tmp_path):
        link = self.link(tmp_path, "test", "--selector", "below")
        assert link["resolved_nodes"] == ["model.shop.fct_orders"]
        assert any("only what the command runs of that selector" in n for n in link["notes"])

    @pytest.mark.parametrize("command", ["run", "build", "test"])
    def test_the_children_of_sources_run_nothing_and_the_link_says_why(self, tmp_path, command):
        link = self.link(tmp_path, command, "--selector", "raw_below")
        assert (link["status"], link["resolved_nodes"]) == ("resolved", [])
        assert any(n.startswith("'selector:raw': dbt 1.12 follows") for n in link["notes"])

    def test_before_1_12_it_is_the_other_alone(self, tmp_path):
        link = self.link(tmp_path, "run", "--selector", "below", version="1.11.17")
        assert link["resolved_nodes"] == ["model.shop.fct_orders"]

    def test_a_build_cut_to_tests_follows_what_dbt_test_follows(self, tmp_path):
        """The types a command runs are what dbt 1.12 keeps of the named selector (LP-tsrw)."""
        cut = ["build", "--resource-type", "test", "--selector", "below"]
        built = self.link(tmp_path / "build", *cut)
        tested = self.link(tmp_path / "test", "test", "--selector", "below")
        assert built["resolved_nodes"] == tested["resolved_nodes"] == ["model.shop.fct_orders"]


class TestSelectorsYmlOverTheManifest:
    """dbt runs ``--selector`` by ``selectors.yml``, and its partial parse leaves the manifest's
    copy as it was when nothing else changed (dbt 1.12.6). A link follows the file, as dbt does,
    and says so where the two select otherwise (LP-pwr6)."""

    FINANCE = "  - name: finance_and_children\n    definition:\n      method: fqn\n"
    ORDERS = "  - name: cautious_orders\n    definition:\n      method: fqn\n"
    SAID = "dbt runs it by selectors.yml, and so does this, where the manifest"

    @pytest.fixture
    def shop(self, tmp_path):
        """The shop, as dbt parsed it, with its ``selectors.yml`` changed since."""

        def build(old: str = "", new: str = "", version: str | None = None, inline=False):
            root = tmp_path.resolve() / "shop"
            if not root.exists():
                shutil.copytree(SHOP, root)
            path = root / "selectors.yml"
            written = path.read_text(encoding="utf-8")
            assert not old or written.count(old) == 1
            path.write_text(written.replace(old, new) if old else written + new, encoding="utf-8")
            if version is not None:
                made = root / "target" / "manifest.json"
                raw = json.loads(made.read_text(encoding="utf-8"))
                raw["metadata"]["dbt_version"] = version
                if inline:  # as dbt before 1.12 writes a part that names another
                    union = raw["selectors"]["cautious_orders_and_products"]["definition"]
                    union["union"][0] = raw["selectors"]["cautious_orders"]["definition"]
                made.write_text(json.dumps(raw), encoding="utf-8")
            return ProjectIndex(str(tmp_path.resolve()))

        return build

    def link(self, index, *argv):
        invocation = parse_dbt_argv(list(argv), None)
        return command_link(invocation, index, file="x.yml", line=3, text=" ".join(argv))

    def said(self, link):
        return [note for note in link["notes"] if self.SAID in note]

    @pytest.mark.parametrize(
        "name",
        sorted(json.loads((FIXTURES / "dbt/shop/target/manifest.json").read_text())["selectors"]),
    )
    def test_in_step_it_says_nothing(self, shop, name):
        """dbt writes a string definition as a mapping, which selects the same."""
        assert self.said(self.link(shop(), "build", "--selector", name)) == []

    def test_a_changed_definition_is_followed_and_said(self, shop):
        index = shop(
            self.FINANCE + "      value: fct_orders\n", self.FINANCE + "      value: stg_orders\n"
        )
        link = self.link(index, "run", "--selector", "finance_and_children")
        assert (
            link["resolved_nodes"] == self.link(index, "run", "-s", "stg_orders+")["resolved_nodes"]
        )
        assert self.said(link) == [
            f"YAML selector 'finance_and_children': {self.SAID} selects otherwise, as dbt leaves "
            "it when nothing else changed: run dbt parse --no-partial-parse"
        ]

    def test_one_written_otherwise_that_selects_the_same_says_nothing(self, shop):
        new = "  - name: finance_and_children\n    definition: fct_orders+\n#"
        index = shop(self.FINANCE, new)
        link = self.link(index, "run", "--selector", "finance_and_children")
        assert link["status"] == "resolved" and self.said(link) == []

    def test_only_the_one_that_changed_is_named(self, shop):
        index = shop(
            self.ORDERS + "      value: fct_orders\n", self.ORDERS + "      value: stg_orders\n"
        )
        link = self.link(index, "run", "--selector", "cautious_orders_and_products")
        assert "model.shop.stg_orders" in link["resolved_nodes"]
        assert [n.split(":")[0] for n in self.said(link)] == ["YAML selector 'cautious_orders'"]

    def test_before_1_12_the_manifest_has_the_one_named_in_its_place(self, shop):
        """And dbt puts it there from selectors.yml when the command runs."""
        index = shop(version="1.9.10", inline=True)
        link = self.link(index, "run", "--selector", "cautious_orders_and_products")
        assert link["status"] == "resolved" and self.said(link) == []

    def test_before_1_12_the_one_that_names_a_changed_one_changed_too(self, shop):
        shop(version="1.9.10", inline=True)
        index = shop(
            self.ORDERS + "      value: fct_orders\n", self.ORDERS + "      value: stg_orders\n"
        )
        link = self.link(index, "run", "--selector", "cautious_orders_and_products")
        assert "model.shop.stg_orders" in link["resolved_nodes"]
        assert {n.split(":")[0] for n in self.said(link)} == {
            "YAML selector 'cautious_orders'",
            "YAML selector 'cautious_orders_and_products'",
        }

    def test_one_only_the_manifest_has_is_unknown(self, shop):
        index = shop(self.FINANCE, "  - name: gone\n    definition:\n      method: fqn\n")
        link = self.link(index, "run", "--selector", "finance_and_children")
        assert (link["status"], link["category"]) == ("unknown", "unsupported_selector")
        assert "is in the manifest and not in selectors.yml, which dbt runs by" in link["reason"]
        assert "dbt parse --no-partial-parse" in link["reason"]
        link = self.link(index, "run", "-s", "selector:finance_and_*")
        assert "'finance_and_*' not found in selectors.yml" in link["reason"]

    def test_one_only_the_file_has_is_followed_and_said(self, shop):
        index = shop(new="  - name: fresh\n    definition: stg_orders\n")
        link = self.link(index, "run", "--selector", "fresh")
        assert link["resolved_nodes"] == ["model.shop.stg_orders"]
        assert self.said(link) == [
            f"YAML selector 'fresh': {self.SAID} does not have it, as dbt leaves it when nothing "
            "else changed: run dbt parse --no-partial-parse"
        ]
        link = self.link(index, "run", "-s", "selector:fresh")
        assert link["resolved_nodes"] == ["model.shop.stg_orders"] and self.said(link)

    def test_one_in_jinja_is_the_manifests_as_dbt_rendered_it(self, shop):
        before = self.link(shop(), "run", "--selector", "finance_and_children")
        jinja = self.FINANCE + "      value: \"{{ var('m', 'fct_orders') }}\"\n"
        index = shop(self.FINANCE + "      value: fct_orders\n", jinja)
        link = self.link(index, "run", "--selector", "finance_and_children")
        assert link["resolved_nodes"] == before["resolved_nodes"] and self.said(link) == []

    def test_one_in_jinja_the_manifest_does_not_have_is_unknown(self, shop):
        index = shop(new="  - name: fresh\n    definition: \"{{ var('m') }}\"\n")
        link = self.link(index, "run", "--selector", "fresh")
        assert (link["status"], link["category"]) == ("unknown", "unsupported_selector")
        assert "'fresh' is defined in Jinja in selectors.yml" in link["reason"]

    @pytest.mark.parametrize("written", ["selectors: [a\n", "selectors: [default]\n", "{}\n"])
    def test_a_file_that_cannot_be_read_leaves_the_manifest(self, shop, tmp_path, written):
        shop()
        (tmp_path.resolve() / "shop" / "selectors.yml").write_text(written, encoding="utf-8")
        link = self.link(
            ProjectIndex(str(tmp_path.resolve())), "run", "--selector", "finance_and_children"
        )
        assert link["status"] == "resolved" and self.said(link) == []


class TestResourceTypes:
    """``--resource-type`` and ``--exclude-resource-type`` cut what dbt build and dbt test run
    (LP-tsrw): a node is linked when it is built, or when one of its tests runs."""

    @pytest.mark.parametrize(
        ("command", "given", "left_out", "runs"),
        [
            ("build", [], [], RUNS["build"]),
            ("build", ["test"], [], ("test",)),
            ("build", ["test", "model"], [], ("model", "test")),
            ("build", ["all"], [], RUNS["build"]),
            (
                "build",
                ["default"],
                ["test", "unit_test"],
                tuple(RUNS["build"][:3]) + RUNS["build"][5:],
            ),
            ("build", [], ["model"], tuple(t for t in RUNS["build"] if t != "model")),
            ("build", ["source", "analysis"], [], ()),
            ("test", [], [], ("test", "unit_test")),
            ("test", ["unit_test"], [], ("unit_test",)),
            ("test", [], ["unit_test"], ("test",)),
            ("test", ["model"], [], ()),
            ("run", ["test"], ["model"], ("model",)),
            ("seed", ["model"], [], ("seed",)),
        ],
    )
    def test_the_types_a_command_runs(self, command, given, left_out, runs):
        assert runs_of(command, given, left_out) == runs

    def test_a_build_of_tests_alone_links_the_nodes_it_tests(self, index):
        rec = selected(index, "build", ["stg_orders", "stg_products"], resource_types=["test"])
        assert rec["resolved_nodes"] == ["model.shop.stg_orders"]
        assert "--resource-type test: it runs test" in rec["notes"]
        assert (
            "linked to the selected nodes of a type it does not run that have at least one test "
            "it runs"
        ) in rec["notes"]

    def test_a_build_without_models_builds_none(self, index):
        rec = selected(
            index,
            "build",
            ["stg_products", "country_codes"],
            exclude_resource_types=["model"],
        )
        assert rec["resolved_nodes"] == ["seed.shop.country_codes"]

    def test_a_build_of_seeds_runs_no_model(self, index):
        rec = selected(index, "build", ["stg_orders", "country_codes"], resource_types=["seed"])
        assert rec["resolved_nodes"] == ["seed.shop.country_codes"]

    def test_a_test_of_unit_tests_alone(self, index):
        chosen = ["stg_orders", "fct_orders", "fct_revenue"]
        rec = selected(index, "test", chosen, resource_types=["unit_test"])
        assert rec["resolved_nodes"] == [
            "model.shop.fct_orders",
            "model.shop.fct_revenue.v1",
            "model.shop.fct_revenue.v2",
        ]
        data = selected(index, "test", chosen, exclude_resource_types=["unit_test"])
        assert data["resolved_nodes"] == ["model.shop.fct_orders", "model.shop.stg_orders"]

    def test_tests_selected_alone_are_cut_too(self, index):
        """``test_type:unit`` selects unit tests without their nodes: with only data tests run,
        they lead to none."""
        rec = selected(index, "build", ["test_type:unit"], resource_types=["test"])
        assert rec["resolved_nodes"] == []

    def test_a_build_of_what_makes_no_node_runs_none(self, index):
        rec = selected(index, "build", ["stg_orders"], resource_types=["exposure"])
        assert rec["resolved_nodes"] == [] and rec["unknown_reasons"] == []
        assert "--resource-type exposure: it runs exposure" in rec["notes"]

    @pytest.mark.parametrize(
        "argv",
        [
            ["build", "--resource-type", "test", "-s", "stg_products"],
            ["build", "-s", "stg_products", "--exclude-resource-type", "model", "seed", "snapshot"],
            ["test", "--resource-types", "unit_test", "-s", "stg_orders"],
            ["build", "--resource-type=test", "--resource-type=unit_test", "-s", "stg_products"],
        ],
    )
    def test_a_command_links_to_nothing_it_does_not_run(self, index, argv):
        """The issue's cases: each linked to the model, which none of them runs or tests."""
        link = TestCommandLink().link(index, argv)
        assert (link["status"], link["resolved_nodes"]) == ("resolved", [])

    @pytest.mark.parametrize(
        ("argv", "category"),
        [
            (["build", "--resource-type", "$TYPES", "-s", "stg_orders"], "not_literal"),
            (["build", "--exclude-resource-type", "{{ params.t }}", "-s", "a"], "jinja"),
            (["test", "--resource-type", "tests", "-s", "stg_orders"], "unsupported_selector"),
        ],
    )
    def test_types_that_cannot_be_told_are_unknown(self, index, argv, category):
        link = TestCommandLink().link(index, argv)
        assert (link["status"], link["category"]) == ("unknown", category)

    def test_a_command_that_takes_none_is_read_as_before(self, index):
        link = TestCommandLink().link(index, ["run", "--resource-type", "$X", "-s", "stg_orders"])
        assert (link["status"], link["resolved_nodes"]) == ("resolved", ["model.shop.stg_orders"])
