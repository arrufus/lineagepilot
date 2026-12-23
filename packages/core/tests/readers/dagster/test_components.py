"""A dg project's dbt components, read and linked (task 8.3): DbtProjectComponent in defs.yaml."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from support import copy_impact_shop

from lineagepilot_core.analysis.impact import impact
from lineagepilot_core.graph.model import (
    DAGSTER,
    Confidence,
    EdgeKind,
    MetadataGraph,
    NodeKind,
    Origin,
)
from lineagepilot_core.indexer import index_project
from lineagepilot_core.parsers import safe_yaml
from lineagepilot_core.readers.common import evaluator
from lineagepilot_core.readers.dagster import components
from lineagepilot_core.readers.dagster.keys import KeyRule
from lineagepilot_core.readers.dagster.projects import read_tables
from lineagepilot_core.readers.dagster.reader import DagsterReader
from lineagepilot_core.readers.views import pipelines_view

READER = DagsterReader()
S = "model.impact_shop"
PYPROJECT = (
    '[project]\nname = "orch"\n\n[tool.dg]\ndirectory_type = "project"\n\n'
    '[tool.dg.project]\nroot_module = "orch"\n'
)
DEFS = "orchestration/src/orch/defs"


def write(root: Path, relative: str, text: str) -> Path:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


def component(project: str = "{{ project_root }}/../dbt", **attributes: str) -> str:
    lines = ["type: dagster_dbt.DbtProjectComponent", "attributes:", f'  project: "{project}"']
    lines += [f'  {key}: "{value}"' for key, value in attributes.items()]
    return "\n".join(lines) + "\n"


@pytest.fixture
def repo(tmp_path: Path) -> Path:
    """A repository with the impact shop in dbt/ and a dg project beside it, in orchestration/."""
    root = tmp_path / "repo"
    copy_impact_shop(root / "dbt")
    write(root, "orchestration/pyproject.toml", PYPROJECT)
    return root


def read(repo: Path) -> dict:
    return READER.read(repo / "dbt", repo, ["."], None)


def only(scan: dict, status: str = "resolved") -> dict:
    found = scan["definitions"] if status == "resolved" else scan["unknowns"]
    assert len(found) == 1, (scan["definitions"], scan["unknowns"], scan["problems"])
    return found[0]


class TestTheComponent:
    def test_its_project_and_selection(self, repo):
        write(repo, f"{DEFS}/analytics/defs.yaml", component(select="+orders"))
        found = only(read(repo))
        assert found["nodes"] == [f"{S}.orders", f"{S}.stg_orders"]
        assert (found["location"], found["name"], found["api"]) == (
            "orch",
            "analytics",
            "DbtProjectComponent",
        )
        assert (found["file"], found["line"]) == (f"{DEFS}/analytics/defs.yaml", 1)
        assert found["confidence"] == "inferred" and found["select"] == "+orders"

    def test_by_default_it_makes_an_asset_of_every_model_seed_and_snapshot(self, repo):
        write(repo, f"{DEFS}/dbt/defs.yaml", component())
        nodes = only(read(repo))["nodes"]
        assert f"{S}.orders" in nodes and "seed.impact_shop.raw_orders" in nodes
        assert not any(n.startswith(("source.", "test.", "semantic_model.")) for n in nodes)

    @pytest.mark.parametrize("selection", [{}, {"select": ""}])
    def test_dbt_s_default_selector_is_not_dagster_s(self, repo, selection):
        """LP-66uw: dagster-dbt picks the nodes from the manifest, and gives dbt what it picked."""
        write(repo, f"{DEFS}/dbt/defs.yaml", component(**selection))
        every = only(read(repo))["nodes"]
        selector = {"name": "usual", "default": True, "definition": "orders"}
        write(repo, "dbt/selectors.yml", json.dumps({"selectors": [selector]}))
        made = repo / "dbt" / "target" / "manifest.json"
        raw = json.loads(made.read_text(encoding="utf-8"))
        made.write_text(json.dumps({**raw, "selectors": {"usual": selector}}), encoding="utf-8")
        assert only(read(repo))["nodes"] == every != [f"{S}.orders"]

    def test_a_selector_that_names_another_is_an_unknown_since_dbt_1_12(self, repo):
        """LP-9xqb: dagster-dbt 0.29.29 gives dbt 1.12 no selectors to look the name up in, so
        Dagster does not load. Before, the manifest has the other's definition in its place."""
        write(repo, f"{DEFS}/dbt/defs.yaml", component(selector="below"))
        made = repo / "dbt" / "target" / "manifest.json"
        raw = json.loads(made.read_text(encoding="utf-8"))
        below = {"method": "selector", "value": "usual", "children": True}
        raw["selectors"] = {
            name: {"name": name, "definition": definition}
            for name, definition in (("usual", "orders"), ("below", below))
        }
        for version, status in (("1.11.17", "resolved"), ("1.12.6", "unknown")):
            raw["metadata"]["dbt_version"] = version
            made.write_text(json.dumps(raw), encoding="utf-8")
            found = only(read(repo), status)
            assert found["status"] == status
        assert "not a method that dagster-dbt can use" in found["reason"]

    def test_exclude_takes_away_from_the_selection(self, repo):
        write(repo, f"{DEFS}/dbt/defs.yaml", component(select="+orders", exclude="stg_orders"))
        assert only(read(repo))["nodes"] == [f"{S}.orders"]

    def test_several_selection_methods_are_a_union(self, repo):
        write(repo, f"{DEFS}/dbt/defs.yaml", component(select="orders customer_revenue"))
        assert only(read(repo))["nodes"] == [f"{S}.customer_revenue", f"{S}.orders"]

    @pytest.mark.parametrize(
        "project",
        ["../../../../../dbt", "{{ project_root }}/../dbt", "{{project_root}}/../dbt/"],
    )
    def test_the_project_path_relative_to_the_component(self, repo, project):
        write(repo, f"{DEFS}/dbt/defs.yaml", component(project, select="orders"))
        assert only(read(repo))["nodes"] == [f"{S}.orders"]

    def test_the_project_as_a_mapping(self, repo):
        text = (
            "type: dagster_dbt.DbtProjectComponent\nattributes:\n"
            "  project:\n    project_dir: ../../../../../dbt\n  select: orders\n"
        )
        write(repo, f"{DEFS}/dbt/defs.yaml", text)
        assert only(read(repo))["nodes"] == [f"{S}.orders"]

    def test_the_asset_keys_are_dagster_dbt_s_by_default(self, repo):
        write(repo, f"{DEFS}/dbt/defs.yaml", component(select="orders raw_orders"))
        assert only(read(repo))["keys"] == {
            f"{S}.orders": ["orders"],
            # The seed's config sets a schema
            "seed.impact_shop.raw_orders": ["raw", "raw_orders"],
        }

    def test_the_translation_s_key_template_and_prefix_set_the_keys(self, repo):
        text = component(select="orders") + (
            '  translation:\n    key: "dbt/{{ node.name }}"\n    key_prefix: [warehouse]\n'
        )
        write(repo, f"{DEFS}/dbt/defs.yaml", text)
        assert only(read(repo))["keys"] == {f"{S}.orders": ["warehouse", "dbt", "orders"]}

    def test_several_components_in_one_file_are_named_by_their_place(self, repo):
        text = (
            component(select="orders")
            + "---\ntype: dagster.SomeOtherComponent\n---\n"
            + component(select="customer_revenue")
        )
        write(repo, f"{DEFS}/dbt/defs.yaml", text)
        found = read(repo)["definitions"]
        assert [(d["name"], d["line"], d["nodes"]) for d in found] == [
            ("dbt[0]", 1, [f"{S}.orders"]),
            ("dbt[2]", 8, [f"{S}.customer_revenue"]),
        ]

    def test_other_components_are_not_dbt_s(self, repo):
        write(repo, f"{DEFS}/x/defs.yaml", "type: dagster.DefsFolderComponent\n")
        scan = read(repo)
        assert scan["definitions"] == scan["unknowns"] == [] and scan["problems"] == []


class TestCodeLocations:
    def test_the_code_location_name_wins_over_the_project_name(self, repo):
        write(
            repo, "orchestration/pyproject.toml", PYPROJECT + 'code_location_name = "analytics"\n'
        )
        write(repo, f"{DEFS}/dbt/defs.yaml", component(select="orders"))
        assert only(read(repo))["location"] == "analytics"

    def test_a_custom_defs_module(self, repo):
        write(repo, "orchestration/pyproject.toml", PYPROJECT + 'defs_module = "orch.pipelines"\n')
        write(repo, "orchestration/src/orch/pipelines/dbt/defs.yaml", component(select="orders"))
        assert only(read(repo))["name"] == "dbt"

    def test_a_project_without_src(self, repo):
        write(
            repo,
            "orchestration/orch/defs/dbt/defs.yaml",
            component("../../../../dbt", select="orders"),
        )
        assert only(read(repo))["name"] == "dbt"

    def test_a_component_in_no_dg_project_is_named_after_its_folder(self, repo):
        write(repo, "elsewhere/dbt_assets/defs.yaml", component("../../dbt", select="orders"))
        found = only(read(repo))
        assert (found["location"], found["name"]) == ("elsewhere/dbt_assets", "dbt_assets")
        assert found["in_dg_project"] is False

    def test_project_root_needs_a_dg_project(self, repo):
        write(repo, "elsewhere/x/defs.yaml", component())
        found = only(read(repo), "unknown")
        assert found["category"] == "jinja" and "needs a dg project" in found["reason"]


class TestUnknowns:
    @pytest.mark.parametrize(
        ("text", "category", "words"),
        [
            (component("{{ env.DBT_DIR }}"), "jinja", "holds a template"),
            (component(select="tag:{{ env.TAG }}"), "jinja", "select"),
            (component("../nowhere"), "no_project", "matches no dbt project"),
            ("type: dagster_dbt.DbtProjectComponent\n", "not_literal", "no attributes"),
            (
                "type: dagster_dbt.DbtProjectComponent\nattributes:\n  select: orders\n",
                "not_literal",
                "names no dbt project",
            ),
            (
                "type: dagster_dbt.DbtProjectComponent\nattributes:\n"
                "  project:\n    repo_url: https://example.com/x.git\n",
                "remote_manifest",
                "git repository",
            ),
            (
                component() + "  exclude: [a, b]\n",
                "not_literal",
                "exclude is not a string",
            ),
            (component(selector="nightly"), "unsupported_selector", "nightly"),
        ],
    )
    def test_what_cannot_be_read_is_an_unknown_at_the_component(self, repo, text, category, words):
        write(repo, f"{DEFS}/dbt/defs.yaml", text)
        found = only(read(repo), "unknown")
        assert found["category"] == category and words in found["reason"]
        assert (found["file"], found["line"]) == (f"{DEFS}/dbt/defs.yaml", 1)

    def test_a_component_for_another_dbt_project_is_left_to_it(self, repo):
        copy_impact_shop(repo / "other")
        write(repo, f"{DEFS}/dbt/defs.yaml", component("{{ project_root }}/../other"))
        scan = read(repo)
        assert scan["definitions"] == scan["unknowns"] == []


class TestANarrowedSetting:
    def test_it_still_finds_the_dg_project_above_it(self, repo):
        """LP-ms8: set to the package folder, {{ project_root }} is still filled from the dg
        project's pyproject.toml above it, and the code location is the project's."""
        write(repo, f"{DEFS}/analytics/defs.yaml", component(select="+orders"))
        scan = READER.read(repo / "dbt", repo, ["orchestration/src/orch"], None)
        assert scan["files"]["projects"] == ["orchestration/pyproject.toml"]
        found = only(scan)
        assert (found["location"], found["name"]) == ("orch", "analytics")
        assert found["nodes"] == [f"{S}.orders", f"{S}.stg_orders"]


OMNI = "orchestration/src/orch/components/omni.py"
PLUS = "orchestration/src/orch/components/plus.py"


def own(kind: str, extra: str = "  workspace: x\n") -> str:
    return f"type: {kind}\nattributes:\n{extra}"


class TestComponentsOfTheWorkspacesOwnType:
    """A component whose type is a class of the workspace's own is not read: an unknown, never
    left out, when it may make dbt assets or depend on them (LP-3d5)."""

    @pytest.fixture
    def omni(self, repo):
        write(
            repo, OMNI, "from dagster_omni import OmniComponent\nclass Omni(OmniComponent): ...\n"
        )
        write(repo, f"{DEFS}/omni/defs.yaml", own("orch.components.omni.Omni"))
        return repo

    def test_one_that_makes_no_dbt_assets_is_an_unknown_about_its_assets(self, omni):
        write(omni, f"{DEFS}/dbt/defs.yaml", component(select="orders"))
        scan = read(omni)
        assert only(scan)["name"] == "dbt"
        [found] = scan["located"]
        assert {k: found[k] for k in ("name", "location", "file", "line", "of", "api")} == {
            "name": "omni",
            "location": "orch",
            "file": f"{DEFS}/omni/defs.yaml",
            "line": 1,
            "of": "asset",
            "api": "orch.components.omni.Omni",
        }
        assert (found["status"], found["category"]) == ("unknown", "wrapper")
        assert found["reason"] == (
            "its type, orch.components.omni.Omni, is a class of the workspace's own, which is "
            "not read; its assets may depend on dbt assets"
        )

    def test_beside_python_dbt_assets_it_is_kept_too(self, omni):
        write(
            omni,
            f"{DEFS}/assets.py",
            "from dagster_dbt import dbt_assets\n"
            '@dbt_assets(manifest="../../../../dbt/target/manifest.json")\n'
            "def shop(context, dbt): ...\n",
        )
        assert [r["name"] for r in read(omni)["located"]] == ["omni"]

    def test_a_document_that_is_no_mapping_is_none(self, repo):
        write(repo, f"{DEFS}/dbt/defs.yaml", "- not a component\n---\n" + component())
        assert only(read(repo))["name"] == "dbt[1]"

    def test_with_no_dbt_asset_definition_it_is_left_out(self, omni):
        scan = read(omni)
        assert scan["located"] == scan["unknowns"] == scan["definitions"] == []

    @pytest.mark.parametrize(
        "kind",
        [
            "dagster_sling.SlingReplicationCollectionComponent",
            "orch.components.missing.Omni",
            "Omni",
            "orch.components.omni.",
            "orch.components.not-a-module.Omni",
            "[orch.components.omni.Omni]",
            "orch." * 100 + "Omni",
        ],
    )
    def test_a_library_s_type_or_one_not_found_is_left_out(self, omni, kind):
        write(omni, f"{DEFS}/dbt/defs.yaml", component(select="orders"))
        write(omni, f"{DEFS}/omni/defs.yaml", own(kind))
        assert read(omni)["located"] == []

    @pytest.mark.parametrize(
        ("kind", "module"),
        [
            (".local.Omni", f"{DEFS}/omni/local.py"),
            ("..shared.Omni", f"{DEFS}/shared.py"),
            ("orch.components.Omni", "orchestration/src/orch/components/__init__.py"),
        ],
    )
    def test_its_module_is_found_as_python_finds_it(self, repo, kind, module):
        write(repo, f"{DEFS}/dbt/defs.yaml", component(select="orders"))
        write(repo, module, "class Omni: ...\n")
        write(repo, f"{DEFS}/omni/defs.yaml", own(kind))
        [found] = read(repo)["located"]
        assert found["api"] == kind

    def test_one_that_names_dbt_project_component_is_a_definition_that_cannot_be_read(self, repo):
        write(
            repo,
            PLUS,
            "from dagster_dbt import DbtProjectComponent\nclass Plus(DbtProjectComponent): ...\n",
        )
        text = component(select="orders").replace(
            "dagster_dbt.DbtProjectComponent", "orch.components.plus.Plus"
        )
        write(repo, f"{DEFS}/plus/defs.yaml", text)
        scan = read(repo)
        found = only(scan, "unknown")
        assert (found["category"], found["api"], found["name"]) == (
            "wrapper",
            "orch.components.plus.Plus",
            "plus",
        )
        assert found["reason"] == (
            "its type, orch.components.plus.Plus, is a class of the workspace's own that may "
            "subclass DbtProjectComponent; which dbt assets it makes is not read"
        )
        assert scan["located"] == []

    def test_so_a_job_over_its_location_is_an_unknown_not_left_out(self, repo):
        write(
            repo,
            PLUS,
            "from dagster_dbt import DbtProjectComponent\nclass Plus(DbtProjectComponent): ...\n",
        )
        text = component().replace("dagster_dbt.DbtProjectComponent", "orch.components.plus.Plus")
        write(repo, f"{DEFS}/plus/defs.yaml", text)
        write(
            repo,
            f"{DEFS}/jobs.py",
            'from dagster import define_asset_job\nevery = define_asset_job("every")\n',
        )
        [job] = read(repo)["jobs"]
        assert job["status"] == "unknown" and "plus, a dbt asset definition" in job["reason"]

    def test_for_another_dbt_project_it_is_left_to_it(self, repo):
        copy_impact_shop(repo / "other")
        write(repo, PLUS, "from dagster_dbt import DbtProjectComponent\n")
        text = component("{{ project_root }}/../other").replace(
            "dagster_dbt.DbtProjectComponent", "orch.components.plus.Plus"
        )
        write(repo, f"{DEFS}/plus/defs.yaml", text)
        scan = read(repo)
        assert scan["definitions"] == scan["unknowns"] == scan["located"] == []

    def test_one_already_unknown_keeps_why(self, repo):
        write(repo, PLUS, "from dagster_dbt import DbtProjectComponent\n")
        text = component("{{ env.DBT_DIR }}").replace(
            "dagster_dbt.DbtProjectComponent", "orch.components.plus.Plus"
        )
        write(repo, f"{DEFS}/plus/defs.yaml", text)
        found = only(read(repo), "unknown")
        assert (found["category"], found["api"]) == ("jinja", "orch.components.plus.Plus")

    def test_a_module_that_cannot_be_read_is_taken_to_make_dbt_assets(self, repo, monkeypatch):
        text = component(select="orders").replace(
            "dagster_dbt.DbtProjectComponent", "orch.components.plus.Plus"
        )
        # Its size on disk: write_text writes \r\n on Windows (LP-1gpt)
        size = write(repo, f"{DEFS}/plus/defs.yaml", text).stat().st_size
        write(repo, PLUS, "#" * (size + 10) + "\n")
        monkeypatch.setattr(components, "FILE_SIZE_CAP", size + 1)
        assert only(read(repo), "unknown")["category"] == "wrapper"

    def test_past_the_scan_s_total_its_module_is_taken_to_make_dbt_assets(self, repo, monkeypatch):
        text = component(select="orders").replace(
            "dagster_dbt.DbtProjectComponent", "orch.components.plus.Plus"
        )
        size = write(repo, f"{DEFS}/plus/defs.yaml", text).stat().st_size
        write(repo, PLUS, "class Plus: ...\n")
        # The component file is read; then the scan is over its total
        monkeypatch.setattr(evaluator, "MAX_TOTAL", size - 1)
        assert only(read(repo), "unknown")["category"] == "wrapper"

    def test_linked_it_is_an_unknown_about_an_asset_in_every_review(self, omni):
        write(omni, f"{DEFS}/dbt/defs.yaml", component(select="orders"))
        graph = index_project(omni / "dbt").graph
        READER.link(graph, read(omni))
        node = graph.nodes["dagster:orch.omni"]
        assert (node.kind, node.subkind) == (NodeKind.TASK, "asset")
        [found] = [u for u in graph.unresolved if u.subject == node.id]
        assert found.reference == "wrapper" and found.evidence.origin is Origin.DAGSTER_DEFS
        assert found in impact(graph, [f"{S}.orders"]).unknowns


class TestHostileFiles:
    @pytest.mark.parametrize(
        ("text", "category", "line", "words"),
        [
            ("type: [unclosed\n", "syntax_error", 2, "expected ',' or ']'"),
            (
                "a: &a [x, x, x, x, x, x, x, x, x, x]\n"
                + "".join(
                    f"{chr(98 + i)}: &{chr(98 + i)} [{', '.join(['*' + chr(97 + i)] * 10)}]\n"
                    for i in range(6)
                ),
                "limit",
                1,
                "aliases expand past",
            ),
            ("[" * 5000 + "]" * 5000 + "\n", "limit", 1, "nested too deeply"),
        ],
    )
    def test_a_file_that_cannot_be_read_is_an_unknown_at_the_file(
        self, repo, text, category, line, words
    ):
        """A syntax error, or a limit for an alias bomb or a file nested too deep: an unknown at
        the file, listed in every review, as the other readers' are (LP-26n)."""
        write(repo, f"{DEFS}/dbt/defs.yaml", text)
        scan = read(repo)
        assert scan["definitions"] == scan["unknowns"] == []
        [found] = scan["unread"]
        assert (found["category"], found["file"], found["line"]) == (
            category,
            f"{DEFS}/dbt/defs.yaml",
            line,
        )
        assert found["reason"].startswith("the YAML cannot be read: ") and words in found["reason"]
        assert scan["problems"] == []

    def test_a_file_over_the_size_limit_is_not_read(self, repo, monkeypatch):
        monkeypatch.setattr(components, "FILE_SIZE_CAP", 50)
        write(repo, f"{DEFS}/dbt/defs.yaml", component(select="orders"))
        scan = read(repo)
        assert scan["definitions"] == []
        assert [(u["category"], u["file"], u["line"]) for u in scan["unread"]] == [
            ("limit", f"{DEFS}/dbt/defs.yaml", 1)
        ]
        assert "over 0 MB" in scan["unread"][0]["reason"]

    def test_a_file_past_the_scan_s_total_is_not_read(self, repo, monkeypatch):
        """Unread, it may hold a dbt component: a limit, as a file too large is (LP-3h5,
        LP-26n)."""
        monkeypatch.setattr(evaluator, "MAX_TOTAL", 1)
        write(repo, f"{DEFS}/a/defs.yaml", component(select="orders"))
        write(repo, f"{DEFS}/b/defs.yaml", component(select="orders"))
        scan = read(repo)
        assert only(scan)["name"] == "a"
        assert scan["unread"] == [
            {
                "category": "limit",
                "reason": "the scan read over 0 MB before this file, so it was not read",
                "file": f"{DEFS}/b/defs.yaml",
                "line": 1,
            }
        ]
        assert scan["problems"] == []


class TestLinked:
    def linked(self, repo: Path, text: str) -> MetadataGraph:
        write(repo, f"{DEFS}/analytics/defs.yaml", text)
        graph = index_project(repo / "dbt").graph
        READER.link(graph, read(repo))
        return graph

    def test_a_code_location_and_its_definition_run_the_selected_nodes(self, repo):
        graph = self.linked(repo, component(select="+orders"))
        location, task = graph.nodes["dagster:orch"], graph.nodes["dagster:orch.analytics"]
        assert (location.kind, location.tool, location.subkind) == (
            NodeKind.PIPELINE,
            DAGSTER,
            "code_location",
        )
        assert (task.kind, task.tool, task.subkind) == (NodeKind.TASK, DAGSTER, "dbt_assets")
        assert (
            task.properties["pipeline"] == "orch"
            and task.properties["operator"] == "DbtProjectComponent"
        )
        assert task.file_path == f"../{DEFS}/analytics/defs.yaml"
        edges = graph.out_edges(task.id, (EdgeKind.ORCHESTRATES,))
        assert sorted(e.downstream for e in edges) == [f"{S}.orders", f"{S}.stg_orders"]
        [evidence] = edges[0].evidence
        assert evidence.origin is Origin.DAGSTER_DEFS and evidence.confidence is Confidence.INFERRED
        # The file's SHA-256 is its version, as for DAG files
        assert evidence.location.path == f"../{DEFS}/analytics/defs.yaml"
        assert evidence.location.start_line == 0 and len(evidence.artifact.sha256) == 64
        assert edges[0].transformation == "dbt, through Dagster"
        summary = graph.readers[DAGSTER]
        assert (summary.pipelines, summary.tasks, summary.links, summary.unknowns) == (1, 1, 2, 0)

    def test_a_change_to_a_model_reaches_the_definition(self, repo):
        graph = self.linked(repo, component(select="+orders"))
        found = impact(graph, [f"{S}.stg_orders"])
        assert "dagster:orch.analytics" in found.nodes

    def test_the_pipelines_view_lists_it_under_its_code_location(self, repo):
        graph = self.linked(repo, component(select="orders"))
        view = pipelines_view(graph, [f"{S}.orders"], [DAGSTER])
        [location] = view["pipelines"]
        assert (location["id"], location["subkind"]) == ("dagster:orch", "code_location")
        [task] = location["tasks"]
        assert task["id"] == "dagster:orch.analytics" and task["nodes"] == [f"{S}.orders"]
        assert task["how"] == ["dbt, through Dagster"] and task["origins"] == ["dagster_defs"]

    def test_an_unknown_is_about_the_definition_so_the_review_files_it_under_dagster(self, repo):
        graph = self.linked(repo, component("{{ env.X }}"))
        [unknown] = [u for u in graph.unresolved if u.evidence.origin is Origin.DAGSTER_DEFS]
        assert unknown.subject == "dagster:orch.analytics" and unknown.reference == "Jinja"
        assert unknown.reason.startswith(f"../{DEFS}/analytics/defs.yaml:1: the project path")
        assert graph.readers[DAGSTER].unknowns == 1 and graph.readers[DAGSTER].links == 0

    def test_a_selection_that_matches_nothing_says_so(self, repo):
        graph = self.linked(repo, component(select="no_such_model"))
        [unknown] = [u for u in graph.unresolved if u.evidence.origin is Origin.DAGSTER_DEFS]
        assert unknown.reference == "selects nothing" and "no_such_model" in unknown.reason

    def test_a_node_the_graph_does_not_have_says_the_manifest_may_be_stale(self):
        graph = MetadataGraph()
        READER.link(graph, scan_of({"nodes": ["model.x.gone"]}))
        [unknown] = graph.unresolved
        assert unknown.reference == "model.x.gone" and "may be stale" in unknown.reason

    @pytest.mark.parametrize(
        "broken",
        [
            {"file": None},
            {"location": ""},
            {"name": "n" * 1001},
            {"line": "1"},
            {"line": True},
            {"confidence": "certain"},
        ],
    )
    def test_a_malformed_record_is_not_trusted(self, broken):
        graph = MetadataGraph()
        READER.link(graph, scan_of(broken))
        if "confidence" in broken:  # still linked, but no surer than a guess
            assert graph.nodes and not list(graph.edges)
            assert graph.unresolved[0].evidence.confidence is Confidence.HEURISTIC
        else:
            assert not graph.nodes


def scan_of(change: dict) -> dict:
    record = {
        "api": "DbtProjectComponent",
        "file": "defs.yaml",
        "line": 1,
        "location": "loc",
        "name": "dbt",
        "status": "resolved",
        "nodes": ["model.x.gone"],
        "confidence": "inferred",
        **change,
    }
    return {"project": ".", "files": {"components": ["defs.yaml"]}, "definitions": [record]}


class TestSafeYamlDocuments:
    def test_each_document_with_its_first_line(self):
        found = safe_yaml.load_documents("a: 1\n---\n\n---\nb: 2\n")
        # An empty document is null, and PyYAML places it at the separator after it
        assert [d for d in found if d[0] is not None] == [({"a": 1}, 1), ({"b": 2}, 5)]
        assert len(found) == 3

    def test_the_budget_is_for_the_whole_stream(self):
        document = "x: [" + ", ".join(["1"] * 40) + "]\n"
        assert len(safe_yaml.load_documents(document, max_nodes=100)) == 1
        with pytest.raises(safe_yaml.YAMLTooLarge):
            safe_yaml.load_documents(
                document + "---\n" + document + "---\n" + document, max_nodes=100
            )

    def test_the_number_of_documents_is_bounded(self, monkeypatch):
        monkeypatch.setattr(safe_yaml, "MAX_DOCUMENTS", 2)
        with pytest.raises(safe_yaml.YAMLTooLarge):
            safe_yaml.load_documents("a: 1\n---\nb: 2\n---\nc: 3\n")


class TestPyprojectKeys:
    def test_only_the_keys_it_needs_as_plain_strings(self):
        text = (
            '[project]\nname = "orch"  # a comment\nversion = "1"\n\n'
            '[tool.dg]\ndirectory_type = "project"\n\n'
            "[tool.dg.project]\nroot_module = 'orch'\ncode_location_name = \"a\\\\b\"\n"
            'defs_module = ["not", "a", "string"]\n\n'
            '[tool."dagster"]\nmodule_name = "orch.definitions"\n'
        )
        assert read_tables(text) == {
            "project": {"name": "orch"},
            "tool.dg": {"directory_type": "project"},
            "tool.dg.project": {"root_module": "orch"},
            "tool.dagster": {"module_name": "orch.definitions"},
        }

    def test_a_name_too_long_to_be_a_name_is_not_read(self):
        assert read_tables(f'[project]\nname = "{"n" * 201}"\n') == {"project": {}}


class TestAGroupChosenByAnIf:
    """A translation whose group_name is an ``{% if %}`` on the node's type (LP-8yt): each job
    that selects one of its groups runs the nodes that group holds."""

    def test_each_group_holds_the_nodes_it_chooses(self, repo):
        group = (
            "{% if node.get('resource_type') == 'seed' %}dbt_seeds{% else %}dbt_models{% endif %}"
        )
        text = component() + f'  translation:\n    group_name: "{group}"\n'
        write(repo, f"{DEFS}/dbt/defs.yaml", text)
        write(
            repo,
            f"{DEFS}/jobs.py",
            "from dagster import AssetSelection, define_asset_job\n"
            'seeds = define_asset_job("seeds", selection=AssetSelection.groups("dbt_seeds"))\n'
            'models = define_asset_job("models", selection=AssetSelection.groups("dbt_models"))\n',
        )
        scan = read(repo)
        assert only(scan)["status"] == "resolved"
        jobs = {job["name"]: job for job in scan["jobs"]}
        assert jobs["seeds"]["nodes"] == [
            "seed.impact_shop.raw_customers",
            "seed.impact_shop.raw_orders",
        ]
        assert "model.impact_shop.orders" in jobs["models"]["nodes"]
        assert not any(n.startswith("seed.") for n in jobs["models"]["nodes"])


class TestEdges:
    """What the main tests do not reach: other forms of translation, names, and dg projects."""

    @pytest.mark.parametrize(
        ("translation", "rule"),
        [
            (None, KeyRule()),
            ({"group_name": "dbt"}, KeyRule(group="dbt")),
            ({"group_name": "{{ node.schema }}"}, KeyRule(group="{{ node.schema }}")),
            ({"key": "dbt/{{ node.name }}"}, KeyRule(template="dbt/{{ node.name }}")),
            ({"key_prefix": "dbt"}, KeyRule(prefix=("dbt",))),
            (
                {"key_prefix": ["a", "b"], "key": "{{node.schema}}"},
                KeyRule("{{node.schema}}", ("a", "b")),
            ),
        ],
    )
    def test_what_sets_the_asset_keys(self, translation, rule):
        assert components.key_rule(translation) == rule

    @pytest.mark.parametrize(
        ("translation", "words"),
        [
            ("{{ some_function }}", "code Dagster runs"),
            ({"key": ["not", "a", "template"]}, "not a template"),
            ({"key": "{{ node.name | upper }}"}, "more than node fields"),
            ({"key": "{{ context.x }}/{{ node.name }}"}, "more than node fields"),
            ({"key_prefix": "{{ env.X }}"}, "key_prefix"),
            ({"key_prefix": 3}, "key_prefix"),
            ({"group_name": "{{ node.name | upper }}"}, "group_name"),
        ],
    )
    def test_what_cannot_be_read_says_why(self, translation, words):
        rule = components.key_rule(translation)
        assert rule.unknown is not None and words in rule.unknown

    def test_a_name_too_long_to_show_is_an_unknown(self, repo, monkeypatch):
        monkeypatch.setattr(components, "MAX_NAME", 3)
        write(repo, f"{DEFS}/analytics/defs.yaml", component(select="orders"))
        found = only(read(repo), "unknown")
        assert found["category"] == "limit"

    def test_a_pyproject_that_is_not_a_dg_project_is_not_one(self, tmp_path):
        from lineagepilot_core.readers.dagster.projects import read_dg_project

        write(tmp_path, "a/pyproject.toml", '[tool.dagster]\nmodule_name = "a"\n')
        assert read_dg_project(str(tmp_path / "a" / "pyproject.toml"), str(tmp_path)) is None
        assert read_dg_project(str(tmp_path / "missing.toml"), str(tmp_path)) is None

    @pytest.mark.parametrize("defs_module", ["orch.not-a-module", "orch.missing"])
    def test_a_defs_module_that_is_not_there_names_from_the_project_folder(self, repo, defs_module):
        write(repo, "orchestration/pyproject.toml", PYPROJECT + f'defs_module = "{defs_module}"\n')
        write(repo, f"{DEFS}/dbt/defs.yaml", component(select="orders"))
        assert only(read(repo))["name"] == "src/orch/defs/dbt"

    def test_a_dg_project_with_no_names_is_named_after_its_folder(self, repo):
        write(repo, "orchestration/pyproject.toml", "[tool.dg]\n")
        write(repo, "orchestration/defs.yaml", component("../dbt", select="orders"))
        found = only(read(repo))
        assert (found["location"], found["name"]) == ("orchestration", "defs")
