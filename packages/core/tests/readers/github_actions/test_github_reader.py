"""The GitHub Actions reader behind the reader contract (task 10.8): its setting, its files, its
summary, and a read from its child process that it cannot trust."""

from __future__ import annotations

import pytest
from github_support import (
    ACTION,
    JOB,
    PIPELINE,
    READER,
    WORKFLOW,
    S,
    build,
    composite,
    linked,
    out,
    read,
    unknowns,
)

from lineagepilot_core.graph.model import (
    AIRFLOW,
    GITHUB_ACTIONS,
    PIPELINE_KINDS,
    Confidence,
    EdgeKind,
    Evidence,
    MetadataGraph,
    Node,
    NodeKind,
    Origin,
    ReaderSummary,
    Unresolved,
)
from lineagepilot_core.indexer import index_project
from lineagepilot_core.readers.contract import Reader
from lineagepilot_core.readers.github_actions.link import NOT_READ
from lineagepilot_core.readers.github_actions.reader import GitHubActionsReader
from lineagepilot_core.readers.registry import PIPELINE_ORIGINS, PIPELINE_READERS, READERS
from lineagepilot_core.readers.views import reader_summaries

DBT = "- run: dbt run -s orders\n"


class TestRegistry:
    def test_it_is_a_reader_of_pipelines(self):
        assert isinstance(READERS[GITHUB_ACTIONS], GitHubActionsReader)
        assert isinstance(READER, Reader)
        assert (READER.option, READER.default_paths) == ("githubActionsPaths", (".",))
        assert READER.kinds == PIPELINE_KINDS and READER.files == "the GitHub Actions workflows"
        assert READER.origins == frozenset({Origin.GITHUB_WORKFLOW})
        assert GITHUB_ACTIONS in PIPELINE_READERS and Origin.GITHUB_WORKFLOW in PIPELINE_ORIGINS


class TestFiles:
    def test_the_setting_is_cleaned_before_use(self):
        assert READER.clean_paths(["../up", "a/.github/workflows", "."]) == ["a", "."]
        assert (
            READER.watch_globs(["../up", "a/.github/workflows"])[0] == "a/.github/workflows/*.yml"
        )
        assert READER.owns("a/.github/workflows/x.yml", ["a/.github/workflows"])
        assert not READER.owns(".github/workflows/x.yml", ["a", "../up"])

    def test_a_scan_says_which_files_it_read(self, repo):
        files = {
            WORKFLOW: build("- uses: ./.github/actions/dbt\n"),
            ACTION: composite("- run: cd dbt && dbt run\n  shell: bash\n"),
            ".github/workflows/lint.yml": "on: push\n",
        }
        assert READER.files_read(read(repo, files)) == [
            WORKFLOW,
            ACTION,
            ".github/workflows/lint.yml",
        ]


class TestLifecycle:
    def test_read_link_unlink(self, repo):
        graph = index_project(repo / "dbt").graph
        before = graph.stats()
        scan = read(repo, build(DBT))
        assert scan["tool"] == GITHUB_ACTIONS and scan["project"] == "dbt"
        assert (scan["paths"], scan["files"]) == (["."], {"workflows": [WORKFLOW]})
        summary = READER.link(graph, scan)
        assert summary is graph.readers[GITHUB_ACTIONS] and summary.analysed
        assert (summary.files, summary.pipelines, summary.tasks, summary.links) == (1, 1, 1, 1)
        assert summary.reason is None and summary.paths == (".",)
        # Linked again, it is the same
        assert READER.link(graph, scan) == summary and graph.stats() != before
        READER.unlink(graph)
        assert graph.stats() == before and GITHUB_ACTIONS not in graph.readers

    def test_nothing_found_says_where_it_looked(self, tmp_path):
        graph = MetadataGraph()
        summary = READER.link(graph, READER.read(tmp_path, tmp_path, ["."], None))
        assert summary.analysed and summary.files == 0
        assert summary.reason == "no GitHub Actions workflows found in the workspace"

    def test_folders_someone_chose_that_hold_nothing_are_not_analysed(self, tmp_path):
        graph = MetadataGraph()
        summary = READER.link(graph, READER.read(tmp_path, tmp_path, ["ci", "**/b"], None))
        assert not summary.analysed and summary.reason == (
            "no GitHub Actions workflows were found in ci, **/b; "
            "set lineagePilot.githubActions.paths if they are elsewhere"
        )
        summary = READER.link(graph, {"paths": [], "files": {}})
        assert not summary.analysed and "found in the folders set;" in summary.reason

    def test_unlink_takes_out_its_nodes_and_unknowns_only(self):
        graph = MetadataGraph()
        graph.add_node(Node(id=PIPELINE, kind=NodeKind.PIPELINE, name="x", tool=GITHUB_ACTIONS))
        graph.add_node(Node(id="airflow:d", kind=NodeKind.PIPELINE, name="d", tool=AIRFLOW))
        for origin, subject in (
            (Origin.GITHUB_WORKFLOW, PIPELINE),
            (Origin.DAG_STATIC, "airflow:d"),
            (Origin.ANNOTATION, "github_actions:declared.t"),
            (Origin.ANNOTATION, "airflow:declared.t"),
        ):
            evidence = Evidence(origin=origin, confidence=Confidence.HEURISTIC)
            graph.add_unresolved(
                Unresolved(subject=subject, reference="x", reason="r", evidence=evidence)
            )
        READER.unlink(graph)
        assert list(graph.nodes) == ["airflow:d"]
        assert [u.subject for u in graph.unresolved] == ["airflow:d", "airflow:declared.t"]

    def test_not_analysed_says_why(self, repo):
        graph, _ = linked(repo, build(DBT))
        READER.mark_not_analysed(graph, "they are still being read")
        summary = graph.readers[GITHUB_ACTIONS]
        assert isinstance(summary, ReaderSummary) and not summary.analysed
        assert summary.reason == "they are still being read" and JOB not in graph.nodes


class TestSummaryJson:
    def test_as_the_protocol_has_it(self, repo):
        graph, _ = linked(repo, build(DBT))
        assert READER.summary_json(graph) == {
            "tool": GITHUB_ACTIONS,
            "analysed": True,
            "reason": None,
            "paths": ["."],
            "files": 1,
            "pipelines": 1,
            "tasks": 1,
            "consumers": 0,
            "links": 1,
            "unknowns": 0,
            "opaqueTasks": 0,
            "unlinked": 0,
            "problems": [],
            "export": None,
        }

    def test_before_any_read(self):
        for graph in (None, MetadataGraph()):
            found = READER.summary_json(graph)
            assert not found["analysed"] and found["reason"] == NOT_READ

    def test_a_reader_is_listed_once_it_has_read_or_been_marked(self):
        graph = MetadataGraph()
        READER.mark_not_analysed(graph, "not yet")
        assert [s["tool"] for s in reader_summaries(graph, PIPELINE_KINDS)] == [GITHUB_ACTIONS]


def run(**fields):
    record = {
        "file": WORKFLOW,
        "line": 8,
        "status": "resolved",
        "confidence": "inferred",
        "resolved_nodes": [f"{S}.orders"],
        "notes": [],
    }
    return {**record, **fields}


def a_job(**fields):
    """A job record as the child process writes one, with these fields changed."""
    record = {
        "key": "build",
        "file": WORKFLOW,
        "line": 5,
        "needs": [],
        "dbt": True,
        "runs": [run()],
        "code": None,
        "opaque": False,
        "notes": [],
        "unknowns": [],
    }
    return {**record, **fields}


def a_workflow(*jobs, **fields):
    record = {
        "file": WORKFLOW,
        "line": 1,
        "id_name": "dbt.yml",
        "named_by_path": False,
        "name": "Nightly",
        "triggers": ["push"],
        "crons": [],
        "timezones": [],
        "pull_request_only": False,
        "jobs": list(jobs),
    }
    return {**record, **fields}


class TestAMalformedRead:
    """What comes from the child process is checked before it is used: a record that is not what
    the reader writes is passed over, never trusted."""

    @pytest.fixture
    def graph(self, repo):
        return index_project(repo / "dbt").graph

    def linked(self, graph, *workflows, **scan):
        return READER.link(graph, {"project": "dbt", "workflows": list(workflows), **scan})

    def test_counts_that_are_not_counts(self, graph):
        summary = READER.link(
            graph,
            {"files": {"workflows": ["a.yml", 3]}, "paths": "x", "problems": [1], "hashes": 3},
        )
        assert (summary.files, summary.paths, summary.problems) == (0, (), ())
        assert not READER.link(graph, {"files": 3, "annotations": 3, "workflows": 3}).analysed

    @pytest.mark.parametrize(
        "bad",
        [
            {"id_name": 3},
            {"id_name": ""},
            {"id_name": "k" * 5000},
            {"file": None},
            {"line": 0},
            {"line": True},
        ],
    )
    def test_a_workflow_that_does_not_say_what_or_where_it_is(self, graph, bad):
        summary = self.linked(graph, a_workflow(a_job(), **bad), 3, "x", None, [a_workflow()])
        assert (summary.pipelines, summary.unlinked) == (0, 0)

    def test_jobs_that_are_not_jobs(self, graph):
        jobs = [a_job(key=3), a_job(key=""), a_job(key="k" * 5000), a_job(file=""), a_job(line=-1)]
        summary = self.linked(graph, a_workflow(*jobs, a_job(), "x"))
        assert (summary.pipelines, summary.tasks, summary.links) == (1, 1, 1)
        assert self.linked(graph, a_workflow(jobs=3)).unlinked == 1

    def test_what_a_job_says_that_is_not_what_the_reader_writes(self, graph):
        runs = [
            run(confidence="certain"),
            run(line=9, resolved_nodes=[f"{S}.stg_orders", 3]),
            run(status="unknown", category="no such category"),
            run(status="unknown"),
            run(line=None),
            "not a run",
        ]
        needs = [{"key": "a"}, {"key": 3, "file": WORKFLOW, "line": 9}, "x"]
        bad = [
            {"category": "no such category", "reason": "r", "file": WORKFLOW, "line": 1},
            {"category": "limit", "reason": 3, "file": WORKFLOW, "line": 2},
            {"category": "limit"},
            "x",
        ]
        record = a_job(runs=runs, needs=needs, unknowns=bad, code=3, notes=[4, "a note"], opaque=1)
        summary = self.linked(graph, a_workflow(record), unknowns=bad)
        edges = out(graph, JOB)
        assert {(n, e.confidence) for (_, n), e in edges.items()} == {
            (f"{S}.orders", Confidence.HEURISTIC),
            (f"{S}.stg_orders", Confidence.INFERRED),
        }
        assert {(u.subject, u.reason.split(". ")[0]) for u in unknowns(graph)} == {
            (JOB, f"../{WORKFLOW}:2: not read"),
            (f"github_actions:../{WORKFLOW}", f"../{WORKFLOW}:2: not read"),
        }
        node = graph.nodes[JOB]
        assert (node.patch_path, node.properties["notes"]) == (None, ["a note"])
        assert summary.opaque_tasks == 0

    def test_properties_that_are_not_what_the_reader_writes(self, graph):
        record = a_workflow(
            a_job(),
            name=["x"],
            triggers="push",
            crons=[3, "0 5 * * *"],
            timezones=3,
            pull_request_only="yes",
            named_by_path=1,
        )
        self.linked(graph, record)
        node = graph.nodes[PIPELINE]
        assert node.name == "dbt.yml" and node.properties == {
            "pipeline": "dbt.yml",
            "line": 0,
            "col": 0,
            "triggers": [],
            "notes": [],
            "cron": "0 5 * * *",
        }

    def test_a_node_the_graph_does_not_have(self, graph):
        """The manifest the child process read is newer or older than the graph's."""
        self.linked(graph, a_workflow(a_job(runs=[run(resolved_nodes=[f"{S}.gone"])])))
        [found] = unknowns(graph)
        assert (found.subject, found.reference) == (JOB, f"{S}.gone")
        assert "it may be stale" in found.reason

    def test_a_workflow_or_job_read_twice_is_one_node(self, graph):
        summary = self.linked(graph, a_workflow(a_job(), a_job()), a_workflow(a_job()))
        assert (summary.pipelines, summary.tasks) == (1, 1)

    def test_a_job_that_needs_itself(self, graph):
        need = {"key": "build", "file": WORKFLOW, "line": 6}
        self.linked(graph, a_workflow(a_job(needs=[need])))
        assert (EdgeKind.TASK_DEPENDS_ON, JOB) in out(graph, JOB)
