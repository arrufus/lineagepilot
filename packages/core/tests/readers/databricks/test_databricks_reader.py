"""The Databricks reader behind the reader contract (task 10.5): its setting, its files, its
summary, and a read from its child process that it cannot trust."""

from __future__ import annotations

import pytest
from databricks_support import JOB, JOBS, RAW_ORDERS, READER, S, linked, nightly, read, unknowns

from lineagepilot_core.analysis.review import ChangedFile, FileStatus, review_changes
from lineagepilot_core.graph.model import (
    AIRFLOW,
    DATABRICKS,
    PIPELINE_KINDS,
    BundleRead,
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
from lineagepilot_core.project import read_project
from lineagepilot_core.readers.common.summary import MAX_BUNDLES, TEXT_LIMIT, reader_summary_json
from lineagepilot_core.readers.contract import Reader
from lineagepilot_core.readers.databricks.link import NOT_READ
from lineagepilot_core.readers.databricks.reader import DatabricksReader
from lineagepilot_core.readers.registry import PIPELINE_ORIGINS, PIPELINE_READERS, READERS
from lineagepilot_core.readers.views import reader_summaries

BUILD = (
    "- task_key: build\n  dbt_task:\n    project_directory: ../dbt\n"
    "    commands: [dbt run --select orders]\n"
)


class TestRegistry:
    def test_it_is_a_reader_of_pipelines(self):
        assert isinstance(READERS[DATABRICKS], DatabricksReader) and isinstance(READER, Reader)
        assert (READER.option, READER.default_paths) == ("databricksPaths", (".",))
        assert READER.kinds == PIPELINE_KINDS and READER.files == "the Databricks bundles"
        assert READER.origins == frozenset({Origin.DATABRICKS_BUNDLE})
        assert DATABRICKS in PIPELINE_READERS and Origin.DATABRICKS_BUNDLE in PIPELINE_ORIGINS


class TestFiles:
    def test_the_setting_is_cleaned_before_use(self):
        found = READER.clean_paths(["bundles", "../escape", "/abs", 7, "**/jobs", "."])
        assert found == ["bundles", "**/jobs", "."]

    def test_its_globs_are_its_files_under_each_folder(self):
        assert READER.watch_globs([".", "../escape"]) == [
            "**/*.yml",
            "**/*.yaml",
            "**/*.json",
            "**/*.sql",
            "**/*.py",
        ]
        assert READER.watch_globs(["bundles"])[:2] == ["bundles/**/*.yml", "bundles/**/*.yaml"]

    @pytest.mark.parametrize(
        ("relative", "paths", "owned"),
        [
            ("databricks.yml", ["."], True),
            ("resources/nightly.job.yaml", ["."], True),
            ("resources/variables.json", ["."], True),
            ("src/load.sql", ["."], True),
            ("src/report.py", ["."], True),
            ("src/report.md", ["."], False),
            ("bundles/shop/databricks.yml", ["bundles"], True),
            ("other/databricks.yml", ["bundles"], False),
        ],
    )
    def test_which_files_are_its_own(self, relative, paths, owned):
        assert READER.owns(relative, paths) is owned

    def test_a_scan_says_which_files_it_read(self, repo):
        scan = read(
            repo,
            {
                JOBS: nightly(
                    BUILD + "- task_key: load\n  sql_task: {file: {path: ../src/l.sql}}\n"
                ),
                "src/l.sql": "SELECT 1",
            },
        )
        assert READER.files_read(scan) == ["databricks.yml", JOBS, "src/l.sql"]


class TestLifecycle:
    def test_read_link_unlink(self, repo):
        graph = index_project(repo / "dbt").graph
        before = graph.stats()
        scan = read(repo, {JOBS: nightly(BUILD)})
        assert scan["tool"] == DATABRICKS and scan["project"] == "dbt" and scan["paths"] == ["."]
        assert scan["files"] == {"bundles": ["databricks.yml"]}
        summary = READER.link(graph, scan)
        assert summary is graph.readers[DATABRICKS] and summary.analysed
        assert (summary.files, summary.pipelines, summary.tasks, summary.links) == (2, 1, 1, 1)
        assert summary.reason is None and summary.paths == (".",)
        # Linked again, it is the same
        assert READER.link(graph, scan) == summary and graph.stats() != before
        READER.unlink(graph)
        assert graph.stats() == before and DATABRICKS not in graph.readers

    def test_nothing_found_says_where_it_looked(self, tmp_path):
        graph = MetadataGraph()
        summary = READER.link(graph, READER.read(tmp_path, tmp_path, ["."], None))
        assert summary.analysed and summary.files == 0
        assert summary.reason == "no Databricks bundles found in the workspace"

    def test_folders_someone_chose_that_hold_nothing_are_not_analysed(self, tmp_path):
        graph = MetadataGraph()
        summary = READER.link(graph, READER.read(tmp_path, tmp_path, ["bundles", "**/jobs"], None))
        assert not summary.analysed and summary.reason == (
            "no Databricks bundles were found in bundles, **/jobs; "
            "set lineagePilot.databricks.paths if they are elsewhere"
        )
        summary = READER.link(graph, {"paths": [], "files": {}})
        assert not summary.analysed and summary.reason.startswith(
            "no Databricks bundles were found in the folders set;"
        )

    def test_unlink_takes_out_its_nodes_and_unknowns_only(self):
        graph = MetadataGraph()
        graph.add_node(Node(id="databricks:x", kind=NodeKind.PIPELINE, name="x", tool=DATABRICKS))
        graph.add_node(Node(id="airflow:d", kind=NodeKind.PIPELINE, name="d", tool=AIRFLOW))
        for origin, subject in (
            (Origin.DATABRICKS_BUNDLE, "databricks:x"),
            (Origin.DAG_STATIC, "airflow:d"),
            (Origin.ANNOTATION, "databricks:declared.t"),
            (Origin.ANNOTATION, "airflow:declared.t"),
        ):
            graph.add_unresolved(
                Unresolved(
                    subject=subject,
                    reference=origin.value,
                    reason="r",
                    evidence=Evidence(origin=origin, confidence=Confidence.HEURISTIC),
                )
            )
        READER.unlink(graph)
        assert list(graph.nodes) == ["airflow:d"]
        assert [(u.subject, u.reference) for u in graph.unresolved] == [
            ("airflow:d", "dag_static"),
            ("airflow:declared.t", "annotation"),
        ]

    def test_not_analysed_says_why(self, repo):
        graph, _ = linked(repo, {JOBS: nightly(BUILD)})
        READER.mark_not_analysed(graph, "the Databricks bundles are still being read")
        summary = graph.readers[DATABRICKS]
        assert isinstance(summary, ReaderSummary) and not summary.analysed
        assert summary.reason == "the Databricks bundles are still being read"
        assert JOB not in graph.nodes


class TestSummaryJson:
    def test_as_the_protocol_has_it(self, repo):
        graph, _ = linked(repo, {JOBS: nightly(BUILD)})
        assert READER.summary_json(graph) == {
            "tool": DATABRICKS,
            "analysed": True,
            "reason": None,
            "paths": ["."],
            "files": 2,
            "pipelines": 1,
            "tasks": 1,
            "consumers": 0,
            "links": 1,
            "unknowns": 0,
            "opaqueTasks": 0,
            "unlinked": 0,
            "problems": [],
            "export": None,
            "bundles": [{"name": "shop", "target": "dev", "reason": None}],
        }

    def test_before_any_read(self):
        for graph in (None, MetadataGraph()):
            found = READER.summary_json(graph)
            assert not found["analysed"] and found["reason"] == NOT_READ


# A second bundle, whose two targets leave the CLI none to pick
TILL = {
    "till/databricks.yml": """\
        bundle: {name: till}
        targets: {dev: {}, prod: {}}
        resources:
          jobs:
            customers:
              tasks:
                - task_key: build
                  dbt_task:
                    project_directory: ../dbt
                    commands: [dbt run --select stg_customers]
    """
}
NO_TARGET = "none of its targets (dev, prod) is marked default: true"


class TestBundles:
    """The review names the target each bundle was read with (task 10.9, design D-o)."""

    @pytest.fixture
    def two(self, repo):
        return linked(repo, {JOBS: nightly(BUILD), **TILL})[0]

    def test_each_with_its_target_or_why_it_has_none(self, two):
        assert two.readers[DATABRICKS].bundles == (
            BundleRead("shop", "dev", None, frozenset({"shop/job/nightly"})),
            BundleRead("till", None, NO_TARGET, frozenset({"till/job/customers"})),
        )
        # What its jobs and pipelines are called is not for the page: the rows have it
        assert READER.summary_json(two)["bundles"] == [
            {"name": "shop", "target": "dev", "reason": None},
            {"name": "till", "target": None, "reason": NO_TARGET},
        ]

    def test_a_task_only_the_annotation_file_declares_is_in_no_bundle(self, repo):
        graph, _ = linked(
            repo,
            {JOBS: nightly(BUILD)},
            "pipelines:\n  - pipeline_id: other/job/x\n    tool: databricks\n    tasks:\n"
            "      - {task_id: load, consumes: [model.impact_shop.orders]}\n",
        )
        assert "databricks:other/job/x.load" in graph.nodes
        assert [b.name for b in graph.readers[DATABRICKS].bundles] == ["shop"]

    @pytest.mark.parametrize(
        ("reference", "confidence"),
        [
            ("model.impact_shop.orders", Confidence.DECLARED),
            ("impact_shop.main.orders", Confidence.DECLARED),
            ("main.orders", Confidence.HEURISTIC),  # part of the table's name (LP-btt)
        ],
    )
    def test_a_table_the_annotation_file_names_by_part_of_its_name(
        self, repo, reference, confidence
    ):
        graph, _ = linked(
            repo,
            {JOBS: nightly(BUILD)},
            "pipelines:\n  - pipeline_id: other/job/x\n    tool: databricks\n    tasks:\n"
            f"      - {{task_id: load, consumes: [{reference}]}}\n",
        )
        [edge] = graph.out_edges("databricks:other/job/x.load", (EdgeKind.CONSUMES,))
        assert edge.downstream == "model.impact_shop.orders" and edge.confidence is confidence

    @pytest.mark.parametrize(
        ("model", "named"),
        [
            ("staging/stg_customers", ["till"]),  # the one whose job runs it
            ("marts/orders", ["shop"]),
            ("marts/order_counts", ["shop", "till"]),  # nothing runs it: what was read says why
        ],
    )
    def test_a_review_names_those_its_rows_are_in(self, two, repo, model, named):
        files = [ChangedFile(f"models/{model}.sql", FileStatus.MODIFIED)]
        review = review_changes(two, files, read_project(repo / "dbt"))
        [summary] = [s for s in review["pipelines"] if s["tool"] == DATABRICKS]
        assert [b["name"] for b in summary["bundles"]] == named
        assert review["markdown"].count("\nBundle `") == len(named)

    def test_one_whose_job_changed_is_named_too(self, two, repo):
        files = [ChangedFile("../till/databricks.yml", FileStatus.MODIFIED)]
        review = review_changes(two, files, read_project(repo / "dbt"))
        assert {n["tool"] for n in review["changedNodes"]} == {DATABRICKS}
        assert f"Bundle `till` is read with no target: {NO_TARGET}." in review["markdown"]

    def test_only_so_many_are_sent_and_their_text_is_cut(self):
        bundles = tuple(BundleRead(f"b{i}", "x" * (TEXT_LIMIT + 1)) for i in range(MAX_BUNDLES + 1))
        summary = ReaderSummary(DATABRICKS, True, bundles=bundles)
        sent = reader_summary_json(DATABRICKS, summary, NOT_READ)["bundles"]
        assert len(sent) == MAX_BUNDLES and len(sent[0]["target"]) == TEXT_LIMIT


class TestInTheReview:
    def test_a_reader_is_listed_once_it_has_read_or_been_marked(self):
        graph = MetadataGraph()
        assert reader_summaries(graph, PIPELINE_KINDS) == []
        READER.mark_not_analysed(graph, "not yet")
        assert [s["tool"] for s in reader_summaries(graph, PIPELINE_KINDS)] == [DATABRICKS]


def job(**fields):
    """A job record as the child process writes one, with these fields changed."""
    record = {
        "bundle": "shop",
        "folder": ".",
        "key": "nightly",
        "name": "Nightly",
        "file": JOBS,
        "line": 3,
        "target": "dev",
        "tasks": [],
        "unknowns": [],
    }
    return {**record, **fields}


def dbt_task(**fields):
    record = {
        "key": "build",
        "type": "dbt_task",
        "file": JOBS,
        "line": 5,
        "dbt": True,
        "runs": [
            {
                "file": JOBS,
                "line": 8,
                "status": "resolved",
                "confidence": "inferred",
                "resolved_nodes": [f"{S}.orders"],
                "notes": [],
            }
        ],
        "unknowns": [],
        "notes": [],
    }
    return {**record, **fields}


class TestAMalformedRead:
    """What comes from the child process is checked before it is used: a record that is not what
    the reader writes is passed over, never trusted."""

    @pytest.fixture
    def graph(self, repo):
        return index_project(repo / "dbt").graph

    def linked(self, graph, *jobs, **scan):
        return READER.link(graph, {"project": "dbt", "jobs": list(jobs), **scan})

    def test_counts_that_are_not_counts(self, graph):
        summary = READER.link(
            graph,
            {"files": {"bundles": ["a.yml", 3, None]}, "paths": "x", "problems": [1], "hashes": 3},
        )
        assert (summary.files, summary.paths, summary.problems) == (0, (), ())

    @pytest.mark.parametrize(
        "bad",
        [
            {"bundle": 3},
            {"bundle": ""},
            {"key": "k" * 5000},
            {"file": None},
            {"line": 0},
            {"line": True},
            {"line": "3"},
        ],
    )
    def test_a_job_that_does_not_say_what_or_where_it_is(self, graph, bad):
        summary = self.linked(graph, job(tasks=[dbt_task()], **bad))
        assert summary.pipelines == 0 and summary.unlinked == 0

    def test_records_that_are_not_records(self, graph):
        summary = self.linked(graph, 3, "job", None, [job()])
        assert summary.pipelines == 0

    def test_tasks_that_are_not_tasks(self, graph):
        summary = self.linked(
            graph,
            job(
                tasks=[
                    dbt_task(key=3),
                    dbt_task(key="k" * 5000),
                    dbt_task(file=""),
                    dbt_task(line=-1),
                    dbt_task(key="ok"),
                    "not a task",
                ]
            ),
        )
        assert (summary.pipelines, summary.tasks, summary.links) == (1, 1, 1)

    def test_what_a_task_runs_that_is_not_what_the_reader_writes(self, graph):
        runs = [
            {"file": JOBS, "line": 8, "status": "resolved", "resolved_nodes": [f"{S}.orders"]},
            {
                "file": JOBS,
                "line": 9,
                "status": "resolved",
                "confidence": "certain",
                "resolved_nodes": [f"{S}.stg_orders", 3],
            },
            {"file": JOBS, "line": 10, "status": "unknown", "category": "no such category"},
            {"file": JOBS, "line": 11, "status": "unknown"},
            {"line": 12, "status": "resolved", "resolved_nodes": [f"{S}.customer_revenue"]},
            "not a run",
        ]
        self.linked(graph, job(tasks=[dbt_task(runs=runs)]))
        edges = graph.out_edges(f"{JOB}.build", (EdgeKind.ORCHESTRATES,))
        assert {(e.downstream, e.confidence) for e in edges} == {
            (f"{S}.orders", Confidence.HEURISTIC),
            (f"{S}.stg_orders", Confidence.HEURISTIC),
        }
        assert unknowns(graph) == []

    def test_what_a_run_builds_that_is_not_what_the_reader_writes(self, graph):
        """Only a table of three names, built by a node, with the profile, is matched (LP-uf2r)."""
        good = {"node": f"{S}.orders", "table": ["impact_shop", "main_raw", "raw_orders"]}
        bad = [
            {"node": f"{S}.orders", "table": "impact_shop.main_raw.raw_orders"},
            {"node": f"{S}.orders", "table": ["main_raw", "raw_orders"]},
            {"node": f"{S}.orders", "table": ["impact_shop", "", "raw_orders"]},
            {"node": f"{S}.orders", "table": ["impact_shop", 3, "raw_orders"]},
            {"node": 3, "table": ["impact_shop", "main_raw", "raw_orders"]},
            "not a build",
        ]
        run = dbt_task()["runs"][0]
        profile = {"catalog": "impact_shop", "schema": "main_raw"}
        runs = [
            {**run, "builds": bad, "profile": profile},
            {**run, "line": 9, "builds": [good], "profile": "not a profile"},
            {**run, "line": 10, "builds": {"not": "a list"}, "profile": profile},
        ]
        self.linked(graph, job(tasks=[dbt_task(runs=runs)]))
        assert not graph.out_edges(f"{JOB}.build", (EdgeKind.LOADS,))
        self.linked(
            graph, job(tasks=[dbt_task(runs=[{**run, "builds": [good], "profile": profile}])])
        )
        [edge] = graph.out_edges(f"{JOB}.build", (EdgeKind.LOADS,))
        assert (edge.downstream, edge.confidence) == (RAW_ORDERS, Confidence.HEURISTIC)

    @pytest.mark.parametrize("code", [3, "", ["src/load.sql"], None])
    def test_a_file_it_runs_that_is_not_a_path(self, graph, code):
        self.linked(graph, job(tasks=[dbt_task(code=code)]))
        node = graph.nodes[f"{JOB}.build"]
        assert node.patch_path is None and node.file_path

    def test_a_node_the_graph_does_not_have(self, graph):
        """The manifest the child process read is newer or older than the graph's."""
        runs = [
            {
                "file": JOBS,
                "line": 8,
                "status": "resolved",
                "confidence": "inferred",
                "resolved_nodes": [f"{S}.gone"],
            }
        ]
        self.linked(graph, job(tasks=[dbt_task(runs=runs)]))
        [found] = unknowns(graph)
        assert (found.subject, found.reference) == (f"{JOB}.build", f"{S}.gone")
        assert "the manifest in the graph does not have it; it may be stale" in found.reason

    def test_sql_that_is_not_what_the_reader_writes(self, graph):
        tables = [
            ["impact_shop", "main", "orders"],
            ["impact_shop", "main"],
            [None, None, ""],
            [None, 3, "orders"],
            [None, None, "x" * 5000],
            "orders",
        ]
        tasks = [
            dbt_task(),
            dbt_task(
                key="a", dbt=False, runs=[], sql={"file": "a.sql", "line": 1, "reads": tables}
            ),
            dbt_task(key="b", dbt=False, runs=[], sql={"file": 3, "line": 1, "reads": tables}),
            dbt_task(key="c", dbt=False, runs=[], sql={"file": "c.sql", "line": 0}),
            dbt_task(key="d", dbt=False, runs=[], sql={"file": "d.sql", "line": 1, "reads": 3}),
        ]
        self.linked(graph, job(tasks=tasks))
        found = graph.in_edges(f"{S}.orders", (EdgeKind.CONSUMES,))
        assert {e.upstream for e in found if e.upstream.startswith("databricks:")} == {f"{JOB}.a"}

    def test_unknowns_that_are_not_what_the_reader_writes(self, graph):
        bad = [
            {"category": "no such category", "reason": "r", "file": JOBS, "line": 1},
            {"category": "sql", "reason": "r", "file": JOBS},
            {"category": "sql", "reason": 3, "file": JOBS, "line": 2},
            "not an unknown",
        ]
        self.linked(
            graph,
            job(tasks=[dbt_task(unknowns=bad)], unknowns=bad),
            unknowns=bad,
        )
        found = {(u.subject, u.reason.split(". ")[0]) for u in unknowns(graph)}
        assert found == {
            (f"{JOB}.build", f"../{JOBS}:2: not read"),
            (JOB, f"../{JOBS}:2: not read"),
            (f"databricks:../{JOBS}", f"../{JOBS}:2: not read"),
        }

    def test_a_job_or_task_read_twice_is_one_node(self, graph):
        """Two bundles with one ID name cannot be (D-t), but a read is not trusted to say so."""
        summary = self.linked(
            graph,
            job(tasks=[dbt_task(), dbt_task()], target=None),
            job(tasks=[dbt_task()]),
        )
        assert (summary.pipelines, summary.tasks) == (1, 1)
        assert graph.nodes[JOB].properties["notes"] == []

    def test_a_task_with_no_key_runs_after_nothing(self, graph):
        tasks = [
            dbt_task(),
            dbt_task(key="", depends_on=[{"key": "build", "file": JOBS, "line": 9}]),
        ]
        self.linked(graph, job(tasks=tasks))
        assert graph.out_edges(f"{JOB}.build", (EdgeKind.TASK_DEPENDS_ON,)) == []
        assert [u.reference for u in unknowns(graph)] == ["value not known"]

    def test_order_and_runs_that_are_not_what_the_reader_writes(self, graph):
        tasks = [
            dbt_task(),
            dbt_task(
                key="after",
                dbt=False,
                runs=[],
                depends_on=[{"key": "build"}, {"key": 3, "file": JOBS, "line": 9}, "x"],
                job=3,
                pipeline="",
            ),
        ]
        self.linked(graph, job(tasks=tasks))
        assert graph.out_edges(f"{JOB}.build", (EdgeKind.TASK_DEPENDS_ON,)) == []
        [found] = unknowns(graph)
        assert found.reference == "task order" and "it runs after 3, which" in found.reason

    def test_annotations_that_are_not_declared_tasks(self, graph):
        summary = READER.link(
            graph,
            {
                "annotations": {
                    "file": 3,
                    "tasks": [
                        {"dag_id": "p", "task": 3},
                        {"dag_id": "", "task": "t"},
                        {"dag_id": "p" * 5000, "task": "t"},
                        {"dag_id": "p", "task": "t", "owner": 3, "consumes": [f"{S}.orders", 4]},
                    ],
                    "acknowledged": "x",
                }
            },
        )
        task = graph.nodes["databricks:p.t"]
        assert task.owner is None
        [edge] = graph.out_edges(task.id, (EdgeKind.CONSUMES,))
        assert edge.downstream == f"{S}.orders" and edge.evidence[0].location is None
        assert summary.analysed and summary.reason is None
