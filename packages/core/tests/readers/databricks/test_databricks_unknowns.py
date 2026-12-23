"""Databricks' unknowns (task 10.5): each at the line that causes it, with the lineage.yml entry
that answers it; a table name several relations end with (D-m); and tasks declared with
``tool: databricks``."""

from __future__ import annotations

import pytest
from databricks_support import (
    JOB,
    JOBS,
    RAW_ORDERS,
    READER,
    S,
    line_of,
    linked,
    nightly,
    out,
    unknowns,
    write,
)

from lineagepilot_core.analysis.impact import impact
from lineagepilot_core.graph.model import (
    DATABRICKS,
    Confidence,
    EdgeKind,
    Node,
    NodeKind,
    Origin,
)
from lineagepilot_core.indexer import index_project
from lineagepilot_core.readers.airflow.link import link_airflow
from lineagepilot_core.readers.airflow.scan import scan_airflow
from lineagepilot_core.readers.common.categories import explanation

# A task that runs dbt, so that the job is in the graph whatever the other task is
BUILD = """
- task_key: build
  dbt_task:
    project_directory: ../dbt
    commands: [dbt run --select orders]
"""
DECLARED = (
    "pipelines:\n  - pipeline_id: shop/job/nightly\n    tool: databricks\n    tasks:\n"
    "      - {{task_id: {task}, consumes: [model.impact_shop.orders]}}\n"
)

# Each pattern: (the job's tasks, anything else the job says, the unknown's label, its task, the
# text on the line that causes it, words in the reason, and the lineage.yml that answers it, with
# that line as {line}). A task that does not run dbt is in a job with one that does, so that the
# job is in the graph.
PATTERNS = {
    "a dbt project from Git": (
        "- task_key: t\n  dbt_task:\n    source: GIT\n    commands: [dbt run]\n",
        "",
        "remote manifest",
        "t",
        "source: GIT",
        "the dbt project is checked out from the job's Git source when the job runs",
        "acknowledged:\n  - {{file: resources/nightly.yml, line: {line}}}\n",
    ),
    "a job with a Git source": (
        "- task_key: t\n  dbt_task: {commands: [dbt run]}\n",
        "git_source: {git_url: 'https://example.com/shop.git', git_provider: gitHub}\n",
        "remote manifest",
        "t",
        "dbt_task:",
        "the dbt project is checked out from the job's Git source when the job runs",
        "acknowledged:\n  - {{dag_id: shop/job/nightly}}\n",
    ),
    "a saved query": (
        BUILD + "- task_key: t\n  sql_task: {warehouse_id: w, query: {query_id: q1}}\n",
        "",
        "service object",
        "t",
        "sql_task:",
        "it runs the query q1, saved in the Databricks workspace",
        "acknowledged:\n  - {{task_id: t}}\n",
    ),
    "a notebook that is not there": (
        BUILD + "- task_key: t\n  notebook_task: {notebook_path: ../src/report.scala}\n",
        "",
        "value not known",
        "t",
        "notebook_task:",
        "the notebook src/report.scala is not in the workspace",
        DECLARED.replace("{task}", "t"),
    ),
    "a loop": (
        BUILD + "- task_key: t\n  for_each_task:\n    inputs: '{{tasks.list.values.ids}}'\n"
        "    task: {task_key: i, notebook_task: {}}\n",
        "",
        "loop or factory",
        "t",
        "for_each_task:",
        "it runs its notebook_task once for each of its inputs",
        "acknowledged:\n  - {{dag_id: shop/job/nightly, task_id: t}}\n",
    ),
    "dbt in dbt's service": (
        "- task_key: t\n  dbt_cloud_task: {dbt_cloud_job_id: 42}\n",
        "",
        "service object",
        "t",
        "dbt_cloud_task:",
        "it runs the dbt job 42 in dbt's own service",
        "acknowledged:\n  - {{file: resources/nightly.yml}}\n",
    ),
    "a task type the CLI does not know": (
        BUILD + "- task_key: t\n  quantum_task: {qubits: 3}\n",
        "",
        "format version",
        "t",
        "quantum_task:",
        "quantum_task is not a task type the Databricks CLI 1.28.0 knows",
        "acknowledged:\n  - {{task_id: t}}\n",
    ),
    "a dynamic value": (
        "- task_key: t\n  dbt_task:\n    project_directory: ../dbt\n"
        "    commands: ['dbt run --select {{job.parameters.models}}']\n",
        "",
        "Jinja",
        "t",
        "dbt run",
        "Databricks dynamic value reference in --select",
        "acknowledged:\n  - {{file: resources/nightly.yml, line: {line}}}\n",
    ),
    "a selection that matches nothing": (
        "- task_key: t\n  dbt_task:\n    project_directory: ../dbt\n"
        "    commands: ['dbt run --select order_count+']\n",
        "",
        "selects nothing",
        "t",
        "dbt run",
        "order_count+ matches nothing dbt runs in this manifest: was a model renamed, or is",
        "acknowledged:\n  - {{file: resources/nightly.yml, line: {line}}}\n",
    ),
    "a retry of another task's run": (
        BUILD + "- task_key: t\n  depends_on: [{task_key: build}]\n  run_if: ALL_FAILED\n"
        "  dbt_task:\n    project_directory: ../dbt\n    commands: [dbt deps, dbt retry]\n",
        "",
        "unsupported selector",
        "t",
        "dbt retry",
        "dbt retry runs again what failed, or was skipped, in an earlier run of dbt",
        "acknowledged:\n  - {{file: resources/nightly.yml, line: {line}}}\n",
    ),
    "no project directory": (
        "- task_key: t\n  dbt_task: {commands: [dbt run --select orders]}\n",
        "",
        "no dbt project",
        "t",
        "dbt_task:",
        "no project_directory and the working directory is unknown",
        DECLARED.replace("{task}", "t"),
    ),
    "dbt commands for the job it runs": (
        BUILD + "- task_key: t\n  run_job_task:\n    job_id: '${resources.jobs.nightly.id}'\n"
        "    dbt_commands: [dbt run]\n",
        "",
        "other operator",
        "t",
        "dbt_commands",
        "it gives the job it runs dbt commands of its own (dbt_commands)",
        "acknowledged:\n  - {{task_id: t}}\n",
    ),
    "a task the job does not have": (
        BUILD + "- task_key: t\n  depends_on: [{task_key: ghost}]\n  condition_task: {}\n",
        "",
        "task order",
        "t",
        "ghost",
        "it runs after ghost, which is not a task of the job",
        "acknowledged:\n  - {{file: resources/nightly.yml, line: {line}}}\n",
    ),
    "a Python file whose name says dbt": (
        "- task_key: t\n  spark_python_task:\n    python_file: ../src/run_dbt.py\n",
        "",
        "dbt from Python",
        "t",
        "python_file",
        "what it is given (run_dbt.py) names dbt, and the code a spark_python_task runs is not",
        DECLARED.replace("{task}", "t"),
    ),
    "a jar that is given dbt": (
        "- task_key: t\n  spark_jar_task:\n    main_class_name: com.acme.Run\n"
        "    parameters: [dbt, build]\n",
        "",
        "other operator",
        "t",
        "parameters",
        "what it is given (dbt) names dbt, and the code a spark_jar_task runs is not analysed",
        "acknowledged:\n  - {{dag_id: shop/job/nightly, task_id: t}}\n",
    ),
}


def patterned(repo, name: str, answer: bool = False):
    tasks, job, _, _, needle, _, lineage = PATTERNS[name]
    text = nightly(tasks, job)
    line = line_of(text, needle)
    annotations = lineage.format(line=line) if answer else None
    # A second dbt project, so that a task that names none is not taken to run this one
    files = {JOBS: text, "src/report.py": "print(1)\n", "other/dbt_project.yml": "name: other\n"}
    graph, _ = linked(repo, files, annotations)
    return graph, line


class TestEachPattern:
    @pytest.mark.parametrize("name", list(PATTERNS))
    def test_it_is_an_unknown_at_the_line_that_causes_it(self, repo, name):
        _, _, label, key, _, words, _ = PATTERNS[name]
        graph, line = patterned(repo, name)
        found = [u for u in unknowns(graph) if u.reference == label]
        assert len(found) == 1, [(u.subject, u.reference, u.reason) for u in unknowns(graph)]
        [found] = found
        assert found.subject == f"{JOB}.{key}"
        assert found.reason.startswith(f"../{JOBS}:{line}: "), found.reason
        assert words in found.reason, found.reason
        assert found.evidence.origin is Origin.DATABRICKS_BUNDLE
        assert found.evidence.confidence is Confidence.HEURISTIC

    @pytest.mark.parametrize("name", list(PATTERNS))
    def test_the_annotation_file_answers_it(self, repo, name):
        label = PATTERNS[name][2]
        graph, _ = patterned(repo, name, answer=True)
        assert not [u for u in unknowns(graph) if u.reference == label]

    def test_an_answer_for_another_line_answers_nothing(self, repo):
        _, line = patterned(repo, "a dbt project from Git")
        answer = f"acknowledged:\n  - {{file: {JOBS}, line: {line + 1}}}\n"
        tasks, job = PATTERNS["a dbt project from Git"][:2]
        graph, _ = linked(repo, {JOBS: nightly(tasks, job)}, answer)
        assert [u.reference for u in unknowns(graph)] == ["remote manifest"]

    def test_an_answer_for_another_file_answers_nothing(self, repo):
        tasks, job = PATTERNS["a saved query"][:2]
        answer = "acknowledged:\n  - {file: databricks.yml}\n"
        graph, _ = linked(repo, {JOBS: nightly(tasks, job)}, answer)
        assert [u.reference for u in unknowns(graph)] == ["service object"]

    def test_an_answer_for_another_task_answers_nothing(self, repo):
        tasks, job = PATTERNS["a saved query"][:2]
        answer = "acknowledged:\n  - {task_id: build}\n"
        graph, _ = linked(repo, {JOBS: nightly(tasks, job)}, answer)
        assert [u.reference for u in unknowns(graph)] == ["service object"]

    def test_an_answer_for_another_job_answers_nothing(self, repo):
        write(
            repo, {"dbt/.lineagepilot/lineage.yml": "acknowledged:\n  - {dag_id: shop/job/other}\n"}
        )
        tasks, job = PATTERNS["a saved query"][:2]
        graph, _ = linked(repo, {JOBS: nightly(tasks, job)})
        assert [u.reference for u in unknowns(graph)] == ["service object"]

    def test_the_explanations_name_no_airflow_operator(self):
        for category in ("remote_manifest", "service_object", "shell_script", "format_version"):
            assert "Airflow" not in explanation(category)


class TestBundleUnknowns:
    def test_one_about_the_bundle_is_about_its_file(self, repo):
        write(
            repo,
            {
                "databricks.yml": "bundle: {name: shop}\n"
                "targets:\n  dev:\n    resources:\n      jobs:\n        nightly: {tasks: []}\n"
                "  prod: {}\n"
            },
        )
        graph, _ = linked(repo)
        [found] = unknowns(graph)
        assert found.subject == "databricks:../databricks.yml"
        assert found.reason.startswith("../databricks.yml:6: the job nightly is defined only by ")
        # Answered by its file
        graph, _ = linked(repo, annotations="acknowledged:\n  - {file: databricks.yml}\n")
        assert unknowns(graph) == []


class TestTableNames:
    def test_a_partial_name_several_relations_end_with(self, repo):
        """An unknown, not a guess (D-m), listed when impact reaches any of them."""
        graph = index_project(repo / "dbt").graph
        relation = "relation:impact_shop.archive.orders"
        graph.add_node(Node(relation, NodeKind.RELATION, relation))
        text = nightly("- task_key: report\n  sql_task: {file: {path: ../src/report.sql}}\n")
        graph, _ = linked(
            repo,
            {JOBS: text, "src/report.sql": "SELECT * FROM orders JOIN main.stg_orders USING (id)"},
            graph=graph,
        )
        assert set(out(graph, f"{JOB}.report")) == {(EdgeKind.CONSUMES, f"{S}.stg_orders")}
        [found] = unknowns(graph)
        assert (found.subject, found.reference) == (f"{JOB}.report", "value not known")
        assert found.reason.startswith(
            "../src/report.sql:1: the table name 'orders' is the end of 2 relations' names, "
            "impact_shop.archive.orders, impact_shop.main.orders."
        )
        # A reader of pipelines' unknown is listed for any change
        assert found in impact(graph, [f"{S}.orders"]).unknowns

    def test_so_many_that_some_are_left_unnamed(self, repo):
        graph = index_project(repo / "dbt").graph
        for i in range(5):
            relation = f"relation:impact_shop.s{i}.orders"
            graph.add_node(Node(relation, NodeKind.RELATION, relation))
        text = nightly("- task_key: report\n  sql_task: {file: {path: ../src/report.sql}}\n")
        graph, _ = linked(repo, {JOBS: text, "src/report.sql": "SELECT * FROM orders"}, graph=graph)
        [found] = unknowns(graph)
        assert "is the end of 6 relations' names, " in found.reason
        assert ", and 3 more." in found.reason


class TestAnnotations:
    def test_a_declared_task_the_reader_found_reads_and_runs_what_it_says(self, repo):
        graph, _ = linked(
            repo,
            {JOBS: nightly(BUILD)},
            "pipelines:\n  - pipeline_id: shop/job/nightly\n    tool: databricks\n"
            "    owner: data-eng\n    tasks:\n      - task_id: build\n"
            "        consumes: [model.impact_shop.stg_orders]\n"
            "        transforms: [model.impact_shop.order_counts]\n",
        )
        build = graph.nodes[f"{JOB}.build"]
        assert build.owner == "data-eng" and build.subkind == "dbt_task"
        found = {k: e.evidence[-1].origin for k, e in out(graph, build.id).items()}
        assert found == {
            (EdgeKind.ORCHESTRATES, f"{S}.orders"): Origin.DATABRICKS_BUNDLE,
            (EdgeKind.CONSUMES, f"{S}.stg_orders"): Origin.ANNOTATION,
            (EdgeKind.ORCHESTRATES, f"{S}.order_counts"): Origin.ANNOTATION,
        }
        [evidence] = graph.edge(EdgeKind.CONSUMES, build.id, f"{S}.stg_orders").evidence
        assert evidence.confidence is Confidence.DECLARED
        assert evidence.location.path == ".lineagepilot/lineage.yml"

    def test_a_declared_task_it_did_not_find_is_made(self, repo):
        graph, _ = linked(
            repo,
            annotations="pipelines:\n  - pipeline_id: shop/job/elsewhere\n    tool: databricks\n"
            "    tasks:\n      - task_id: landed\n"
            "        produces: [source.impact_shop.shop.raw_orders, model.impact_shop.orders]\n",
        )
        pipeline = graph.nodes["databricks:shop/job/elsewhere"]
        task = graph.nodes["databricks:shop/job/elsewhere.landed"]
        assert (pipeline.kind, task.kind) == (NodeKind.PIPELINE, NodeKind.TASK)
        assert task.properties["pipeline"] == "shop/job/elsewhere"
        assert set(out(graph, task.id)) == {
            (EdgeKind.LOADS, RAW_ORDERS),
            (EdgeKind.ORCHESTRATES, f"{S}.orders"),
        }
        # Declared, so analysed, though there is no bundle
        summary = graph.readers[DATABRICKS]
        assert summary.analysed and summary.reason is None

    def test_two_tasks_declared_in_one_job_are_both_its(self, repo):
        graph, _ = linked(
            repo,
            annotations="pipelines:\n  - pipeline_id: shop/job/elsewhere\n    tool: databricks\n"
            "    tasks:\n      - {task_id: a}\n      - {task_id: b}\n",
        )
        assert {n for n in graph.nodes if n.startswith("databricks:")} == {
            "databricks:shop/job/elsewhere",
            "databricks:shop/job/elsewhere.a",
            "databricks:shop/job/elsewhere.b",
        }

    def test_a_name_that_matches_nothing_is_an_unknown_and_is_taken_out_again(self, repo):
        annotations = (
            "pipelines:\n  - pipeline_id: loc\n    tool: databricks\n    tasks:\n"
            "      - {task_id: t, consumes: [model.impact_shop.gone]}\n"
        )
        graph, scan = linked(repo, annotations=annotations)
        [found] = unknowns(graph)
        assert found.subject == "databricks:loc.t" and found.evidence.origin is Origin.ANNOTATION
        assert found.reason == (
            "dbt/.lineagepilot/lineage.yml says this task consumes it, and no dbt node matches"
        )
        # The DAG scan, linked again, leaves the Databricks reader's alone
        link_airflow(graph, scan_airflow(repo / "dbt", repo))
        assert [u.subject for u in unknowns(graph)] == ["databricks:loc.t"]
        READER.link(graph, {**scan, "annotations": {}})
        assert unknowns(graph) == [] and "databricks:loc.t" not in graph.nodes

    def test_the_dag_scan_no_longer_says_databricks_has_no_reader(self, repo):
        write(
            repo,
            {
                "dbt/.lineagepilot/lineage.yml": "pipelines:\n  - pipeline_id: loc\n"
                "    tool: databricks\n    tasks:\n      - {task_id: t}\n"
            },
        )
        scan = scan_airflow(repo / "dbt", repo)
        assert not any("databricks" in p for p in scan["annotations"]["problems"])
