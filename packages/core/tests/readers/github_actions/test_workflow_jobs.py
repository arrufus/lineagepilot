"""A workflow and its jobs in the graph (task 10.8, design D-n and D-p): names and IDs, triggers
and crons, the order of jobs, and the workflows that others call."""

from __future__ import annotations

import pytest
from github_support import (
    CALLED,
    JOB,
    PIPELINE,
    READER,
    WORKFLOW,
    S,
    build,
    job,
    linked,
    out,
    read,
    reasons,
    runs,
    workflow,
    write,
)

from lineagepilot_core.graph.model import EdgeKind, MetadataGraph, NodeKind

DBT = "- run: dbt run -s orders\n"
CALL = "build:\n  uses: ./.github/workflows/build.yml\n"


def record(scan, file: str = WORKFLOW):
    [found] = [w for w in scan["workflows"] if w["file"] == file]
    return found


class TestNodes:
    def test_a_workflow_is_a_pipeline_and_its_jobs_are_tasks(self, repo):
        text = workflow(
            """
            lint:
              runs-on: x
              steps: [{run: ruff check}]
            build:
              name: Build the marts
              needs: [lint]
              runs-on: x
              defaults: {run: {working-directory: dbt}}
              steps: [{run: dbt run -s orders}]
            """,
            top="name: Nightly\n",
        )
        graph, _ = linked(repo, text)
        pipeline = graph.nodes[PIPELINE]
        assert (pipeline.kind, pipeline.subkind) == (NodeKind.PIPELINE, "workflow")
        assert (pipeline.name, pipeline.file_path) == ("Nightly", f"../{WORKFLOW}")
        assert pipeline.properties == {
            "pipeline": "dbt.yml",
            "line": 0,
            "col": 0,
            "triggers": ["schedule"],
            "cron": "0 5 * * *",
            "notes": [],
        }
        node = graph.nodes[JOB]
        assert (node.kind, node.subkind, node.name) == (NodeKind.TASK, "job", "build")
        assert (node.file_path, node.patch_path) == (f"../{WORKFLOW}", None)
        assert node.properties["pipeline"] == "dbt.yml" and node.properties["line"] == 8
        # A workflow that runs dbt has all its jobs, and their order
        assert set(out(graph, f"{PIPELINE}.lint")) == {(EdgeKind.TASK_DEPENDS_ON, JOB)}
        assert set(out(graph, JOB)) == {(EdgeKind.ORCHESTRATES, f"{S}.orders")}

    @pytest.mark.parametrize("name", ["", "name: ${{ github.ref }}\n", "name: [a]\n", "name: ''\n"])
    def test_one_with_no_name_to_show_has_its_files(self, repo, name):
        graph, _ = linked(repo, build(DBT, top=name))
        assert graph.nodes[PIPELINE].name == "dbt.yml"

    def test_names_in_ids_are_escaped(self, repo):
        graph, _ = linked(repo, {".github/workflows/a#b%.yml": build(DBT)})
        assert "github_actions:a%23b%25.yml.build" in graph.nodes

    def test_two_files_of_one_name_are_named_by_their_paths(self, repo):
        files = {f"{f}/.github/workflows/dbt.yml": build(DBT) for f in ("a", "b")}
        scan = READER.read(repo / "dbt", write(repo, files), ["a", "b"], None)
        names = [(w["id_name"], w["named_by_path"]) for w in scan["workflows"]]
        assert names == [
            ("a/.github/workflows/dbt.yml", True),
            ("b/.github/workflows/dbt.yml", True),
        ]
        graph = MetadataGraph()
        READER.link(graph, scan)
        pipeline = graph.nodes["github_actions:a%2F.github%2Fworkflows%2Fdbt.yml"]
        assert pipeline.properties["notes"] == [
            "named by its path, as another workflow file has its name"
        ]


class TestTriggers:
    @pytest.mark.parametrize(
        ("on", "triggers", "only"),
        [
            ("on: push\n", ["push"], False),
            ("on: pull_request\n", ["pull_request"], True),
            ("on: [push, pull_request]\n", ["push", "pull_request"], False),
            ("on: [pull_request_target, merge_group]\n",
             ["pull_request_target", "merge_group"], True),
            ("on: {pull_request: {branches: [main]}}\n", ["pull_request"], True),
            ("on: {pull_request: null, schedule: [{cron: x}]}\n",
             ["pull_request", "schedule"], False),
            ("on: {pull_request_review: , pull_request_review_comment: }\n",
             ["pull_request_review", "pull_request_review_comment"], True),
            # What calls it is a job of the workflow that does: alone, it runs on pull requests
            ("on: {workflow_call: , pull_request: }\n", ["workflow_call", "pull_request"], True),
            ("on: {workflow_call: , workflow_dispatch: }\n",
             ["workflow_call", "workflow_dispatch"], False),
            ("", [], False),
            ("on: 7\n", [], False),
            ("on: [[push], push, push]\n", ["push"], False),
        ],
    )  # fmt: skip
    def test_whether_it_runs_on_pull_requests_only(self, repo, on, triggers, only):
        graph, scan = linked(repo, build(DBT, on=on))
        found = record(scan)
        assert (found["triggers"], found["pull_request_only"]) == (triggers, only)
        properties = graph.nodes[PIPELINE].properties
        assert properties["triggers"] == triggers
        assert properties.get("pull_request_only", False) is only
        assert ("runs on pull requests only" in properties["notes"]) is only

    @pytest.mark.parametrize(
        ("schedule", "cron", "timezone"),
        [
            ('[{cron: "0 5 * * *"}]', "0 5 * * *", None),
            ('[{cron: "0 5 * * *"}, {cron: "0 9 * * 1"}]', ["0 5 * * *", "0 9 * * 1"], None),
            ('[{cron: "0 5 * * *", timezone: Europe/London}]', "0 5 * * *", "Europe/London"),
            ("[]", None, None),
            ("[{}, 7, {cron: }]", None, None),
        ],
    )
    def test_its_crons_are_in_its_properties(self, repo, schedule, cron, timezone):
        graph, _ = linked(repo, build(DBT, on=f"on: {{schedule: {schedule}}}\n"))
        properties = graph.nodes[PIPELINE].properties
        assert (properties.get("cron"), properties.get("timezone")) == (cron, timezone)


class TestReusableWorkflows:
    def test_the_callers_job_has_its_steps_and_its_file(self, repo):
        files = {
            WORKFLOW: workflow(
                "lint: {runs-on: x, steps: [{run: ls}]}\n" + CALL + "  needs: lint\n"
            ),
            CALLED: build(DBT, on="on: workflow_call\n"),
        }
        graph, scan = linked(repo, files)
        # It has no node of its own: its steps are the evidence of the job that calls it (D-p)
        pipelines = [n.id for n in graph.nodes.values() if n.kind is NodeKind.PIPELINE]
        assert "github_actions:build.yml" not in pipelines
        assert [w["file"] for w in scan["workflows"]] == [WORKFLOW]
        node = graph.nodes[JOB]
        assert (node.file_path, node.patch_path) == (f"../{WORKFLOW}", f"../{CALLED}")
        assert graph.readers["github_actions"].unlinked == 0

    def test_it_has_its_own_env_and_not_its_callers(self, repo):
        files = {
            WORKFLOW: workflow(CALL, top="env: {MODELS: staging}\n"),
            CALLED: build("- run: dbt run -s $MODELS\n", on="on: workflow_call\n"),
        }
        assert runs(read(repo, files))[0][0] == "not_literal"
        files[CALLED] = build(
            "- run: dbt run -s $MODELS\n", on="on: workflow_call\n", top="env: {MODELS: orders}\n"
        )
        assert runs(read(repo, files)) == [["orders"]]

    def test_each_caller_has_its_steps(self, repo):
        files = {
            WORKFLOW: workflow(CALL),
            ".github/workflows/other.yml": workflow(CALL, on="on: pull_request\n"),
            CALLED: build(DBT, on="on: workflow_call\n"),
        }
        scan = read(repo, files)
        for of in (WORKFLOW, ".github/workflows/other.yml"):
            assert len(job(scan, of=of)["runs"]) == 1
        assert [w["pull_request_only"] for w in scan["workflows"]] == [False, True]

    def test_one_with_other_triggers_has_its_own_rows_too(self, repo):
        files = {
            WORKFLOW: workflow(CALL),
            CALLED: build(DBT, on="on: {workflow_call: , push: }\n"),
        }
        graph, _ = linked(repo, files)
        assert {JOB, "github_actions:build.yml.build"} <= set(graph.nodes)

    def test_one_that_nothing_here_calls_is_said(self, repo):
        graph, scan = linked(repo, {CALLED: build(DBT, on="on: workflow_call\n")})
        assert not [n for n in graph.nodes.values() if n.tool == "github_actions"]
        summary = graph.readers["github_actions"]
        assert summary.unlinked == 1 and summary.problems == (
            f"{CALLED} runs dbt and only runs when another workflow calls it, and no workflow "
            "read here does",
        )
        # One that runs no dbt is only counted
        scan = read(repo, {CALLED: build("- run: ls ./\n", on="on: workflow_call\n")})
        assert scan["problems"] == [] and record(scan, CALLED)["jobs"] == []

    def test_a_job_of_it_that_never_runs_is_not_read(self, repo):
        files = {
            WORKFLOW: workflow(CALL),
            CALLED: build(DBT, "if: false\n", on="on: workflow_call\n"),
        }
        assert job(read(repo, files))["runs"] == []

    def test_one_given_a_dbt_command_it_does_not_show_is_unknown(self, repo):
        files = {
            WORKFLOW: workflow(CALL + "  with: {command: dbt build}\n"),
            CALLED: build("- run: ./run ${{ inputs.command }}\n", on="on: workflow_call\n"),
        }
        [(category, reason, _)] = reasons(job(read(repo, files)))
        assert category == "call_not_followed" and "is given a dbt command" in reason

    def test_one_that_cannot_be_parsed_is_the_callers_unknown(self, repo):
        files = {WORKFLOW: workflow(CALL), CALLED: "on: workflow_call\njobs: {dbt: [\n"}
        scan = read(repo, files)
        [(category, reason, _)] = reasons(job(scan))
        assert category == "syntax_error" and "the YAML cannot be parsed" in reason
        assert job(scan)["code"] == CALLED

    def test_workflows_that_call_each_other_end(self, repo):
        files = {
            WORKFLOW: workflow("build:\n  uses: ./.github/workflows/build.yml\n", on="on: push\n"),
            CALLED: workflow(
                "dbt:\n  uses: ./.github/workflows/dbt.yml\n", on="on: {workflow_call: , push: }\n"
            ),
        }
        scan = read(repo, files)
        assert [len(w["jobs"]) for w in scan["workflows"]] == [1, 1]

    def test_an_action_in_one_is_a_second_level(self, repo):
        files = {
            WORKFLOW: workflow(CALL),
            CALLED: build("- uses: ./.github/actions/dbt\n", on="on: workflow_call\n"),
            ".github/actions/dbt/action.yml": "runs: {using: composite, steps: [{run: dbt run}]}\n",
        }
        [(category, reason, _)] = reasons(job(read(repo, files)))
        assert category == "call_not_followed" and "calls are followed one level" in reason


class TestNotWorkflows:
    @pytest.mark.parametrize(
        "jobs",
        [
            "jobs: [dbt]\n",
            "jobs: {build: dbt}\n",
            "jobs: dbt\n",
            "",
            "jobs: {build: {steps: dbt}}\n",
        ],
    )
    def test_a_file_with_no_jobs_to_read_is_counted(self, repo, jobs):
        graph, _ = linked(repo, f"on: push\nname: dbt\n{jobs}")
        assert graph.readers["github_actions"].unlinked == 1
        assert not [n for n in graph.nodes.values() if n.tool == "github_actions"]

    def test_a_file_that_is_not_a_mapping_is_an_unknown(self, repo):
        graph, scan = linked(repo, "- dbt run\n")
        assert [(u["category"], u["reason"]) for u in scan["unknowns"]] == [
            ("syntax_error", "the file is not a mapping")
        ]
        assert graph.readers["github_actions"].unknowns == 1
