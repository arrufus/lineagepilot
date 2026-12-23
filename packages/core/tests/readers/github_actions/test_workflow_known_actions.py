"""An action of others whose inputs say what dbt command it runs (LP-deda): ``mwhitaker/dbt-action``
runs ``dbt_command`` in ``dbt_project_folder``, as its own files show. Any other action that runs
dbt is still ``call_not_followed``: test_workflow_unknowns.py."""

from __future__ import annotations

import json

import pytest
from github_support import (
    ACTION,
    JOB,
    WORKFLOW,
    S,
    build,
    composite,
    job,
    line_of,
    linked,
    out,
    read,
    reasons,
    runs,
)

from lineagepilot_core.graph.model import Confidence, EdgeKind
from lineagepilot_core.readers.github_actions.steps import KNOWN_ACTIONS

NOTE = (
    "run by the action mwhitaker/dbt-action, which runs its dbt_command in its dbt_project_folder"
)
ALL_MODELS = {
    "broken_report",
    "customer_revenue",
    "metricflow_time_spine",
    "order_counts",
    "orders",
    "revenue_tiers",
    "stg_customers",
    "stg_orders",
}


def action(given: str, uses: str = "mwhitaker/dbt-action@master", more: str = "") -> str:
    """A workflow whose job uses the action, with ``given`` in its ``with:``."""
    return build(f"- uses: {uses}\n  with: {{{given}}}\n{more}")


class TestItsInputs:
    def test_the_command_runs_in_the_folder(self, repo):
        text = action("dbt_command: dbt run -s orders, dbt_project_folder: dbt")
        graph, scan = linked(repo, text)
        [link] = job(scan)["runs"]
        assert (runs(scan), reasons(job(scan))) == ([["orders"]], [])
        assert (link["project_path"], link["confidence"], link["notes"][0]) == (
            "dbt",
            "inferred",
            NOTE,
        )
        edge = out(graph, JOB)[(EdgeKind.ORCHESTRATES, f"{S}.orders")]
        [evidence] = edge.evidence
        assert evidence.confidence is Confidence.INFERRED
        assert evidence.location.start_line == line_of(text, "- uses:") - 1

    def test_the_folder_where_the_container_has_the_repository(self, repo):
        text = action("dbt_command: dbt run -s orders, dbt_project_folder: /github/workspace/dbt/")
        assert runs(read(repo, text)) == [["orders"]]

    def test_a_flag_that_names_where_the_container_has_the_repository(self, repo):
        command = "dbt run -s orders --project-dir /github/workspace/dbt"
        scan = read(repo, action(f"dbt_command: {command}, dbt_project_folder: /tmp"))
        [link] = job(scan)["runs"]
        assert (runs(scan), link["project_path"]) == ([["orders"]], "dbt")
        # Shown as the repository's path, never this machine's
        assert link["command"] == "run -s orders --project-dir dbt"
        assert str(repo) not in json.dumps(scan)

    def test_the_folder_may_be_left_to_its_default_the_repository(self, repo):
        text = action("dbt_command: dbt run -s orders --project-dir dbt")
        assert runs(read(repo, text)) == [["orders"]]

    def test_the_command_may_be_left_to_its_default(self, repo):
        scan = read(repo, action("dbt_project_folder: dbt"))
        [link] = job(scan)["runs"]
        assert link["command"] == "run --profiles-dir ."
        assert set(runs(scan)[0]) == ALL_MODELS

    def test_and_both_may(self, repo):
        scan = read(repo, build("- uses: mwhitaker/dbt-action@v1.7.3\n"))
        assert job(scan)["runs"][0]["command"] == "run --profiles-dir ."

    def test_a_command_that_runs_no_model_is_no_unknown(self, repo):
        scan = read(repo, action("dbt_command: dbt deps, dbt_project_folder: dbt"))
        [link] = job(scan)["runs"]
        assert (link["status"], link["resolved_nodes"], reasons(job(scan))) == (
            "resolved",
            [],
            [],
        )

    def test_names_in_any_case(self, repo):
        text = action(
            "DBT_COMMAND: dbt run -s orders, Dbt_Project_Folder: dbt", "MWhitaker/DBT-Action@v1"
        )
        assert runs(read(repo, text)) == [["orders"]]

    def test_what_env_sets_is_filled_in(self, repo):
        text = build(
            "- uses: mwhitaker/dbt-action@master\n"
            "  with: {dbt_command: 'dbt run -s ${{ env.MODELS }}', dbt_project_folder: dbt}\n",
            "env: {MODELS: orders}\n",
        )
        assert runs(read(repo, text)) == [["orders"]]

    def test_a_condition_is_noted(self, repo):
        text = action(
            "dbt_command: dbt run -s orders, dbt_project_folder: dbt",
            more="  if: github.ref == 'refs/heads/main'\n",
        )
        [link] = job(read(repo, text))["runs"]
        assert link["notes"][:2] == ["only if github.ref == 'refs/heads/main'", NOTE]

    def test_in_a_composite_action_of_the_workspace(self, repo):
        files = {
            ACTION: composite(
                "- uses: mwhitaker/dbt-action@master\n"
                "  with: {dbt_command: dbt run -s orders, dbt_project_folder: dbt}\n"
            ),
            WORKFLOW: build("- uses: ./.github/actions/dbt\n"),
        }
        assert runs(read(repo, files)) == [["orders"]]


class TestWhatItCannotRun:
    @pytest.mark.parametrize(
        "command",
        [
            "dbt deps && dbt run",
            "dbt run; dbt test",
            'dbt run -s "orders"',
            "dbt run -s $MODELS",
            "dbt run # nightly",
            "dbt run | tee log",
        ],
    )
    def test_shell_syntax_is_an_unknown(self, repo, command):
        quoted = command.replace("'", "''")
        text = action(f"dbt_command: '{quoted}', dbt_project_folder: dbt")
        [(category, reason, line)] = reasons(job(read(repo, text)))
        assert category == "not_literal"
        assert reason == (
            "the action mwhitaker/dbt-action splits dbt_command into one command's words, with "
            f"no shell, and this one has a shell's syntax: {command}"
        )
        assert line == line_of(text, "- uses:")

    def test_a_matrix_in_the_command_is_a_loop(self, repo):
        text = action("dbt_command: 'dbt run -s ${{ matrix.model }}', dbt_project_folder: dbt")
        [(category, reason, _)] = reasons(job(read(repo, text)))
        assert category == "loop_or_factory"
        assert "${{ matrix.model }}" in reason

    def test_a_folder_given_by_an_expression(self, repo):
        text = action("dbt_command: dbt run -s orders, dbt_project_folder: '${{ matrix.dir }}'")
        [link] = job(read(repo, text))["runs"]
        # The workspace has one dbt project, which is taken, as for a run: step
        assert "GitHub Actions expression in dbt_project_folder: ${{ matrix.dir }}" in link["notes"]

    def test_a_folder_elsewhere_in_the_container(self, repo):
        text = action("dbt_command: dbt run -s orders, dbt_project_folder: /opt/dbt")
        [link] = job(read(repo, text))["runs"]
        assert (
            "dbt_project_folder /opt/dbt is in the action's container, not the repository"
            in link["notes"]
        )

    @pytest.mark.parametrize(
        "given", ["dbt_command: [dbt, run]", "dbt_command: ''", "dbt_project_folder: '  '"]
    )
    def test_an_input_that_is_not_text_or_is_empty(self, repo, given):
        [(category, reason, _)] = reasons(job(read(repo, action(given))))
        assert category == "not_literal"
        assert reason.startswith("the action mwhitaker/dbt-action is given ")

    def test_an_expression_never_closed(self, repo):
        text = action("dbt_command: 'dbt run -s ${{ env.X', dbt_project_folder: dbt")
        [(_, reason, _)] = reasons(job(read(repo, text)))
        assert reason == (
            "an expression in the action mwhitaker/dbt-action's dbt_command is opened and never "
            "closed"
        )

    def test_one_too_long(self, repo, monkeypatch):
        from lineagepilot_core.readers.github_actions import environment

        monkeypatch.setattr(environment, "MAX_TEXT", 40)
        text = build(
            "- uses: mwhitaker/dbt-action@master\n"
            "  with: {dbt_command: 'dbt run -s ${{ env.A }}', dbt_project_folder: dbt}\n",
            "env: {A: '${{ env.B }}${{ env.B }}${{ env.B }}', B: 'xxxxxxxxxxxxxxxxxxxxxxxx'}\n",
        )
        [(category, reason, _)] = reasons(job(read(repo, text)))
        assert category == "limit"
        assert reason.startswith("the action mwhitaker/dbt-action's dbt_command is over ")

    def test_a_command_that_is_not_dbt_names_dbt(self, repo):
        text = action("dbt_command: echo dbt, dbt_project_folder: dbt")
        assert reasons(job(read(repo, text))) == [
            (
                "call_not_followed",
                "the action mwhitaker/dbt-action runs echo dbt, which is no dbt command",
                line_of(text, "- uses:"),
            )
        ]

    def test_one_that_does_not_is_only_counted(self, repo):
        record = job(read(repo, action("dbt_command: make build, dbt_project_folder: dbt")))
        assert (record["runs"], record["unknowns"], record["opaque"]) == ([], [], True)


def test_the_list_is_short_and_pinned():
    assert set(KNOWN_ACTIONS) == {"mwhitaker/dbt-action"}
