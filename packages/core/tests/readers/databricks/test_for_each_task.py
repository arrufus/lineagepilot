"""A ``for_each_task`` whose inputs are a literal list (LP-1r8j): its task is read once for each
input, as Databricks runs it, with ``{{input}}`` and ``{{input.<key>}}`` filled in. What each run
reads, writes and runs is the for_each_task's. Inputs the job gives when it runs, from a task value
or a job parameter, are still an unknown.
"""

from __future__ import annotations

import pytest
from databricks_support import JOB, JOBS, S, line_of, linked, nightly, out, read, reasons, task

from lineagepilot_core.graph.model import EdgeKind
from lineagepilot_core.readers.databricks.jobs import MAX_FOR_EACH_INPUTS

NB = "src/check.py"
HEADER = "# Databricks notebook source\n"
CHECK = (
    HEADER + "entity = dbutils.widgets.get('entity')\nspark.table(f'impact_shop.main.{entity}')\n"
)


def each(inputs: str, inner: str) -> str:
    """The job ``nightly``, whose task ``each`` runs ``inner`` once for each of ``inputs``."""
    return nightly(
        f"- task_key: each\n  for_each_task:\n    inputs: {inputs}\n    task:\n"
        f"      task_key: one\n{inner}"
    )


NOTEBOOK = "      notebook_task:\n        notebook_path: ../src/check.py\n"


def notebook(given: str = "'{{input}}'") -> str:
    return NOTEBOOK + f"        base_parameters: {{entity: {given}}}\n"


def tables(record) -> list[str]:
    return [".".join(r["table"]) for r in record["python"]["reads"]]


class TestALiteralList:
    def test_its_notebook_is_read_once_for_each_input(self, repo):
        scan = read(repo, {JOBS: each('\'["orders", "customer_revenue"]\'', notebook()), NB: CHECK})
        record = task(scan, "each")
        assert tables(record) == ["impact_shop.main.orders", "impact_shop.main.customer_revenue"]
        assert record["unknowns"] == [] and record["code"] == NB
        assert record["notes"] == ["its notebook_task is read once for each of its 2 inputs"]

    def test_its_tables_are_the_for_each_tasks_in_the_graph(self, repo):
        graph, _ = linked(
            repo, {JOBS: each('\'["orders", "customer_revenue"]\'', notebook()), NB: CHECK}
        )
        assert set(out(graph, f"{JOB}.each")) == {
            (EdgeKind.CONSUMES, f"{S}.orders"),
            (EdgeKind.CONSUMES, f"{S}.customer_revenue"),
        }

    def test_a_dbt_task_runs_what_each_selects(self, repo):
        dbt = (
            "      dbt_task:\n        project_directory: ../dbt\n"
            "        commands: ['dbt run --select {{input}}']\n"
        )
        graph, scan = linked(repo, {JOBS: each('\'["orders", "customer_revenue"]\'', dbt)})
        record = task(scan, "each")
        assert record["dbt"] is True and record["unknowns"] == []
        assert {
            (EdgeKind.ORCHESTRATES, f"{S}.orders"),
            (EdgeKind.ORCHESTRATES, f"{S}.customer_revenue"),
        } <= set(out(graph, f"{JOB}.each"))

    def test_a_key_of_each_input(self, repo):
        inputs = '\'[{"name": "orders"}, {"name": "customer_revenue", "n": 2}]\''
        record = task(
            read(repo, {JOBS: each(inputs, notebook("'{{input.name}}'")), NB: CHECK}), "each"
        )
        assert tables(record) == ["impact_shop.main.orders", "impact_shop.main.customer_revenue"]

    def test_a_key_an_input_does_not_have_is_known_only_when_the_job_runs(self, repo):
        text = each('\'[{"name": "orders"}]\'', notebook("'{{input.other}}'"))
        record = task(read(repo, {JOBS: text, NB: CHECK}), "each")
        [(category, why, _)] = reasons(record)
        assert category == "not_literal" and "{{input.other}}" in why

    def test_an_input_that_is_not_a_string_is_given_as_json(self, repo):
        code = HEADER + "spark.table(f\"impact_shop.main.t{dbutils.widgets.get('entity')}\")\n"
        record = task(read(repo, {JOBS: each("'[1, true]'", notebook()), NB: code}), "each")
        assert tables(record) == ["impact_shop.main.t1", "impact_shop.main.ttrue"]

    def test_a_list_a_variable_gives(self, repo):
        files = {
            "resources/variables.yml": "variables:\n  entities:\n    default: '[\"orders\"]'\n",
            JOBS: each("${var.entities}", notebook()),
            NB: CHECK,
        }
        assert tables(task(read(repo, files), "each")) == ["impact_shop.main.orders"]

    def test_an_empty_list_runs_nothing(self, repo):
        record = task(read(repo, {JOBS: each("'[]'", notebook()), NB: CHECK}), "each")
        assert (record["python"], record["unknowns"]) == (None, [])
        assert record["notes"] == ["its notebook_task is read once for each of its 0 inputs"]


class TestStillAnUnknown:
    @pytest.mark.parametrize(
        "inputs",
        [
            "'{{tasks.list.values.entities}}'",
            "'{{job.parameters.entities}}'",
            "'not json'",
            "'{\"a\": 1}'",
            "${var.missing}",
        ],
    )
    def test_inputs_known_only_when_the_job_runs(self, repo, inputs):
        text = each(inputs, notebook())
        record = task(read(repo, {JOBS: text, NB: CHECK}), "each")
        why = "it runs its notebook_task once for each of its inputs, known only when the job runs"
        assert [(c, w) for c, w, _ in reasons(record)][-1] == ("loop_or_factory", why)
        assert record["python"] is None

    def test_more_inputs_than_are_read(self, repo):
        many = ", ".join(str(n) for n in range(MAX_FOR_EACH_INPUTS + 1))
        text = each(f"'[{many}]'", notebook())
        record = task(read(repo, {JOBS: text, NB: CHECK}), "each")
        why = (
            f"it runs its notebook_task once for each of its {MAX_FOR_EACH_INPUTS + 1} inputs, "
            f"more than the {MAX_FOR_EACH_INPUTS} the reader reads"
        )
        assert reasons(record) == [("limit", why, line_of(text, "inputs"))]
