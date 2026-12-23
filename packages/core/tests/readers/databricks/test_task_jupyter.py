"""A job's Jupyter notebook (LP-ux23): read as its language says. One in Python as a Python
notebook, its Python one module at its lines in the file and its SQL cells at theirs; one in SQL
cell by cell, as a SQL notebook. Any other cell is one unknown, at the first of them."""

from __future__ import annotations

import json

import pytest
from databricks_support import JOB, JOBS, S, linked, nightly, read, reasons, task

from lineagepilot_core.graph.model import EdgeKind
from lineagepilot_core.readers.databricks.link import PYTHON_READS, READS

NB = "src/report.ipynb"
TASK = "- task_key: t\n  notebook_task:\n    notebook_path: ../src/report.ipynb\n"


def jupyter(*cells: str, language: str = "python") -> str:
    """A notebook as Databricks exports one, a cell's source a list of its lines, one to a line of
    the file. A cell that starts ``# `` is Markdown."""

    def cell(source: str) -> dict:
        kind = "markdown" if source.startswith("# ") else "code"
        found = {"cell_type": kind, "metadata": {}}
        if kind == "code":
            found |= {"execution_count": None, "outputs": []}
        return found | {"source": source.splitlines(keepends=True)}

    notebook = {
        "cells": [cell(source) for source in cells],
        "metadata": {
            "application/vnd.databricks.v1+notebook": {"language": language},
            "language_info": {"name": "python"},
        },
        "nbformat": 4,
        "nbformat_minor": 0,
    }
    return json.dumps(notebook, indent=1) + "\n"


def line(text: str, needle: str) -> int:
    return next(n for n, written in enumerate(text.splitlines(), 1) if needle in written)


def ran(repo, text: str, tasks: str = TASK):
    scan = read(repo, {JOBS: nightly(tasks), NB: text})
    assert scan["problems"] == []
    return task(scan, "t")


def tables(record, side: str = "reads") -> list[tuple[str, int]]:
    return [(".".join(p or "?" for p in r["table"]), r["line"]) for r in record["python"][side]]


class TestInPython:
    def test_its_tables_at_their_lines(self, repo):
        text = jupyter(
            "# Report",
            "df = spark.table('a.b.c')",
            "%sql\nINSERT INTO a.b.t SELECT * FROM a.b.s",
            "df.write.saveAsTable('a.b.u')",
        )
        record = ran(repo, text)
        assert record["code"] == NB
        assert tables(record) == [("a.b.c", line(text, "a.b.c")), ("a.b.s", line(text, "%sql"))]
        assert tables(record, "writes") == [
            ("a.b.u", line(text, "a.b.u")),
            ("a.b.t", line(text, "%sql")),
        ]
        assert reasons(record) == []

    def test_with_the_widgets_the_job_gives(self, repo):
        text = jupyter("spark.table(f\"{dbutils.widgets.get('c')}.main.orders\")")
        record = ran(repo, text, TASK + "    base_parameters: {c: prod}\n")
        assert tables(record) == [("prod.main.orders", line(text, "spark.table"))]

    @pytest.mark.parametrize(
        ("cell", "magic"),
        [
            ("%sh\nls", "%sh"),
            ("!pip list", "%sh"),
            ("x = 1\n%run ./setup", "%run"),
            ("%scala\n1", "%scala"),
        ],
    )
    def test_another_cell_is_one_unknown_at_it(self, repo, cell, magic):
        text = jupyter("spark.table('a.b.c')", cell)
        record = ran(repo, text)
        assert tables(record) == [("a.b.c", line(text, "a.b.c"))]
        [(category, reason, at)] = reasons(record)
        assert category == "shell_script" and f"({magic})" in reason
        assert at == line(text, cell.split("\n")[0])

    def test_its_links_are_at_the_file(self, repo):
        text = jupyter(
            "x = 1",
            "%sql\nSELECT * FROM impact_shop.main.orders",
            "spark.table('impact_shop.main.customer_revenue')",
        )
        graph, _ = linked(repo, {JOBS: nightly(TASK), NB: text})
        edge = graph.edge(EdgeKind.CONSUMES, f"{JOB}.t", f"{S}.orders")
        assert edge.transformation == READS
        assert edge.evidence[0].location.path == f"../{NB}"
        assert edge.evidence[0].location.start_line == line(text, "%sql") - 1
        python = graph.edge(EdgeKind.CONSUMES, f"{JOB}.t", f"{S}.customer_revenue")
        assert python.transformation == PYTHON_READS
        assert python.evidence[0].location.start_line == line(text, "customer_revenue") - 1

    def test_a_one_line_sql_cell(self, repo):
        text = jupyter("%sql SELECT * FROM a.b.c")
        assert tables(ran(repo, text)) == [("a.b.c", line(text, "%sql"))]

    def test_a_run_cell_is_followed(self, repo):
        shared = "# Databricks notebook source\nTABLE = 'a.b.shared'\nspark.table('a.b.setup')\n"
        text = jupyter("%run ./setup", "spark.table(TABLE)")
        scan = read(repo, {JOBS: nightly(TASK), NB: text, "src/setup.py": shared})
        record = task(scan, "t")
        assert [
            (".".join(r["table"]), r["line"], r.get("file")) for r in record["python"]["reads"]
        ] == [
            ("a.b.setup", 3, "src/setup.py"),
            ("a.b.shared", line(text, "spark.table(TABLE)"), None),
        ]
        assert reasons(record) == []

    def test_a_run_of_a_jupyter_notebook_and_what_comes_after(self, repo):
        helpers = jupyter("PREFIX = 'a.b'", "%sql\nSELECT * FROM a.b.helper_sql")
        text = jupyter("%run ./helpers", "x = 1\ny = 2", "spark.table(f'{PREFIX}.after')")
        files = {JOBS: nightly(TASK), NB: text, "src/helpers.ipynb": helpers}
        record = task(read(repo, files), "t")
        found = [
            (".".join(r["table"]), r["line"], r.get("file")) for r in record["python"]["reads"]
        ]
        assert found == [
            ("a.b.after", line(text, "{PREFIX}.after"), None),
            ("a.b.helper_sql", line(helpers, "%sql"), "src/helpers.ipynb"),
        ]
        assert reasons(record) == []

    def test_a_source_notebook_runs_a_jupyter_one(self, repo):
        helpers = jupyter("T = 'a.b.from_jupyter'")
        code = (
            "# Databricks notebook source\n# MAGIC %run ./helpers\n\n# COMMAND ----------\n\n"
            "spark.table(T)\n"
        )
        tasks = "- task_key: t\n  notebook_task:\n    notebook_path: ../src/main.py\n"
        files = {JOBS: nightly(tasks), "src/main.py": code, "src/helpers.ipynb": helpers}
        record = task(read(repo, files), "t")
        assert [(".".join(r["table"]), r["line"]) for r in record["python"]["reads"]] == [
            ("a.b.from_jupyter", 6)
        ]

    def test_a_run_cell_that_cannot_be_followed(self, repo):
        text = jupyter("%run ./missing")
        [(category, reason, at)] = reasons(ran(repo, text))
        assert (category, at) == ("not_literal", line(text, "%run"))
        assert "runs src/missing, which is not in the workspace" in reason


class TestInSql:
    def test_cell_by_cell(self, repo):
        text = jupyter(
            "INSERT INTO a.b.t SELECT * FROM a.b.s", "SELECT * FROM a.b.c", language="sql"
        )
        record = ran(repo, text)
        assert record["sql"]["file"] == NB
        assert record["sql"]["reads"] == [["a", "b", "c"], ["a", "b", "s"]]
        assert record["sql"]["writes"] == [["a", "b", "t"]]
        assert record["python"] is None

    def test_a_python_cell_in_it_is_an_unknown(self, repo):
        text = jupyter("SELECT * FROM a.b.c", "%python\nspark.table('a.b.d')", language="sql")
        [(category, reason, at)] = reasons(ran(repo, text))
        assert category == "shell_script" and "(%python)" in reason
        assert at == line(text, "%python")


class TestNotRead:
    def test_one_in_another_language(self, repo):
        [(category, reason, _)] = reasons(ran(repo, jupyter("1 + 1", language="scala")))
        assert category == "shell_script"
        assert reason == f"the notebook {NB} is in scala, and only SQL and Python are read"

    def test_one_that_is_no_notebook(self, repo):
        [(category, reason, _)] = reasons(ran(repo, "{}"))
        assert category == "syntax_error"
        assert reason.startswith(f"the notebook {NB} is not a Jupyter notebook")
