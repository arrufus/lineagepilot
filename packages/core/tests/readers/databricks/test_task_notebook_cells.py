"""A job's Python notebook's cells in another language (LP-e9bc): a %sql cell's tables, at its line,
as a SQL notebook's; and %run, which runs another notebook of the bundle, followed with the widgets
it gives. %sh and the rest stay one unknown."""

from __future__ import annotations

import pytest
from databricks_support import JOB, JOBS, S, linked, nightly, out, read, reasons, task

from lineagepilot_core.graph.model import EdgeKind
from lineagepilot_core.readers.databricks.jobs import MAX_RUN_DEPTH
from lineagepilot_core.readers.databricks.link import PYTHON_READS, READS, WRITES
from lineagepilot_core.readers.databricks.resources import magic_cells

NB = "src/report.py"
HEADER = "# Databricks notebook source\n"
CELL = "\n# COMMAND ----------\n\n"
TASK = "- task_key: t\n  notebook_task:\n    notebook_path: ../src/report.py\n"


def sql(*lines: str) -> str:
    return "# MAGIC %sql\n" + "".join(f"# MAGIC {line}\n" for line in lines)


def ran(repo, code: str, tasks: str = TASK, **files: str):
    """The record of the task ``t``, which runs the notebook ``code``; ``files`` are more of the
    bundle's, by their path under ``src`` with ``_`` for ``/``."""
    others = {f"src/{name.replace('__', '/')}": text for name, text in files.items()}
    scan = read(repo, {JOBS: nightly(tasks), NB: code, **others})
    assert scan["problems"] == []
    return task(scan, "t")


def tables(record, side: str = "reads") -> list[tuple[str, int, str | None]]:
    return [
        (".".join(p or "?" for p in r["table"]), r["line"], r.get("file"))
        for r in record["python"][side]
    ]


def line(text: str, needle: str) -> int:
    return next(n for n, written in enumerate(text.splitlines(), 1) if needle in written)


class TestTheCells:
    def test_each_with_its_magic_code_and_line(self):
        text = HEADER + "x = 1" + CELL + sql("SELECT 1", "FROM a") + CELL + "# MAGIC %sh ls\n"
        assert magic_cells(text) == [
            ("sql", "\nSELECT 1\nFROM a\n", line(text, "%sql")),
            ("sh", "ls\n", line(text, "%sh")),
        ]

    def test_none_in_a_file_that_is_no_notebook(self):
        assert magic_cells("# MAGIC %sql\n# MAGIC SELECT 1\n") == []

    def test_after_the_cells_title(self):
        text = HEADER + "x = 1" + CELL + "# DBTITLE 1,Load it\n" + sql("SELECT 1")
        assert magic_cells(text) == [("sql", "\nSELECT 1\n", line(text, "%sql"))]

    def test_a_magic_that_is_not_a_cells_first_line_starts_none(self):
        text = HEADER + "x = 1\n# MAGIC %sql\n"
        assert magic_cells(text) == []


class TestASqlCell:
    def test_its_tables_are_the_tasks_at_its_line(self, repo):
        code = (
            HEADER
            + "spark.table('a.b.c')"
            + CELL
            + sql("INSERT INTO a.b.t", "SELECT * FROM a.b.s JOIN a.b.u USING (id)")
        )
        record = ran(repo, code)
        at = line(code, "%sql")
        assert tables(record) == [("a.b.c", 2, None), ("a.b.s", at, None), ("a.b.u", at, None)]
        assert tables(record, "writes") == [("a.b.t", at, None)]
        assert [r.get("sql") for r in record["python"]["reads"]] == [None, True, True]
        assert reasons(record) == []

    def test_one_that_names_no_table_says_nothing(self, repo):
        record = ran(repo, HEADER + "spark.table('a.b.c')" + CELL + sql("SELECT 1"))
        assert reasons(record) == []

    def test_one_that_does_not_parse_is_an_unknown_at_its_line(self, repo):
        code = HEADER + sql("SELECT * FROM {{ t }}")
        [(category, reason, at)] = reasons(ran(repo, code))
        assert (category, at) == ("sql", line(code, "%sql"))
        assert reason.startswith(f"{NB}: ")

    def test_a_widget_has_the_value_the_job_gives(self, repo):
        tasks = TASK + "    base_parameters: {catalog: prod}\n"
        record = ran(repo, HEADER + sql("SELECT * FROM ${catalog}.main.orders"), tasks)
        [entry] = record["python"]["reads"]
        assert (entry["table"], entry["guessed"]) == (["prod", "main", "orders"], False)

    def test_one_that_is_not_given_is_a_guess(self, repo):
        record = ran(repo, HEADER + sql("SELECT * FROM ${catalog}.main.orders"))
        [entry] = record["python"]["reads"]
        assert entry["guessed"] is True

    def test_one_not_at_a_cells_start_is_an_unknown_not_dropped(self, repo):
        code = HEADER + "x = 1\n# MAGIC %sql\n# MAGIC SELECT * FROM a.b.c\n"
        [(category, reason, _)] = reasons(ran(repo, code))
        assert category == "shell_script" and "(%sql)" in reason

    def test_another_language_stays_an_unknown(self, repo):
        code = HEADER + "spark.table('a.b.c')" + CELL + sql("SELECT 1") + CELL + "# MAGIC %sh ls\n"
        [(category, reason, _)] = reasons(ran(repo, code))
        assert category == "shell_script"
        assert reason == f"the notebook {NB} has cells in another language (%sh), not read"


class TestRun:
    def test_the_notebook_it_runs_is_read(self, repo):
        other = HEADER + "spark.table('a.b.helper')\n"
        code = HEADER + "# MAGIC %run ./setup" + CELL + "spark.table('a.b.c')\n"
        record = ran(repo, code, **{"setup.py": other})
        # It runs first, in its place
        assert tables(record) == [
            ("a.b.helper", 2, "src/setup.py"),
            ("a.b.c", line(code, "a.b.c"), None),
        ]
        assert reasons(record) == []

    def test_with_the_widgets_it_gives(self, repo):
        other = HEADER + "spark.table(f\"{dbutils.widgets.get('c')}.main.orders\")\n"
        code = HEADER + '# MAGIC %run ./lib/load $c="prod" $unused=1\n'
        record = ran(repo, code, **{"lib__load.py": other})
        assert [t for t, _, _ in tables(record)] == ["prod.main.orders"]

    def test_and_the_tasks_own(self, repo):
        """It runs in the notebook's context, which has the job's widgets."""
        other = HEADER + "spark.table(f\"{dbutils.widgets.get('c')}.main.orders\")\n"
        tasks = TASK + "    base_parameters: {c: prod}\n"
        record = ran(repo, HEADER + "# MAGIC %run ./load\n", tasks, **{"load.py": other})
        assert [t for t, _, _ in tables(record)] == ["prod.main.orders"]

    def test_what_it_defines_the_notebook_uses(self, repo):
        other = HEADER + "TABLES = ['orders', 'customers']\ndef named(t):\n    return f'a.b.{t}'\n"
        code = HEADER + "# MAGIC %run ./shared" + CELL + "spark.table(named(TABLES[0]))\n"
        record = ran(repo, code, **{"shared.py": other})
        assert tables(record) == [("a.b.orders", line(code, "spark.table"), None)]
        assert reasons(record) == []

    def test_its_sql_cells_and_a_sql_notebook(self, repo):
        inner = HEADER + sql("SELECT * FROM a.b.nested")
        sql_nb = "-- Databricks notebook source\nINSERT INTO a.b.t SELECT * FROM a.b.s\n"
        code = HEADER + "# MAGIC %run ./inner" + CELL + "# MAGIC %run ./build\n"
        record = ran(repo, code, **{"inner.py": inner, "build.sql": sql_nb})
        assert ("a.b.nested", 2, "src/inner.py") in tables(record)
        assert ("a.b.s", 1, "src/build.sql") in tables(record)
        assert tables(record, "writes") == [("a.b.t", 1, "src/build.sql")]

    def test_what_it_does_not_say_is_at_its_line_in_its_file(self, repo):
        other = HEADER + "import sys\nspark.table(sys.argv[1])\n"
        record = ran(repo, HEADER + "# MAGIC %run ./load\n", **{"load.py": other})
        assert {(u["file"], u["line"]) for u in record["unknowns"]} == {("src/load.py", 3)}

    def test_a_line_an_unknown_names_is_its_files(self, repo):
        other = HEADER + "x = 1\nfor t in tables:\n    name = t\n"
        code = HEADER + "# MAGIC %run ./loop" + CELL + "spark.table(name)\n"
        [(_, reason, at)] = reasons(ran(repo, code, **{"loop.py": other}))
        assert at == line(code, "spark.table")
        assert "(line 3 of src/loop.py)" in reason

    def test_one_run_twice_is_read_at_each(self, repo):
        other = HEADER + "spark.table('a.b.helper')\n"
        code = HEADER + "# MAGIC %run ./setup" + CELL + "# MAGIC %run ./setup\n"
        record = ran(repo, code, **{"setup.py": other})
        assert tables(record) == [("a.b.helper", 2, "src/setup.py")]

    def test_a_chain_is_followed(self, repo):
        files = {
            "one.py": HEADER + "# MAGIC %run ./two\n",
            "two.py": HEADER + "spark.table('a.b.deep')\n",
        }
        record = ran(repo, HEADER + "# MAGIC %run ./one\n", **files)
        assert tables(record) == [("a.b.deep", 2, "src/two.py")]

    def test_a_cycle_is_an_unknown(self, repo):
        files = {"one.py": HEADER + "# MAGIC %run ./report\nspark.table('a.b.one')\n"}
        record = ran(repo, HEADER + "# MAGIC %run ./one\n", **files)
        assert [t for t, _, _ in tables(record)] == ["a.b.one"]
        [(category, reason, at)] = reasons(record)
        assert category == "call_not_followed"
        assert reason == f"a %run in src/one.py runs {NB}, which ran it: not followed again"
        assert [u["file"] for u in record["unknowns"]] == ["src/one.py"]

    def test_so_is_one_too_deep(self, repo):
        files = {
            f"n{i}.py": HEADER + f"# MAGIC %run ./n{i + 1}\n" for i in range(MAX_RUN_DEPTH + 2)
        }
        record = ran(repo, HEADER + "# MAGIC %run ./n0\n", **files)
        [(category, reason, _)] = reasons(record)
        assert category == "limit" and f"more than {MAX_RUN_DEPTH} notebooks deep" in reason

    @pytest.mark.parametrize(
        ("written", "category", "says"),
        [
            ("/Workspace/Shared/setup", "service_object", "a notebook in the Databricks workspace"),
            ("./missing", "not_literal", "runs src/missing, which is not in the workspace"),
            ("../../outside", "not_literal", "which is not in the workspace"),
            ("$where/setup", "not_literal", "is known when it runs"),
            ("", "not_literal", "names no notebook it runs"),
        ],
    )
    def test_one_that_cannot_be_read(self, repo, written, category, says):
        code = HEADER + f"# MAGIC %run {written}\n"
        [(found, reason, at)] = reasons(ran(repo, code))
        assert (found, at) == (category, line(code, "%run"))
        assert says in reason

    def test_a_jupyter_notebook_that_is_none_is_an_unknown_at_it(self, repo):
        """A Jupyter notebook is followed (LP-ux23); one that is not one says so."""
        code = HEADER + "# MAGIC %run ./nb\n"
        record = ran(repo, code, **{"nb.ipynb": "{}"})
        [(category, reason, at)] = reasons(record)
        assert (category, at) == ("syntax_error", line(code, "%run"))
        assert reason.startswith("the notebook src/nb.ipynb is not a Jupyter notebook")

    def test_a_widget_it_cannot_give(self, repo):
        other = HEADER + "spark.table('a.b.c')\n"
        record = ran(repo, HEADER + "# MAGIC %run ./load c=prod\n", **{"load.py": other})
        [(_, reason, _)] = reasons(record)
        assert "gives c=prod, which is not $name=value" in reason


class TestLinks:
    def test_a_sql_cells_table_reads_in_sql(self, repo):
        code = HEADER + "x = 1" + CELL + sql("SELECT * FROM impact_shop.main.orders")
        graph, _ = linked(repo, {JOBS: nightly(TASK), NB: code})
        edge = graph.edge(EdgeKind.CONSUMES, f"{JOB}.t", f"{S}.orders")
        assert edge.transformation == READS
        [evidence] = edge.evidence
        assert evidence.location.path == f"../{NB}"
        assert evidence.location.start_line == line(code, "%sql") - 1

    def test_one_a_run_notebook_names_is_in_that_file(self, repo):
        writer = HEADER + sql("INSERT INTO impact_shop.main.orders SELECT 1 AS id")
        reader = HEADER + "spark.table('impact_shop.main.orders')\n"
        code = HEADER + "# MAGIC %run ./write" + CELL + "# MAGIC %run ./read\n"
        files = {JOBS: nightly(TASK), NB: code, "src/write.py": writer, "src/read.py": reader}
        graph, _ = linked(repo, files)
        edges = out(graph, f"{JOB}.t")
        [(kind, written)] = [k for k in edges if k[0] is not EdgeKind.CONSUMES]
        assert written == f"{S}.orders"
        assert edges[(kind, written)].transformation == WRITES
        assert edges[(kind, written)].evidence[0].location.path == "../src/write.py"
        read_edge = edges[(EdgeKind.CONSUMES, f"{S}.orders")]
        assert read_edge.transformation == PYTHON_READS
        assert read_edge.evidence[0].location.path == "../src/read.py"
