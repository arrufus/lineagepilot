"""The Python a job's task runs: the tables a ``spark_python_task``'s file and a Python notebook
read and write (LP-p38q)."""

from __future__ import annotations

import pytest
from databricks_support import (
    JOB,
    JOBS,
    RAW_ORDERS,
    S,
    line_of,
    linked,
    nightly,
    out,
    read,
    reasons,
    task,
    unknowns,
)

from lineagepilot_core.graph.model import DATABRICKS, Confidence, EdgeKind
from lineagepilot_core.readers.common.globs import TooMuchWork
from lineagepilot_core.readers.databricks.link import PYTHON_READS, PYTHON_WRITES
from lineagepilot_core.readers.databricks.task_python import TaskSource

PY = "src/run.py"
RUN = "- task_key: t\n  spark_python_task: {python_file: ../src/run.py}\n"
NB = "src/report.py"
HEADER = "# Databricks notebook source\n"
SESSION = "from pyspark.sql import SparkSession\nspark = SparkSession.builder.getOrCreate()\n"


def ran(repo, code: str, tasks: str = RUN, job: str = "", path: str = PY, **files):
    """The record of the task ``t``, which runs ``code``."""
    others = {f"src/{name}.py": text for name, text in files.items()}
    scan = read(repo, {JOBS: nightly(tasks, job), path: code, **others})
    assert scan["problems"] == []
    return task(scan, "t")


def tables(record, side: str = "reads") -> list[str]:
    return [".".join(p or "?" for p in r["table"]) for r in record["python"][side]]


def notebook(params: str = "", job: str = "") -> str:
    """The task ``t``, which runs the notebook ``NB`` with these ``base_parameters``."""
    given = f"    base_parameters: {params}\n" if params else ""
    return "- task_key: t\n  notebook_task:\n    notebook_path: ../src/report.py\n" + given


class TestTables:
    @pytest.mark.parametrize(
        ("code", "reads", "writes"),
        [
            ("spark.table('a.b.c')", ["a.b.c"], []),
            ("spark.read.table('a.b.c')", ["a.b.c"], []),
            ("spark.readStream.table('b.c')", ["?.b.c"], []),
            ("spark.read.format('delta').table('c')", ["?.?.c"], []),
            ("spark.sql('SELECT * FROM a.b.c')", ["a.b.c"], []),
            ("spark.sql('INSERT INTO a.b.t SELECT * FROM a.b.c')", ["a.b.c"], ["a.b.t"]),
            ("spark.sql('CREATE TABLE IF NOT EXISTS a.b.t (id INT)')", [], ["a.b.t"]),
            ("spark.sql('MERGE INTO a.b.t USING a.b.s ON t.id = s.id "
             "WHEN MATCHED THEN UPDATE SET *')", ["a.b.s"], ["a.b.t"]),
            ("spark.table('a.b.c').write.mode('overwrite').saveAsTable('a.b.t')",
             ["a.b.c"], ["a.b.t"]),
            ("spark.range(1).write.insertInto(tableName='a.b.t')", [], ["a.b.t"]),
            ("spark.readStream.table('a.b.c').writeStream.toTable('a.b.t')",
             ["a.b.c"], ["a.b.t"]),
            ("spark.table('a.b.c').writeTo('a.b.t').append()", ["a.b.c"], ["a.b.t"]),
            ("DeltaTable.forName(spark, 'a.b.t').alias('t').merge(spark.table('a.b.s').alias('s'), "
             "'t.id = s.id').whenMatchedUpdateAll().execute()", ["a.b.s"], ["a.b.t"]),
            ("DeltaTable.forName(spark, 'a.b.t').delete('id = 1')", [], ["a.b.t"]),
            ("DeltaTable.forName(spark, tableOrViewName='a.b.t').toDF()", ["a.b.t"], []),
            ("DeltaTable.forName(spark, 'a.b.t').history()", [], []),
            # Files, and rows made in the code, are no table
            ("spark.read.json('/x').write.save('/y')", [], []),
            ("spark.sql('CREATE SCHEMA IF NOT EXISTS a.b')", [], []),
        ],
    )  # fmt: skip
    def test_each_way_to_read_and_write_one(self, repo, code, reads, writes):
        record = ran(repo, f"{SESSION}from delta.tables import DeltaTable\n{code}\n")
        assert (tables(record), tables(record, "writes")) == (reads, writes)
        assert reasons(record) == [] and record["code"] == PY
        # One that names no table is counted, as unread code is
        assert record["opaque"] is not bool(reads or writes)

    def test_each_at_its_line(self, repo):
        code = f"{SESSION}df = spark.table('a.b.c')\n\ndf.write.saveAsTable('a.b.t')\n"
        record = ran(repo, code)
        assert record["python"] == {
            "file": PY,
            "reads": [{"table": ["a", "b", "c"], "line": line_of(code, "a.b.c"), "guessed": False}],
            "writes": [
                {"table": ["a", "b", "t"], "line": line_of(code, "a.b.t"), "guessed": False}
            ],
        }

    def test_it_runs_as_main(self, repo):
        """As Databricks runs the file: what a function that nothing calls does is not run."""
        code = f"""\
import os
{SESSION}
def load(spark, catalog):
    spark.table(f"{{catalog}}.main.orders").write.saveAsTable(f"{{catalog}}.reporting.scores")

def unused():
    spark.table("a.b.never")

def main():
    load(spark, os.environ.get("CATALOG", "impact_shop"))

if __name__ == "__main__":
    main()
"""
        record = ran(repo, code)
        assert tables(record) == ["impact_shop.main.orders"]
        assert tables(record, "writes") == ["impact_shop.reporting.scores"]
        # The environment variable's default is a guess
        assert record["python"]["reads"][0]["guessed"] is True
        assert any("CATALOG" in note for note in record["notes"])

    def test_a_function_given_to_foreach_batch(self, repo):
        code = f"""\
{SESSION}from delta.tables import DeltaTable

def upsert(batch, batch_id):
    target = DeltaTable.forName(spark, "a.b.t")
    target.alias("t").merge(batch.alias("s"), "t.id = s.id").whenMatchedUpdateAll().execute()

spark.readStream.table("a.b.c").writeStream.foreachBatch(upsert).start()
"""
        record = ran(repo, code)
        assert (tables(record), tables(record, "writes")) == (["a.b.c"], ["a.b.t"])

    def test_a_helper_in_another_file(self, repo):
        helpers = "def load(spark):\n    return spark.table('a.b.c')\n"
        code = f"{SESSION}from helpers import load\nload(spark)\n"
        scan = read(repo, {JOBS: nightly(RUN), PY: code, "src/helpers.py": helpers})
        record = task(scan, "t")
        assert [r["line"] for r in record["python"]["reads"]] == [line_of(code, "load(spark)")]
        # A change to either is a change to what it reads
        assert {PY, "src/helpers.py"} <= set(scan["hashes"])

    @pytest.mark.parametrize(
        ("code", "category", "words"),
        [
            ("import sys\nspark.table(sys.argv[1])", "not_literal", "the table sys.argv[1]"),
            ("spark.range(1).write.saveAsTable(name)", "not_literal", "table name that it writes"),
            ("spark.sql(query)", "not_literal", "the SQL it runs is not known"),
            ("spark.sql('SELEC * FORM (')", "sql", "cannot be parsed"),
            ("dbutils.notebook.run('./other', 60)", "call_not_followed", "the notebook './other'"),
            ("spark.table(", "syntax_error", "SyntaxError"),
        ],
    )  # fmt: skip
    def test_what_is_not_known_is_at_its_line(self, repo, code, category, words):
        text = f"{SESSION}{code}\n"
        record = ran(repo, text)
        [(found, reason, line)] = reasons(record)
        assert (found, line) == (category, len(text.splitlines()))
        assert words in reason
        assert record["unknowns"][0]["file"] == PY


class TestTheReaderFailing:
    @pytest.mark.parametrize(
        ("error", "words"),
        [(TooMuchWork, "would take more than the reader's limit"), (RuntimeError, "failed")],
    )
    def test_it_costs_the_file_and_says_so(self, repo, monkeypatch, error, words):
        def fail(self, data):
            raise error()

        monkeypatch.setattr(TaskSource, "evaluate", fail)
        [(category, reason, line)] = reasons(ran(repo, "x = 1\n"))
        assert (category, line) == ("limit", line_of(nightly(RUN), "python_file"))
        assert reason.startswith(f"{PY}: ") and words in reason


class TestLinks:
    CODE = (
        f"{SESSION}orders = spark.table('impact_shop.main.orders')\n"
        "orders.write.mode('append').saveAsTable('impact_shop.main_raw.raw_orders')\n"
    )

    def test_its_tables_are_dbt_nodes(self, repo):
        graph, _ = linked(repo, {JOBS: nightly(RUN), PY: self.CODE})
        assert set(out(graph, f"{JOB}.t")) == {
            (EdgeKind.CONSUMES, f"{S}.orders"),
            (EdgeKind.LOADS, RAW_ORDERS),
        }
        reads = graph.edge(EdgeKind.CONSUMES, f"{JOB}.t", f"{S}.orders")
        assert reads.transformation == PYTHON_READS
        [evidence] = reads.evidence
        assert evidence.confidence is Confidence.INFERRED
        assert evidence.location.path == f"../{PY}"
        assert evidence.location.start_line == line_of(self.CODE, "main.orders") - 1
        loads = graph.edge(EdgeKind.LOADS, f"{JOB}.t", RAW_ORDERS)
        assert loads.transformation == PYTHON_WRITES
        # It touches dbt, so its job is in the graph, and its task is no longer counted
        assert graph.readers[DATABRICKS].opaque_tasks == 0

    def test_a_partial_name_or_a_guess_is_heuristic(self, repo):
        code = f"import os\n{SESSION}spark.table(os.environ.get('T', 'impact_shop.main.orders'))\n"
        graph, _ = linked(repo, {JOBS: nightly(RUN), PY: code})
        found = graph.edge(EdgeKind.CONSUMES, f"{JOB}.t", f"{S}.orders")
        assert found.evidence[0].confidence is Confidence.HEURISTIC

    def test_one_that_touches_nothing_of_dbt_is_left_out(self, repo):
        graph, _ = linked(repo, {JOBS: nightly(RUN), PY: f"{SESSION}spark.table('a.b.c')\n"})
        assert JOB not in graph.nodes and graph.readers[DATABRICKS].opaque_tasks == 0

    def test_what_is_not_known_in_a_job_that_runs_dbt_is_listed(self, repo):
        build = "- task_key: build\n  dbt_task: {project_directory: ../dbt, commands: [dbt run]}\n"
        code = f"{SESSION}import sys\nspark.table(sys.argv[1])\n"
        graph, _ = linked(repo, {JOBS: nightly(build + RUN), PY: code})
        [found] = unknowns(graph)
        assert found.subject == f"{JOB}.t"
        assert found.reason.startswith(f"../{PY}:{line_of(code, 'sys.argv')}: ")


class TestWidgets:
    CODE = (
        HEADER + 'dbutils.widgets.text("catalog", "dev")\n'
        'catalog = dbutils.widgets.get("catalog")\nspark.table(f"{catalog}.main.orders")\n'
    )

    @pytest.mark.parametrize(
        ("params", "job", "table", "guessed"),
        [
            # Its default, which a run may change
            ("", "", "dev.main.orders", True),
            # The task's, as the bundle fills it in
            ("{catalog: '${var.catalog}'}", "", "impact_shop.main.orders", False),
            # The job's, which Databricks puts before the task's
            ("{catalog: x}", "parameters:\n  - {name: catalog, default: prod}\n",
             "prod.main.orders", False),
        ],
    )  # fmt: skip
    def test_its_value(self, repo, params, job, table, guessed):
        record = ran(repo, self.CODE, notebook(params), job, path=NB)
        assert tables(record) == [table] and reasons(record) == []
        assert record["python"]["reads"][0]["guessed"] is guessed
        assert any("widget catalog has its default" in n for n in record["notes"]) is guessed

    def test_one_given_when_the_job_runs(self, repo):
        record = ran(repo, self.CODE, notebook("{catalog: '{{job.parameters.c}}'}"), path=NB)
        [(category, reason, line)] = reasons(record)
        assert (category, line) == ("not_literal", line_of(self.CODE, "spark.table"))
        assert "the widget catalog is given {{job.parameters.c}}, filled in when" in reason

    @pytest.mark.parametrize(
        ("code", "table"),
        [
            ('dbutils.widgets.getArgument("c", "dflt")', "dflt.main.orders"),
            ('dbutils.widgets.dropdown("c", "d", ["d", "e"])\ndbutils.widgets.get("c")', None),
        ],
    )
    def test_how_it_is_made(self, repo, code, table):
        lines = code.splitlines()
        text = HEADER + "\n".join(lines[:-1] + [f"c = {lines[-1]}"])
        text += '\nspark.table(f"{c}.main.orders")\n'
        record = ran(repo, text, notebook(), path=NB)
        assert tables(record) == [table or "d.main.orders"]

    def test_one_the_notebook_does_not_make_is_known_when_it_runs(self, repo):
        code = HEADER + 'spark.table(dbutils.widgets.get("t"))\n'
        [(_, reason, _)] = reasons(ran(repo, code, notebook(), path=NB))
        assert "the widget t is given when the job runs" in reason

    @pytest.mark.parametrize(
        ("params", "job", "why"),
        [
            ("{catalog: '${var.nope}'}", "", "is given a value the bundle does not fill in"),
            # A parameter with no default, or no name, gives nothing
            ("", "parameters:\n  - {name: catalog}\n  - {default: x}\n", None),
        ],
    )
    def test_one_the_bundle_does_not_fill_in(self, repo, params, job, why):
        record = ran(repo, self.CODE, notebook(params), job, path=NB)
        if why is None:
            assert tables(record) == ["dev.main.orders"]
            return
        assert any(why in reason for _, reason, _ in reasons(record))

    def test_a_python_notebook_that_is_not_there(self, repo):
        scan = read(repo, {JOBS: nightly(notebook())})
        [(category, reason, _)] = reasons(task(scan, "t"))
        assert (category, reason) == ("not_literal", f"{NB} is not in the workspace")

    def test_what_else_dbutils_does_reads_no_table(self, repo):
        code = HEADER + (
            "dbutils.widgets.removeAll()\nfiles = dbutils.fs.ls('/Volumes/x')\n"
            "dbutils.notebook.exit('done')\n"
        )
        record = ran(repo, code, notebook(), path=NB)
        assert (tables(record), reasons(record)) == ([], [])

    def test_a_widget_whose_name_is_not_known(self, repo):
        code = HEADER + "import sys\nspark.table(dbutils.widgets.get(sys.argv[1]))\n"
        [(_, reason, _)] = reasons(ran(repo, code, notebook(), path=NB))
        assert "the name of the widget sys.argv[1] is not known" in reason

    def test_a_cell_in_another_language(self, repo):
        code = HEADER + "spark.table('a.b.c')\n# COMMAND ----------\n# MAGIC %sh\n# MAGIC ls\n"
        record = ran(repo, code, notebook(), path=NB)
        assert tables(record) == ["a.b.c"]
        [(category, reason, _)] = reasons(record)
        assert category == "shell_script" and "(%sh)" in reason
