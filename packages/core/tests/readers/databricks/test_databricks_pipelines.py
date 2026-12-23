"""A bundle's Spark Declarative Pipelines (task 10.6): where their source is, which dataset reads
which, how they are linked to dbt, and what the review says of a change on either side."""

from __future__ import annotations

import hashlib
import json

import pytest
from databricks_support import (
    INGEST,
    JOB,
    JOBS,
    PIPELINES,
    RAW_ORDERS,
    READER,
    SQL,
    S,
    dataset,
    ingest,
    line_of,
    linked,
    nightly,
    out,
    pipeline,
    read,
    reasons,
    unknowns,
    write,
)
from support import copy_impact_shop

from lineagepilot_core.analysis import Direction, traverse
from lineagepilot_core.analysis.impact import impact
from lineagepilot_core.analysis.review import ChangedFile, FileStatus, review_changes
from lineagepilot_core.graph.model import (
    DATABRICKS,
    Confidence,
    EdgeKind,
    Node,
    NodeKind,
    Origin,
)
from lineagepilot_core.indexer import index_project
from lineagepilot_core.project import read_project
from lineagepilot_core.readers.common import globs
from lineagepilot_core.readers.databricks import pipelines as pipelines_module
from lineagepilot_core.readers.databricks import resources
from lineagepilot_core.readers.databricks.link import (
    READS,
    REFRESHED_IN,
    RUNS_IN,
    RUNS_PIPELINE,
    WRITES,
)
from lineagepilot_core.readers.views import pipelines_view

# A pipeline that loads the shop's orders source, from a table of its own
LOADS = """\
CREATE OR REFRESH STREAMING TABLE bronze AS
SELECT * FROM STREAM read_files('/Volumes/landing/orders');
CREATE OR REFRESH STREAMING TABLE raw_orders AS
SELECT * FROM STREAM(bronze);
"""
# And one that reads the model made from it
REPORTS = """\
CREATE OR REFRESH MATERIALIZED VIEW daily AS
SELECT customer_id, count(order_id) AS orders FROM impact_shop.main.orders GROUP BY ALL;
CREATE OR REFRESH MATERIALIZED VIEW weekly AS SELECT * FROM daily;
"""
REPORTING = "catalog: impact_shop\nschema: reporting\n"
# What the reader's message says of a source in a language it does not read
OTHER = "is not read: only a pipeline's SQL and Python files are"


def keys(scan, of: str = "ingest") -> list[str]:
    return [d["key"] for d in pipeline(scan, of)["datasets"]]


def view(name: str, query: str = "SELECT 1") -> str:
    return f"CREATE MATERIALIZED VIEW {name} AS {query};\n"


def jupyter(*cells: str, language: str = "python", indent: int | None = 1) -> str:
    """A Jupyter notebook as Databricks exports one, each cell's source a list of its lines. A cell
    that starts ``# `` is Markdown."""

    def cell(source: str) -> dict:
        kind = "markdown" if source.startswith("# ") else "code"
        found = {"cell_type": kind, "metadata": {"application/vnd.databricks.v1+cell": {}}}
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
    return json.dumps(notebook, indent=indent) + "\n"


class TestSources:
    """Where a pipeline's SQL is."""

    def test_a_file(self, repo):
        text = ingest(settings=REPORTING + "name: Ingest ${var.catalog}\n")
        scan = read(repo, {PIPELINES: text, SQL: "\n" + view("a", "SELECT *\nFROM s.t")})
        record = pipeline(scan)
        assert (record["bundle"], record["name"]) == ("shop", "Ingest impact_shop")
        assert (record["file"], record["line"]) == (PIPELINES, line_of(text, "ingest:"))
        assert record["unknowns"] == []
        found = dataset(scan, "a")
        assert (found["type"], found["file"]) == ("materialized_view", SQL)
        assert found["table"] == ["impact_shop", "reporting", "a"]
        read_table = {"table": ["impact_shop", "s", "t"], "file": SQL, "line": found["line"] + 1}
        assert found["reads"] == [read_table]
        assert SQL in scan["hashes"] and SQL in READER.files_read(scan)

    @pytest.mark.parametrize(
        ("library", "found"),
        [
            ("file: {path: ../src/*.sql}", ["a", "b"]),
            ("file: {path: '../src/[b]*.sql'}", ["b"]),
            ("notebook: {path: ../src/*/*.sql}", ["c"]),
            ("glob: {include: ../src/b.sql}", ["b"]),
            ("glob: {include: ../src/**}", ["a", "b", "c", "d"]),
            ("glob: {include: ../src/one/**}", ["c", "d"]),
        ],
    )
    def test_a_pattern(self, repo, library, found):
        """The CLI expands a file's and a notebook's, as Go's ``filepath.Glob`` does. A glob's
        folder is for Databricks, which reads it however deep."""
        write(repo, {f"src/{p}.sql": view(p[-1]) for p in ("a", "b", "one/c", "one/two/d")})
        scan = read(repo, {PIPELINES: ingest(library), "src/README.md": "not source"})
        assert sorted(keys(scan)) == found and pipeline(scan)["unknowns"] == []

    def test_the_whole_bundle(self, repo):
        text = ingest("glob: {include: '**'}").replace("resources:\n", "", 1)
        root = "bundle: {name: shop}\nresources:\n" + text
        scan = read(repo, {"databricks.yml": root, "src/a.sql": view("a")})
        assert "a" in keys(scan)

    def test_a_file_named_twice_is_read_once(self, repo):
        libraries = ["glob: {include: ../src/**}", "file: {path: ../src/ingest.sql}"]
        scan = read(repo, {PIPELINES: ingest(*libraries), SQL: "CREATE FLOW f AS INSERT INTO t"})
        assert len(pipeline(scan)["unknowns"]) == 1

    def test_a_notebooks_cells(self, repo):
        text = (
            "-- Databricks notebook source\n-- MAGIC %md\n-- MAGIC # Title\n"
            "-- COMMAND ----------\nUSE SCHEMA main;\n"
            "-- COMMAND ----------\n-- MAGIC %python\n-- MAGIC print(1)\n"
            "-- COMMAND ----------\n" + view("a", "SELECT * FROM orders")
        )
        scan = read(
            repo, {PIPELINES: ingest("notebook: {path: ../src/nb.sql}"), "src/nb.sql": text}
        )
        found = dataset(scan, "a")
        # USE in one cell is for those after it, and a line is the file's
        assert found["table"] == ["impact_shop", "main", "a"]
        assert found["line"] == line_of(text, "CREATE")
        assert reasons(pipeline(scan)) == [
            ("shell_script", "the notebook has cells in another language (%python), not read", 1)
        ]


class TestJupyterNotebooks:
    """A Jupyter notebook's code cells, at their lines in its file (LP-m3d)."""

    NB = "src/nb.ipynb"
    IT = "notebook: {path: ../src/nb.ipynb}"

    def test_its_python(self, repo):
        text = jupyter(
            "# Orders\n",
            "%pip install requests\n",
            "import dlt\n",
            "%sql\nSELECT 1\n",
            "@dlt.table\ndef d():\n    return spark.read.table('s.t')\n",
            "%load_ext autoreload\n!ls\nx = 1\n",
        )
        scan = read(repo, {PIPELINES: ingest(self.IT), self.NB: text})
        found = dataset(scan, "d")
        assert (found["file"], found["line"]) == (self.NB, line_of(text, "def d"))
        [table] = found["reads"]
        assert table == {
            "table": ["impact_shop", "s", "t"],
            "file": self.NB,
            "line": line_of(text, "s.t"),
        }
        # A cell in another language, and a line that is not Python, are named at the first
        why = "the notebook has cells that are not Python (%load_ext, %sh, %sql), not read"
        assert reasons(pipeline(scan)) == [("shell_script", why, line_of(text, "%sql"))]
        # The file is watched as it is, not as the Python read from it
        written = (repo / self.NB).read_bytes()  # with CRLF on Windows
        assert scan["hashes"][self.NB] == hashlib.sha256(written).hexdigest()

    def test_its_sql(self, repo):
        text = jupyter(
            "%md\n# Title\n",
            "USE SCHEMA main;\n",
            "%python\nprint(1)\n",
            view("a", "SELECT *\nFROM orders"),
            language="sql",
        )
        scan = read(repo, {PIPELINES: ingest(self.IT), self.NB: text})
        found = dataset(scan, "a")
        # USE in one cell is for those after it
        assert found["table"] == ["impact_shop", "main", "a"]
        assert found["line"] == line_of(text, "CREATE")
        assert found["reads"] == [
            {
                "table": ["impact_shop", "main", "orders"],
                "file": self.NB,
                "line": line_of(text, "FROM"),
            }
        ]
        why = "the notebook has cells in another language (%python), not read"
        assert reasons(pipeline(scan)) == [("shell_script", why, line_of(text, "%python"))]

    def test_one_on_one_line(self, repo):
        """Its code is read, all of it on the file's one line (LP-7q3b)."""
        text = jupyter(
            "import dlt\n", "@dlt.table\ndef d():\n    return spark.table('s.t')\n", indent=None
        )
        scan = read(repo, {PIPELINES: ingest(self.IT), self.NB: text})
        found = dataset(scan, "d")
        assert (found["line"], found["reads"][0]["line"]) == (1, 1)
        assert pipeline(scan)["unknowns"] == []

    def test_lines_that_share_a_string(self, repo):
        """A cell's lines in one string are each on that string's line, and what follows them is
        at its own (LP-7q3b): before, each was put on the line after the one before it, so every
        line after them was read further down the file than it is."""
        source = "import dlt\n\n\n\n\n@dlt.table\ndef a():\n    return spark.read.table('s.t')\n"
        loop = (
            "for name in spark.conf.get('names').split(','):\n"
            "    @dlt.table(name=name)\n"
            "    def made():\n"
            "        return spark.read.table('s.v')\n"
        )
        cells = [
            source,
            ["@dlt.table\n", "def b():\n", "    return spark.read.table('s.u')\n"],
            loop,
        ]
        nb = {"cells": [{"cell_type": "code", "source": s} for s in cells], "metadata": {}}
        text = json.dumps(nb, indent=1)
        scan = read(repo, {PIPELINES: ingest(self.IT), self.NB: text})
        first = line_of(text, "import dlt")
        a = dataset(scan, "a")
        assert (a["line"], a["reads"][0]["line"]) == (first, first)
        b = dataset(scan, "b")
        assert (b["line"], b["reads"][0]["line"]) == (line_of(text, "def b"), line_of(text, "s.u"))
        # A line that an unknown's reason names is the file's too
        at = line_of(text, "for name")
        [unknown] = dataset(scan, "made")["unknowns"]
        why = f"its name=name is not known: loop variable of the for-loop at line {at}"
        assert (unknown["reason"], unknown["line"]) == (why, at)

    def test_sql_lines_that_share_a_string(self, repo):
        cells = [
            "USE SCHEMA main;\n\n\n\n\n" + view("a", "SELECT *\nFROM orders"),
            ["%sql " + view("b", "SELECT * FROM a")],
            ["CREATE TABLE plain (id INT);"],
        ]
        nb = {
            "cells": [{"cell_type": "code", "source": s} for s in cells],
            "metadata": {"application/vnd.databricks.v1+notebook": {"language": "SQL"}},
        }
        text = json.dumps(nb, indent=1)
        scan = read(repo, {PIPELINES: ingest(self.IT), self.NB: text})
        first = line_of(text, "USE SCHEMA")
        a = dataset(scan, "a")
        assert (a["table"], a["line"], a["reads"][0]["line"]) == (
            ["impact_shop", "main", "a"],
            first,
            first,
        )
        # A cell on one line, after its magic, is read at that line
        b = dataset(scan, "b")
        assert (b["line"], b["after"][0]["line"]) == (line_of(text, "VIEW b"),) * 2
        why = "CREATE TABLE is not a pipeline's statement the reader knows, and is not read"
        assert reasons(pipeline(scan)) == [("sql", why, line_of(text, "CREATE TABLE"))]

    def test_a_file_named_by_its_folder(self, repo):
        scan = read(
            repo,
            {
                PIPELINES: ingest("glob: {include: ../src/**}"),
                self.NB: jupyter(view("a"), language="sql"),
            },
        )
        assert keys(scan) == ["a"]

    @pytest.mark.parametrize(
        ("text", "why"),
        [
            ("x", "is not JSON"),
            ('{"cells": []} x', "is not JSON"),
            ('{"cells": [}', "is not JSON"),
            ("[]", "is not a Jupyter notebook: its JSON is no object"),
            ("{}", "is not a Jupyter notebook in nbformat 4: it has no list of cells"),
            ('{"cells": [1, {"cell_type": "code", "source": 2}, {"source": ["x"]}]}', None),
        ],
    )
    def test_one_that_cannot_be_read(self, repo, text, why):
        scan = read(repo, {PIPELINES: ingest(self.IT), self.NB: text})
        line = line_of(ingest(self.IT), "nb.ipynb")
        expected = [("syntax_error", f"{self.NB} {why}", line)] if why else []
        assert reasons(pipeline(scan)) == expected and keys(scan) == []

    def test_sql_that_cannot_be_read(self, repo):
        text = view("a") + "CREATE TABLE plain (id INT);"
        scan = read(repo, {PIPELINES: ingest(), SQL: text})
        why = "CREATE TABLE is not a pipeline's statement the reader knows, and is not read"
        assert keys(scan) == ["a"] and reasons(pipeline(scan)) == [("sql", why, 2)]

    def test_what_is_neither_sql_nor_python(self, repo):
        """A folder's files are one unknown, not one each."""
        libraries = ["notebook: {path: ../src/n.ipynb}", "glob: {include: ../src/more/**}"]
        files = {f"src/more/{name}": "x" for name in ("b.scala", "c.txt", "d.R")}
        scala = jupyter("val x = 1\n", language="scala")
        files |= {"src/n.ipynb": scala, "src/more/a.ipynb": scala}
        scan = read(repo, {PIPELINES: ingest(*libraries), **files})
        line = line_of(ingest(*libraries), "n.ipynb")
        assert reasons(pipeline(scan)) == [
            ("shell_script", f"src/n.ipynb {OTHER}", line),
            ("shell_script", f"src/more/a.ipynb and 2 more are {OTHER[3:]}", line + 1),
        ]

    @pytest.mark.parametrize(
        ("library", "category", "reason"),
        [
            (
                "file: {path: /Workspace/shop/a.sql}",
                "service_object",
                "the pipeline's file /Workspace/shop/a.sql is in the Databricks workspace, not in "
                "the bundle's files",
            ),
            (
                "file: {path: ../src/gone.sql}",
                "not_literal",
                "src/gone.sql is not in the workspace",
            ),
            (
                "file: {path: ../../../gone.sql}",
                "not_literal",
                "../../gone.sql is outside the workspace, and is not read",
            ),
            (
                "file: {path: ../src/x*.sql}",
                "not_literal",
                "the pipeline's file ../src/x*.sql matches no file in the workspace",
            ),
            (
                "file: {path: '../src/[.sql'}",
                "syntax_error",
                "the Databricks CLI refuses to load the bundle: the pipeline's file ../src/[.sql "
                "is not a pattern",
            ),
            (
                "glob: {include: ../src/*.sql}",
                "not_literal",
                "the pipeline's glob ../src/*.sql is neither a file nor a folder that ends /**",
            ),
            (
                "glob: {include: ../gone/**}",
                "not_literal",
                "the pipeline's glob ../gone/**: gone is not a folder in the workspace",
            ),
            (
                "glob: {include: ../../../**}",
                "not_literal",
                "the pipeline's glob ../../../**: ../.. is outside the workspace",
            ),
            (
                "file: {path: '${var.nope}/a.sql'}",
                "not_literal",
                "the pipeline's file ${var.nope}/a.sql: ${var.nope} ",
            ),
            ("file: {path: [a]}", "not_literal", "the pipeline's file is not text"),
        ],
    )
    def test_a_source_that_cannot_be_read(self, repo, library, category, reason):
        text = ingest(library)
        record = pipeline(read(repo, {PIPELINES: text, "src/a.sql": view("a")}))
        [(found, why, line)] = reasons(record)
        assert found == category and why.startswith(reason), why
        assert line == line_of(text, library[:6]) and record["datasets"] == []

    def test_libraries_that_name_no_source(self, repo):
        """What a pipeline installs is no source of it; nor is what is not a library."""
        libraries = ["jar: ../a.jar", "maven: {coordinates: a}", "file: {}", "7"]
        record = pipeline(read(repo, {PIPELINES: ingest(*libraries)}))
        assert record["datasets"] == record["unknowns"] == []

    def test_a_pipeline_that_is_no_mapping_is_passed_over(self, repo):
        scan = read(repo, {PIPELINES: "resources:\n  pipelines: {a: null, b: [1], c: {}}\n"})
        assert [p["key"] for p in scan["pipelines"]] == ["c"]


class TestBounded:
    """A workspace chooses the files, so none may take unbounded time or memory."""

    def test_source_files_past_the_limit(self, repo, monkeypatch):
        monkeypatch.setattr(pipelines_module, "MAX_SOURCES", 2)
        write(repo, {f"src/{c}.sql": view(c) for c in "abc"})
        scan = read(repo, {PIPELINES: ingest("glob: {include: ../src/**}")})
        assert len(keys(scan)) == 2
        [(category, reason, _)] = reasons(pipeline(scan))
        assert category == "limit"
        assert reason == "the pipeline has over 2 source files; the rest were not read"

    @pytest.mark.parametrize(
        "library", ["glob: {include: ../src/**}", "file: {path: '../*/*/*.sql'}"]
    )
    def test_finding_files_takes_bounded_work(self, repo, monkeypatch, library):
        write(repo, {f"src/x/{i}.sql": view(f"v{i}") for i in range(30)})
        root = "bundle: {name: shop}\ninclude: [resources/ingest.yml]\n"
        write(repo, {PIPELINES: ingest(library), "databricks.yml": root})
        monkeypatch.setattr(globs, "MAX_MATCH_WORK", 25)
        [(category, reason, _)] = reasons(pipeline(read(repo)))
        assert category == "limit"
        assert reason.endswith(": finding its files would take more work than the reader's limit")

    def test_filling_in_values_takes_bounded_work(self, repo, monkeypatch):
        settings = REPORTING + f"configuration: {{a: {'x' * 900}}}\n"
        text = view("before") + "SELECT '${a}';\n" * 20 + view("after")
        write(repo, {PIPELINES: ingest(settings=settings), SQL: text})
        monkeypatch.setattr(globs, "MAX_MATCH_WORK", 10_000)
        scan = read(repo)
        assert keys(scan) == ["before"]
        assert reasons(pipeline(scan))[0][:2] == (
            "limit",
            f"{SQL}: filling in its values would take more than the reader's limit",
        )

    def test_a_source_too_large_to_read(self, repo, monkeypatch):
        monkeypatch.setattr(resources, "FILE_SIZE_CAP", 10)
        scan = read(repo, {PIPELINES: ingest(), SQL: view("a")})
        assert reasons(pipeline(scan))[0][:2] == (
            "limit",
            f"{SQL} is over 0 MB, and was not read",
        )

    def test_sources_past_the_budget(self, repo, monkeypatch):
        monkeypatch.setattr(pipelines_module, "MAX_TOTAL", 10)
        write(repo, {f"src/{c}.sql": view(c) for c in "abc"})
        scan = read(repo, {PIPELINES: ingest("file: {path: ../src/*.sql}")})
        assert keys(scan) == ["a"] and len(pipeline(scan)["unknowns"]) == 2
        assert "2 pipeline source files were not read: over 0 MB was read first" in scan["problems"]
        (repo / "src/c.sql").unlink()
        assert (
            "1 pipeline source file was not read: over 0 MB was read first"
            in read(repo)["problems"]
        )


class TestSettings:
    """Where a pipeline's datasets are."""

    @pytest.mark.parametrize(
        ("settings", "table"),
        [
            ("catalog: c\nschema: s\n", ["c", "s", "a"]),
            ("catalog: ${var.catalog}\nschema: ${bundle.target}\n", ["impact_shop", "dev", "a"]),
            ("catalog: c\ntarget: s\n", ["c", "s", "a"]),
            ("catalog: c\nschema: s\ntarget: t\n", ["c", "s", "a"]),
            ("schema: s\n", [None, "s", "a"]),
            ("catalog: c\n", [None, None, "a"]),
            ("", [None, None, "a"]),
            ("catalog: ''\nschema: null\n", [None, None, "a"]),
        ],
    )
    def test_a_datasets_table(self, repo, settings, table):
        scan = read(repo, {PIPELINES: ingest(settings=settings), SQL: view("a")})
        assert dataset(scan, "a")["table"] == table and pipeline(scan)["unknowns"] == []

    def test_one_that_is_not_known_is_an_unknown(self, repo):
        text = ingest(settings="catalog: ${var.nope}\nschema: s\n")
        scan = read(repo, {PIPELINES: text, SQL: view("a")})
        assert dataset(scan, "a")["table"] == [None, "s", "a"]
        [(category, reason, line)] = reasons(pipeline(scan))
        assert category == "not_literal" and line == line_of(text, "catalog:")
        assert reason.startswith("its catalog ${var.nope}: ${var.nope} ")

    def test_in_the_legacy_mode_only_live_names_a_dataset_of_its_own(self, repo):
        sql = view("a") + view("b", "SELECT * FROM LIVE.a") + view("c", "SELECT * FROM a")
        legacy = read(repo, {PIPELINES: ingest(settings="catalog: c\ntarget: s\n"), SQL: sql})
        assert [a["key"] for a in dataset(legacy, "b")["after"]] == ["a"]
        assert dataset(legacy, "c")["after"] == []
        assert dataset(legacy, "c")["reads"][0]["table"] == [None, None, "a"]
        now = read(repo, {PIPELINES: ingest(settings="catalog: c\nschema: s\n")})
        assert [a["key"] for a in dataset(now, "c")["after"]] == ["a"]

    def test_the_configuration_its_sql_reads(self, repo):
        long = "x" * 1_001
        settings = REPORTING + (
            "configuration:\n"
            "  raw: ${var.catalog}.main_raw\n  on: true\n  n: 7\n  empty: null\n"
            f"  long: {long}\n  other: ${{var.nope}}\n"
        )
        names = ("raw", "on", "n", "empty", "long", "other", "none")
        sql = "".join(view(f"d_{name}", f"SELECT * FROM ${{{name}}}.t") for name in names)
        scan = read(repo, {PIPELINES: ingest(settings=settings), SQL: sql})
        tables = {n: [r["table"] for r in dataset(scan, f"d_{n}")["reads"]] for n in names}
        assert tables["raw"] == [["impact_shop", "main_raw", "t"]]
        assert tables["on"] == [["impact_shop", "true", "t"]]
        whys = {n: [u[1] for u in reasons(dataset(scan, f"d_{n}"))] for n in names}
        start = "the table ${{{0}}}.t is named by ${{{0}}}, "
        assert whys["raw"] == whys["on"] == []
        given = "which the pipeline's configuration gives"
        assert whys["empty"] == [start.format("empty") + f"{given} no text for"]
        assert whys["long"] == [start.format("long") + f"{given} a value of over 1,000 characters"]
        assert whys["other"][0].startswith(start.format("other") + f"{given} from ${{var.nope}}: ")
        assert whys["none"] == [
            start.format("none") + "which neither the pipeline's configuration nor SET gives"
        ]


class TestTheShopsBundle:
    def test_its_pipeline(self, tmp_path):
        """The fixture's, read and linked whole."""
        root = copy_impact_shop(tmp_path / "shop", databricks=True)
        graph = index_project(root).graph
        READER.link(graph, READER.read(root, root, ["."], None))
        landing = "databricks:impact_shop/pipeline/landing"
        assert set(out(graph, f"{landing}.raw_customers")) == {
            (EdgeKind.LOADS, "source.impact_shop.shop.raw_customers"),
            (EdgeKind.CONSUMES, f"{landing}.customer_files"),
        }
        assert set(out(graph, f"{landing}.best_customers")) == {
            (EdgeKind.CONSUMES, f"{S}.customer_revenue")
        }
        # And those its Python defines
        assert set(out(graph, f"{landing}.open_orders")) == {(EdgeKind.CONSUMES, f"{S}.orders")}
        assert set(out(graph, f"{landing}.support.open_orders_by_customer")) == {
            (EdgeKind.CONSUMES, f"{landing}.open_orders")
        }
        # Nothing is unknown, and the job's Python notebook reads a mart (LP-p38q)
        assert unknowns(graph) == []
        scores = "databricks:impact_shop/job/nightly.customer_scores"
        assert set(out(graph, scores)) == {(EdgeKind.CONSUMES, f"{S}.customer_revenue")}


class TestDatasetsThatReadEachOther:
    def test_across_files_and_whatever_the_order_or_case(self, repo):
        write(
            repo,
            {
                "src/1.sql": view("top", "SELECT * FROM Bronze JOIN impact_shop.reporting.SILVER"),
                "src/2.sql": view("silver", "SELECT * FROM bronze JOIN bronze b2") + view("bronze"),
            },
        )
        text = ingest("glob: {include: ../src/**}", settings=REPORTING)
        scan = read(repo, {PIPELINES: text})
        after = {k: {a["key"] for a in dataset(scan, k)["after"]} for k in keys(scan)}
        assert after == {"top": {"bronze", "silver"}, "silver": {"bronze"}, "bronze": set()}
        assert all(dataset(scan, k)["reads"] == [] for k in keys(scan))
        assert len(dataset(scan, "silver")["after"]) == 1

    def test_a_private_one_comes_before_a_table_of_its_name(self, repo):
        sql = (
            "CREATE TEMPORARY VIEW orders AS SELECT * FROM impact_shop.main.orders;\n"
            + view("a", "SELECT * FROM orders")
            + view("b", "SELECT * FROM impact_shop.reporting.orders")
        )
        scan = read(repo, {PIPELINES: ingest(settings=REPORTING), SQL: sql})
        assert dataset(scan, "orders")["table"] is None
        assert [a["key"] for a in dataset(scan, "a")["after"]] == ["orders"]
        # Its full name is a table's in the catalog, which the private one is not
        assert dataset(scan, "b")["after"] == [] and len(dataset(scan, "b")["reads"]) == 1

    def test_one_defined_twice_is_one_that_reads_what_both_do(self, repo):
        sql = view("a", "SELECT * FROM s.x") + view("A", "SELECT * FROM s.y JOIN s.x JOIN a")
        scan = read(repo, {PIPELINES: ingest(), SQL: sql})
        assert keys(scan) == ["a"]
        assert [r["table"][2] for r in dataset(scan, "a")["reads"]] == ["x", "y"]

    def test_two_of_one_name_in_two_schemas(self, repo):
        sql = (
            view("a") + "USE SCHEMA other;\n" + view("a") + view("b", "SELECT * FROM a")
            + "CREATE TEMPORARY VIEW a AS SELECT 1;\n"
        )  # fmt: skip
        scan = read(repo, {PIPELINES: ingest(settings=REPORTING), SQL: sql})
        assert keys(scan) == ["a", "impact_shop.other.a", "b", f"a@{SQL}:5"]

    def test_what_a_flow_reads_the_dataset_it_fills_does(self, repo):
        """A SQL flow is read (LP-8mq). One that fills what the pipeline does not define is an
        unknown of the pipeline's, and a MERGE is an unknown of the dataset it fills."""
        sql = (
            "CREATE OR REFRESH STREAMING TABLE t;\n"
            "CREATE FLOW f AS INSERT INTO t BY NAME SELECT * FROM STREAM(x);\n"
            "CREATE FLOW g AS INSERT INTO elsewhere.s.t BY NAME SELECT 1;\n"
            "CREATE FLOW h AS AUTO CDC INTO t FROM STREAM(LIVE.u) KEYS (id) SEQUENCE BY s;\n"
            "CREATE MATERIALIZED VIEW u AS SELECT * FROM y;\n"
            "MERGE INTO t USING y ON t.a = y.a WHEN MATCHED THEN DELETE;\n"
        )
        scan = read(repo, {PIPELINES: ingest(), SQL: sql})
        found = dataset(scan, "t")
        assert found["reads"] == [
            {"table": ["impact_shop", "main_raw", "x"], "file": SQL, "line": 2}
        ]
        assert found["after"] == [{"key": "u", "file": SQL, "line": 4}]
        only = "is not read: only a dataset's query and its flows are"
        assert reasons(found) == [("sql", f"MERGE into t {only}", 6)]
        why = "CREATE FLOW g fills elsewhere.s.t, which none of the pipeline's sources defines"
        assert reasons(pipeline(scan)) == [("call_not_followed", why, 3)]
        # Its flows are in its own file
        assert "files" not in found


class TestLinks:
    def test_a_dataset_that_is_a_dbt_sources_table_loads_it(self, repo):
        graph, _ = linked(repo, {PIPELINES: ingest(), SQL: LOADS})
        node = graph.nodes[INGEST]
        assert (node.kind, node.tool, node.subkind) == (
            NodeKind.PIPELINE,
            DATABRICKS,
            "declarative_pipeline",
        )
        assert node.file_path == f"../{PIPELINES}" and node.name == "ingest"
        assert node.properties["notes"] == ["read with the bundle's target dev"]
        raw = graph.nodes[f"{INGEST}.raw_orders"]
        assert (raw.kind, raw.subkind, raw.name) == (NodeKind.TASK, "streaming_table", "raw_orders")
        assert raw.properties["pipeline"] == node.properties["pipeline"] == "shop/pipeline/ingest"
        # Its SQL defines it, and the pipeline's YAML says where it is
        assert (raw.file_path, raw.patch_path) == (f"../{SQL}", f"../{PIPELINES}")
        edges = out(graph, raw.id)
        assert set(edges) == {
            (EdgeKind.LOADS, RAW_ORDERS),
            (EdgeKind.CONSUMES, f"{INGEST}.bronze"),
        }
        loads = edges[(EdgeKind.LOADS, RAW_ORDERS)]
        [evidence] = loads.evidence
        assert loads.transformation == WRITES
        assert (evidence.origin, evidence.confidence) == (
            Origin.DATABRICKS_BUNDLE,
            Confidence.INFERRED,
        )
        assert (evidence.location.path, evidence.location.start_line) == (f"../{SQL}", 2)
        assert evidence.artifact.sha256
        # Reading files is reading nothing of dbt's
        assert out(graph, f"{INGEST}.bronze") == {} and unknowns(graph) == []

    def test_one_that_reads_a_dbt_models_table_consumes_it(self, repo):
        graph, _ = linked(repo, {PIPELINES: ingest(settings=REPORTING), SQL: REPORTS})
        edges = out(graph, f"{INGEST}.daily")
        assert set(edges) == {(EdgeKind.CONSUMES, f"{S}.orders")}
        edge = edges[(EdgeKind.CONSUMES, f"{S}.orders")]
        assert edge.transformation == READS
        assert edge.evidence[0].confidence is Confidence.INFERRED
        assert edge.evidence[0].location.start_line == 1

    @pytest.mark.parametrize(
        ("settings", "sql", "kind", "node"),
        [
            # No catalog: what the workspace's is, the bundle does not say
            ("schema: main_raw\n", view("raw_orders"), EdgeKind.LOADS, RAW_ORDERS),
            ("", view("x", "SELECT * FROM main.orders"), EdgeKind.CONSUMES, f"{S}.orders"),
            ("target: x\n", view("x", "SELECT * FROM orders"), EdgeKind.CONSUMES, f"{S}.orders"),
        ],
    )
    def test_a_partial_name_only_one_relation_ends_with_is_heuristic(
        self, repo, settings, sql, kind, node
    ):
        graph, _ = linked(repo, {PIPELINES: ingest(settings=settings), SQL: sql})
        [found] = [n for n in graph.nodes.values() if n.subkind == "materialized_view"]
        [evidence] = out(graph, found.id)[(kind, node)].evidence
        assert evidence.confidence is Confidence.HEURISTIC

    def test_one_that_touches_no_dbt_table_is_counted_and_not_in_the_graph(self, repo):
        write(repo, {"resources/other.yml": ingest("file: {path: ../src/o.sql}", key="other")})
        files = {PIPELINES: ingest(), SQL: LOADS, "src/o.sql": view("x", "SELECT * FROM s.t")}
        graph, _ = linked(repo, files)
        summary = graph.readers[DATABRICKS]
        assert (summary.pipelines, summary.tasks, summary.unlinked) == (1, 2, 1)
        # What its datasets read of each other is no link to dbt
        assert summary.links == 1
        assert "databricks:shop/pipeline/other" not in graph.nodes

    def test_a_job_that_runs_it(self, repo):
        """In the graph because the pipeline is, whichever the reader reads first."""
        task = (
            "- task_key: refresh\n"
            '  pipeline_task: {pipeline_id: "${resources.pipelines.ingest.id}"}\n'
        )
        graph, _ = linked(repo, {PIPELINES: ingest(), SQL: LOADS, JOBS: nightly(task)})
        edges = out(graph, f"{JOB}.refresh")
        assert set(edges) == {(EdgeKind.TASK_DEPENDS_ON, INGEST)}
        assert edges[(EdgeKind.TASK_DEPENDS_ON, INGEST)].transformation == RUNS_PIPELINE
        # And one that runs a pipeline that has nothing to do with dbt is not
        graph, _ = linked(repo, {SQL: view("x")})
        assert JOB not in graph.nodes and graph.readers[DATABRICKS].unlinked == 2

    def test_its_datasets_are_part_of_a_task_that_runs_it(self, repo):
        """LP-0zan: so a change to what they read reaches the task, what runs after it, and a task
        that runs its job; and no data flows from what one dataset reads to what another loads."""
        tasks = (
            "- task_key: refresh\n"
            '  pipeline_task: {pipeline_id: "${resources.pipelines.ingest.id}"}\n'
            "- task_key: after\n"
            "  depends_on: [{task_key: refresh}]\n"
            "  spark_python_task: {python_file: ../src/after.py}\n"
        )
        weekly = (
            "resources:\n  jobs:\n    weekly:\n      tasks:\n        - task_key: nightly\n"
            '          run_job_task: {job_id: "${resources.jobs.nightly.id}"}\n'
        )
        files = {PIPELINES: ingest(), SQL: LOADS + REPORTS, JOBS: nightly(tasks)}
        graph, scan = linked(repo, {**files, "resources/weekly.yml": weekly})
        refresh, run = f"{JOB}.refresh", "databricks:shop/job/weekly.nightly"
        parts = {e.upstream: e for e in graph.in_edges(refresh, (EdgeKind.PART_OF,))}
        assert set(parts) == {
            f"{INGEST}.{key}" for key in ("bronze", "raw_orders", "daily", "weekly")
        }
        for edge in parts.values():
            [evidence] = edge.evidence
            assert (edge.transformation, evidence.confidence) == (REFRESHED_IN, Confidence.DECLARED)
            assert evidence.location.path == f"../{JOBS}"
        assert graph.edge(EdgeKind.PART_OF, refresh, run).transformation == RUNS_IN
        reached = set(impact(graph, [f"{S}.orders"]).nodes)
        assert {f"{INGEST}.daily", refresh, f"{JOB}.after", run} <= reached
        assert RAW_ORDERS not in reached and f"{S}.stg_orders" not in reached
        # What it waits for is what its datasets read
        assert f"{S}.orders" in set(traverse(graph, [refresh], Direction.UPSTREAM).found())
        # Linked twice, it is the same
        before, summary = graph.stats(), graph.readers[DATABRICKS]
        assert READER.link(graph, scan) == summary and graph.stats() == before

    def test_a_name_with_a_dot_or_a_slash_in_it(self, repo):
        sql = view("`a.b/c`", "SELECT * FROM impact_shop.main.orders")
        graph, _ = linked(repo, {PIPELINES: ingest(), SQL: sql})
        [found] = [n for n in graph.nodes.values() if n.subkind == "materialized_view"]
        assert found.name == "a.b/c" and found.id == f"{INGEST}.a.b%2Fc"

    def test_linked_twice_is_the_same_and_unlinked_is_nothing(self, repo):
        graph = index_project(repo / "dbt").graph
        before = graph.stats()
        _, scan = linked(repo, {PIPELINES: ingest(), SQL: LOADS + REPORTS}, graph=graph)
        after, summary = graph.stats(), graph.readers[DATABRICKS]
        assert READER.link(graph, scan) == summary and graph.stats() == after != before
        READER.unlink(graph)
        assert graph.stats() == before

    def test_notes_on_the_pipeline(self, repo):
        settings = "catalog: ${var.catalog}\nschema: main_raw\n"
        graph, _ = linked(repo, {PIPELINES: ingest(settings=settings), SQL: LOADS})
        assert graph.nodes[INGEST].properties["notes"] == [
            "read with the bundle's target dev",
            "filled in with the variable catalog",
        ]


class TestUnknowns:
    """Each at the line that causes it, with the lineage.yml entry that answers it."""

    # What a pipeline's SQL is, its file's other libraries, the unknown's label, its subject after
    # the pipeline's ID, the text on the line that causes it and its file, words in its reason
    PATTERNS = {
        "a table dbt builds": (
            "USE SCHEMA main;\n" + view("orders", "SELECT * FROM stg_orders"),
            (),
            "table dbt builds",
            ".orders",
            ("CREATE", SQL),
            "its table, impact_shop.main.orders, is the table dbt builds for "
            "model.impact_shop.orders. Two tools write this table",
        ),
        "a statement that fills a dataset": (
            "CREATE STREAMING TABLE raw_orders;\n"
            "MERGE INTO raw_orders USING x ON raw_orders.a = x.a WHEN MATCHED THEN DELETE;",
            (),
            "SQL not read",
            ".raw_orders",
            ("MERGE INTO", SQL),
            "MERGE into raw_orders is not read",
        ),
        "a table known only when it runs": (
            view("raw_orders", "SELECT *\nFROM :source.s.t"),
            (),
            "SQL not read",
            ".raw_orders",
            ("FROM :source", SQL),
            "the table :source.s.t is named by :source, a parameter that a run may give",
        ),
        "a source in another language": (
            LOADS,
            ("notebook: {path: ../src/n.scala}",),
            "shell script",
            "",
            ("n.scala", PIPELINES),
            f"src/n.scala {OTHER}",
        ),
    }

    def patterned(self, repo, name, annotations=None):
        sql, more, *_ = self.PATTERNS[name]
        text = ingest(f"file: {{path: ../{SQL}}}", *more)
        files = {PIPELINES: text, SQL: sql}
        graph, _ = linked(repo, files, annotations)
        needle, file = self.PATTERNS[name][4]
        return graph, file, line_of(files[file], needle)

    @pytest.mark.parametrize("name", list(PATTERNS))
    def test_it_is_at_the_line_that_causes_it(self, repo, name):
        _, _, label, subject, _, words = self.PATTERNS[name]
        graph, file, line = self.patterned(repo, name)
        [found] = unknowns(graph)
        assert (found.subject, found.reference) == (f"{INGEST}{subject}", label)
        assert found.reason.startswith(f"../{file}:{line}: ") and words in found.reason
        assert found.evidence.location.start_line == line - 1

    @pytest.mark.parametrize("name", list(PATTERNS))
    def test_its_line_answers_it(self, repo, name):
        _, file, line = self.patterned(repo, name)
        graph, _, _ = self.patterned(
            repo, name, f"acknowledged:\n  - {{file: {file}, line: {line}}}\n"
        )
        assert unknowns(graph) == []

    @pytest.mark.parametrize("name", list(PATTERNS))
    def test_its_pipeline_answers_it(self, repo, name):
        answer = "acknowledged:\n  - {dag_id: shop/pipeline/ingest}\n"
        assert unknowns(self.patterned(repo, name, answer)[0]) == []

    def test_declaring_the_dataset_answers_its_own(self, repo):
        answer = (
            "pipelines:\n  - pipeline_id: shop/pipeline/ingest\n    tool: databricks\n    tasks:\n"
            "      - {task_id: raw_orders, consumes: [model.impact_shop.customer_revenue]}\n"
        )
        graph, _, _ = self.patterned(repo, "a statement that fills a dataset", answer)
        assert unknowns(graph) == []
        assert set(out(graph, f"{INGEST}.raw_orders")) == {
            (EdgeKind.LOADS, RAW_ORDERS),
            (EdgeKind.CONSUMES, f"{S}.customer_revenue"),
        }

    def test_a_dataset_in_the_place_of_a_model_has_no_edge_to_it(self, repo):
        """Two writers of one table (D-u): neither ``loads`` nor ``consumes`` says it."""
        graph, _, _ = self.patterned(repo, "a table dbt builds")
        assert set(out(graph, f"{INGEST}.orders")) == {(EdgeKind.CONSUMES, f"{S}.stg_orders")}

    def test_a_partial_name_is_said_to_be_one(self, repo):
        files = {PIPELINES: ingest(settings="schema: main\n"), SQL: view("orders")}
        graph, _ = linked(repo, files)
        [found] = unknowns(graph)
        assert "its table, main.orders, ends the name of the table dbt builds for " in found.reason

    @pytest.mark.parametrize("sql", [view("orders"), view("x", "SELECT * FROM orders")])
    def test_a_partial_name_several_relations_end_with(self, repo, sql):
        """An unknown, not a guess (D-m), of a pipeline in the graph because of it."""
        graph = index_project(repo / "dbt").graph
        relation = "relation:impact_shop.archive.orders"
        graph.add_node(Node(relation, NodeKind.RELATION, relation))
        graph, _ = linked(repo, {PIPELINES: ingest(settings=""), SQL: sql}, graph=graph)
        [found] = unknowns(graph)
        assert "the table name 'orders' is the end of 2 relations' names, " in found.reason
        assert found.subject in graph.nodes and out(graph, found.subject) == {}


class TestReview:
    """The task's done-when, both ways."""

    @pytest.fixture
    def shop(self, repo):
        write(
            repo,
            {
                "resources/reports.yml": ingest(
                    "file: {path: ../src/reports.sql}", settings=REPORTING, key="reports"
                ),
                "src/reports.sql": REPORTS,
            },
        )
        return repo, linked(repo, {PIPELINES: ingest(), SQL: LOADS})[0]

    @staticmethod
    def review(repo, graph, path):
        project = read_project(repo / "dbt")
        return review_changes(graph, [ChangedFile(path, FileStatus.MODIFIED)], project)

    def test_renaming_a_models_column_lists_the_pipelines_table_that_reads_it(self, shop):
        repo, graph = shop
        orders = repo / "dbt/models/marts/orders.sql"
        assert "order_id" in orders.read_text()
        orders.write_text(orders.read_text().replace("order_id", "order_key"))
        result = self.review(repo, graph, "models/marts/orders.sql")
        rows = {n["id"]: n for n in result["impacted"]}
        daily = rows["databricks:shop/pipeline/reports.daily"]
        assert (daily["kind"], daily["subkind"]) == ("task", "materialized_view")
        assert daily["pipeline"]["runs"] == ["orders"] and daily["pipeline"]["how"] == [READS]
        assert daily["pipeline"]["pipeline"] == "shop/pipeline/reports"
        # And what the pipeline makes of it
        weekly = rows["databricks:shop/pipeline/reports.weekly"]
        assert weekly["pipeline"]["runs"] == ["daily"] and weekly["depth"] == daily["depth"] + 1

    @pytest.mark.parametrize("path", [f"../{SQL}", f"../{PIPELINES}"])
    def test_changing_a_pipeline_that_loads_a_source_lists_the_models_below_it(self, shop, path):
        repo, graph = shop
        result = self.review(repo, graph, path)
        changed = {n["id"] for n in result["changedNodes"]}
        assert {f"{INGEST}.bronze", f"{INGEST}.raw_orders"} <= changed
        impacted = {n["id"] for n in result["impacted"]}
        below = {RAW_ORDERS, f"{S}.stg_orders", f"{S}.orders", f"{S}.customer_revenue"}
        assert below <= impacted
        # And the other pipeline's tables, which read what the source is made into
        assert "databricks:shop/pipeline/reports.weekly" in impacted

    def test_a_change_carries_on_through_a_dataset_to_what_the_next_loads(self, repo):
        """Data flows between datasets, where between tasks only their order does (LP-5d3)."""
        sql = LOADS.replace(
            "read_files('/Volumes/landing/orders')", "(impact_shop.main.customer_revenue)"
        )
        graph, _ = linked(repo, {PIPELINES: ingest(), SQL: sql})
        bronze = f"{INGEST}.bronze"
        assert set(out(graph, bronze)) == {(EdgeKind.CONSUMES, f"{S}.customer_revenue")}
        reached = set(impact(graph, [f"{S}.customer_revenue"]).nodes)
        assert {bronze, f"{INGEST}.raw_orders", RAW_ORDERS, f"{S}.stg_orders"} <= reached

    def test_upstream_of_a_model_is_what_loads_its_source(self, shop):
        _, graph = shop
        up = set(traverse(graph, [f"{S}.stg_orders"], Direction.UPSTREAM).found())
        assert f"{INGEST}.raw_orders" in up

    def test_the_pipelines_view_says_what_each_dataset_has_to_do_with_dbt(self, shop):
        _, graph = shop
        found = {p["id"]: p for p in pipelines_view(graph)["pipelines"]}
        tasks = {t["name"]: t for p in found.values() for t in p["tasks"]}
        assert tasks["raw_orders"]["nodes"] == [RAW_ORDERS]
        assert tasks["daily"]["nodes"] == [f"{S}.orders"]
        # One that reads only its pipeline's is listed with nothing of dbt's, not with the dataset
        assert tasks["weekly"]["nodes"] == tasks["weekly"]["how"] == []
        assert found[INGEST]["subkind"] == "declarative_pipeline"


class TestAMalformedRead:
    """The read is from a child process, so nothing in it is trusted."""

    def test_records_that_are_not_what_the_reader_writes(self, repo):
        graph = index_project(repo / "dbt").graph
        _, scan = linked(repo, {PIPELINES: ingest(), SQL: LOADS}, graph=graph)
        good = pipeline(scan)
        raw = dataset(scan, "raw_orders")
        before = graph.stats()
        scan["pipelines"] = [
            7,
            {},
            {**good, "bundle": None},
            {**good, "key": "x" * 10_000},
            {**good, "line": True},
            {**good, "key": "a", "datasets": {"b": 1}},
            {
                **good,
                "unknowns": [1, {"category": "sql"}, {**at(good), "category": "nope"}],
                "notes": [3],
                "datasets": [
                    *good["datasets"],
                    4,
                    {**raw, "key": ""},
                    {**raw, "key": None},
                    {**raw, "file": 3},
                    {**raw, "type": 5, "table": "orders", "reads": 3, "after": [None, {"key": []}]},
                    {**raw, "table": ["a", "b"], "reads": [{}, {**at(raw), "table": 1}]},
                    {**raw, "after": [{**at(raw), "key": "gone"}, {"key": "bronze"}]},
                    {**raw, "unknowns": [None, {**at(raw), "category": 7}]},
                ],
            },
        ]
        summary = READER.link(graph, scan)
        assert graph.stats() == before and unknowns(graph) == []
        assert (summary.pipelines, summary.unlinked) == (1, 1)
        scan["pipelines"] = "none"
        assert READER.link(graph, scan).pipelines == 0


def at(record):
    return {"file": record["file"], "line": record["line"]}


# A managed ingestion pipeline (Lakeflow Connect): no libraries, only what it copies (LP-3hd)
MANAGED = """\
resources:
  pipelines:
    ingest:
      name: ingest
      ingestion_definition:
        connection_name: shop_sql_server
        objects:
          - table: {source_schema: dbo, source_table: raw_orders, destination_catalog: impact_shop,
                    destination_schema: main_raw}
          - table: {source_schema: dbo, source_table: customers, destination_catalog: impact_shop,
                    destination_schema: main_raw, destination_table: raw_customers}
          - schema: {source_schema: sales, destination_catalog: impact_shop,
                     destination_schema: main_raw}
          - table: {source_table: x, destination_catalog: "${var.nowhere}", destination_schema: s}
"""


class TestManagedIngestion:
    def test_each_table_it_copies_is_a_dataset_that_loads_its_source(self, repo):
        graph, scan = linked(repo, {PIPELINES: MANAGED})
        record = pipeline(scan)
        assert [(d["key"], d["type"], d["table"]) for d in record["datasets"]] == [
            ("raw_orders", "streaming_table", ["impact_shop", "main_raw", "raw_orders"]),
            ("raw_customers", "streaming_table", ["impact_shop", "main_raw", "raw_customers"]),
        ]
        assert set(out(graph, f"{INGEST}.raw_orders")) == {(EdgeKind.LOADS, RAW_ORDERS)}
        assert set(out(graph, f"{INGEST}.raw_customers")) == {
            (EdgeKind.LOADS, "source.impact_shop.shop.raw_customers")
        }
        [edge] = graph.out_edges(f"{INGEST}.raw_orders", (EdgeKind.LOADS,))
        assert edge.confidence is Confidence.INFERRED
        # From 0, as the editor counts
        assert edge.evidence[0].location.start_line == line_of(MANAGED, "table: raw_orders") - 1

    def test_what_it_copies_that_the_bundle_does_not_name_is_an_unknown(self, repo):
        record = pipeline(read(repo, {PIPELINES: MANAGED}))
        found = [(category, reason.split(":")[0]) for category, reason, _ in reasons(record)]
        assert found == [
            (
                "service_object",
                "it copies a whole schema, sales, whose tables are known only to the source it "
                "copies from",
            ),
            ("not_literal", "its destination_catalog ${var.nowhere}"),
        ]
