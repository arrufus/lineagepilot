"""The Python of a Spark Declarative Pipeline (task 10.7): the datasets it defines, what each one
reads, what is an unknown, and that none of it is ever run."""

from __future__ import annotations

import ast
import builtins
import importlib
import runpy
import sys

import pytest
from databricks_support import (
    INGEST,
    LINEAGE,
    PIPELINES,
    RAW_ORDERS,
    READER,
    SQL,
    S,
    dataset,
    ingest,
    line_of,
    linked,
    out,
    pipeline,
    read,
    reasons,
    unknowns,
    write,
)

from lineagepilot_core.analysis.impact import impact
from lineagepilot_core.analysis.review import ChangedFile, FileStatus, review_changes
from lineagepilot_core.graph.model import DATABRICKS, Confidence, EdgeKind
from lineagepilot_core.project import read_project
from lineagepilot_core.readers.common import evaluator, globs
from lineagepilot_core.readers.databricks.link import PYTHON_READS, PYTHON_WRITES

PY = "src/ingest.py"
IT = "file: {path: ../src/ingest.py}"
DP = "from pyspark import pipelines as dp\n"
DLT = "import dlt\n"
NOT_FOLLOWED = "call_not_followed"
LOOP = "loop_or_factory"
NOT_LITERAL = "not_literal"
RAW = ["impact_shop", "main_raw"]


def of(repo, text: str, settings: str = "catalog: impact_shop\nschema: main_raw\n", **files):
    """The read of the pipeline ``ingest``, whose one source is this Python."""
    others = {f"src/{name}.py": body for name, body in files.items()}
    scan = read(repo, {PIPELINES: ingest(IT, settings=settings), PY: text, **others})
    assert scan["problems"] == []
    return scan


def datasets(scan) -> dict[str, tuple[str, list | None]]:
    return {d["key"]: (d["type"], d["table"]) for d in pipeline(scan)["datasets"]}


def tables(scan, key: str = "d") -> list[str]:
    """What a dataset reads: the tables outside the pipeline, then its own datasets in <>."""
    found = dataset(scan, key)
    reads = [".".join(p or "?" for p in r["table"]) for r in found["reads"]]
    return reads + [f"<{after['key']}>" for after in found["after"]]


def body(*lines: str, name: str = "d") -> str:
    """A dataset whose function is these lines."""
    return f"{DLT}@dlt.table\ndef {name}():\n" + "".join(f"    {line}\n" for line in lines)


class TestDatasets:
    """Each function of the pins that defines a dataset (D-r)."""

    @pytest.mark.parametrize(
        ("code", "kind", "private"),
        [
            (f"{DP}@dp.table\n", "table", False),
            (f"{DP}@dp.table(comment='x')\n", "table", False),
            (f"{DP}@dp.materialized_view\n", "materialized_view", False),
            (f"{DP}@dp.temporary_view()\n", "view", True),
            (f"{DLT}@dlt.table\n", "table", False),
            (f"{DLT}@dlt.create_table()\n", "table", False),
            (f"{DLT}@dlt.view\n", "view", True),
            (f"{DLT}@dlt.create_view()\n", "view", True),
            (f"{DLT}@dlt.table(temporary=True)\n", "table", True),
            (f"{DP}@dp.table(private=True)\n", "table", True),
            (f"{DP}@dp.table(private=False)\n", "table", False),
            ("import pyspark.pipelines\n@pyspark.pipelines.table\n", "table", False),
            ("import pyspark.pipelines as p\n@p.table\n", "table", False),
            ("from pyspark.pipelines import table as t\n@t\n", "table", False),
            ("from dlt import *\n@view\n", "view", True),
            ("from pyspark.pipelines import *\n@materialized_view\n", "materialized_view", False),
        ],
    )
    def test_a_decorated_function(self, repo, code, kind, private):
        scan = of(repo, f"{code}def d():\n    return spark.read.table('a.b.c')\n")
        assert datasets(scan) == {"d": (kind, None if private else [*RAW, "d"])}
        assert tables(scan) == ["a.b.c"] and pipeline(scan)["unknowns"] == []
        assert dataset(scan, "d")["unknowns"] == []

    @pytest.mark.parametrize(
        ("name", "key", "table"),
        [
            ("'orders'", "orders", [*RAW, "orders"]),
            ("'main.orders'", "main.orders", ["impact_shop", "main", "orders"]),
            ("'a.b.`my orders`'", "a.b.my orders", ["a", "b", "my orders"]),
            ("'LIVE.orders'", "orders", [*RAW, "orders"]),
            ("None", "d", [*RAW, "d"]),
            ("''", "d", [*RAW, "d"]),
            ("PREFIX + 'orders'", "eu_orders", [*RAW, "eu_orders"]),
            ("f'{PREFIX}orders'", "eu_orders", [*RAW, "eu_orders"]),
        ],
    )
    def test_its_name(self, repo, name, key, table):
        code = f"{DP}PREFIX = 'eu_'\n@dp.table(name={name})\ndef d():\n    return spark.range(1)\n"
        assert datasets(of(repo, code)) == {key: ("table", table)}

    @pytest.mark.parametrize(
        ("module", "function"),
        [
            (DP, "dp.create_streaming_table"),
            (DLT, "dlt.create_streaming_table"),
            (DLT, "dlt.create_target_table"),
            (DLT, "dlt.create_streaming_live_table"),
        ],
    )
    def test_a_streaming_table_that_flows_fill(self, repo, module, function):
        scan = of(repo, f"{module}{function}('a')\n{function}(name='s.b', comment='x')\n")
        assert datasets(scan) == {
            "a": ("streaming_table", [*RAW, "a"]),
            "s.b": ("streaming_table", ["impact_shop", "s", "b"]),
        }
        assert dataset(scan, "a")["unknowns"] == pipeline(scan)["unknowns"] == []

    def test_expectations_and_dlts_event_hooks_change_nothing(self, repo):
        code = f"""{DLT}{DP}
@dlt.table
@dlt.expect("a", "b")
@dlt.expect_all({{"a": "b"}})
def one(): return spark.range(1)
@dp.expect_or_drop("a", "b")
@dp.expect_all_or_fail({{"a": "b"}})
@dp.materialized_view
def two(): return spark.range(1)
@dlt.on_event_hook
def hook(event): print(event)
"""
        scan = of(repo, code)
        assert list(datasets(scan)) == ["one", "two"]
        assert pipeline(scan)["unknowns"] == []
        assert all(d["unknowns"] == [] for d in pipeline(scan)["datasets"])

    def test_a_decorator_that_is_called_with_its_function(self, repo):
        """As a loop or a helper does, without the ``@``."""
        code = f"""{DLT}
def rows(): return spark.read.table("a.b.c")
dlt.table(name="one")(rows)
dlt.table(rows, name="two")
dlt.view(name="three")(lambda: spark.read.table("a.b.d"))
made = dlt.table(name="four")
made(rows)
@made
def ignored(): return spark.read.table("a.b.e")
dlt.table(name="five")(dlt.expect("a", "b")(rows))
"""
        scan = of(repo, code)
        assert list(datasets(scan)) == ["one", "two", "three", "four", "five"]
        assert tables(scan, "one") == tables(scan, "two") == tables(scan, "five") == ["a.b.c"]
        assert tables(scan, "three") == ["a.b.d"] and tables(scan, "four") == ["a.b.c", "a.b.e"]
        assert pipeline(scan)["unknowns"] == []

    def test_the_module_either_import_gives(self, repo):
        code = (
            "try:\n    from pyspark import pipelines as dp\n"
            "except ImportError:\n    import dlt as dp\n"
            "@dp.table\ndef d(): return spark.range(1)\n"
        )
        assert list(datasets(of(repo, code))) == ["d"]

    def test_where_it_is(self, repo):
        code = body("x = 1", "return (", "  spark.read.table('a.b.c')", ")")
        found = dataset(of(repo, code), "d")
        assert (found["file"], found["line"]) == (PY, line_of(code, "def d"))
        assert (found["reads"][0]["file"], found["reads"][0]["line"]) == (
            PY,
            line_of(code, "a.b.c"),
        )


class TestReads:
    """What a dataset's function reads."""

    @pytest.mark.parametrize(
        ("code", "found"),
        [
            ("spark.read.table('s.t')", ["impact_shop.s.t"]),
            ("spark.readStream.table('t')", ["impact_shop.main_raw.t"]),
            ("spark.table(tableName='a.b.c')", ["a.b.c"]),
            ("spark.read.option('a', 'b').format('delta').table('a.b.c')", ["a.b.c"]),
            ("spark.readStream.options(**x).table('a.b.c').where('x')", ["a.b.c"]),
            ("spark.read.table('a.b.c').join(spark.table('a.b.d'), 'id')", ["a.b.c", "a.b.d"]),
            ("DeltaTable.forName(spark, 'a.b.c').toDF()", ["a.b.c"]),
            ("SparkSession.builder.appName('x').getOrCreate().table('a.b.c')", ["a.b.c"]),
            ("SparkSession.getActiveSession().table('a.b.c')", ["a.b.c"]),
            ("spark.newSession().table('a.b.c')", ["a.b.c"]),
            ("F.broadcast(spark.table('a.b.c')).write", ["a.b.c"]),
            ("reduce(lambda a, b: a.union(b), [spark.table('a.b.c')])", ["a.b.c"]),
            ("spark.table('a.b.c').transform(lambda a: a.join(spark.table('a.b.d')))",
             ["a.b.c", "a.b.d"]),
            ("self.spark.read.table('a.b.c')", ["a.b.c"]),
            ("session.sql('SELECT * FROM a.b.c')", ["a.b.c"]),
            # Files, and rows made in the code, are no table
            ("spark.readStream.format('cloudFiles').option('a', 'b').load('/Volumes/x')", []),
            ("spark.read.json('/x').union(spark.createDataFrame([(1,)]))", []),
            ("spark.read.schema('a INT').csv('/x').toDF('a')", []),
        ],
    )  # fmt: skip
    def test_each_way_to_read_a_table(self, repo, code, found):
        imports = (
            "from functools import reduce\nfrom pyspark.sql import SparkSession, functions as F\n"
            "from delta.tables import DeltaTable\n"
        )
        scan = of(repo, imports + body(f"return {code}"))
        assert tables(scan) == found and reasons(dataset(scan, "d")) == []

    def test_the_pipelines_own_datasets(self, repo):
        code = f"""{DLT}
@dlt.view
def clean(): return spark.range(1)
@dlt.table
def bronze(): return spark.range(1)
@dlt.table
def d():
    return dlt.read("clean").join(dlt.read_stream("bronze")).join(dlt.readStream("gone"))
@dlt.table
def e(): return spark.read.table("bronze").join(spark.read.table("LIVE.clean"))
"""
        scan = of(repo, code)
        assert tables(scan) == ["impact_shop.main_raw.gone", "<clean>", "<bronze>"]
        assert tables(scan, "e") == ["<bronze>", "<clean>"]

    def test_in_the_legacy_mode_a_name_written_alone_is_the_workspaces(self, repo):
        code = f"""{DLT}
@dlt.table
def bronze(): return spark.range(1)
@dlt.table
def d(): return spark.read.table("bronze").join(dlt.read("bronze"))
dlt.create_streaming_table("feed")
dlt.apply_changes(target="feed", source="bronze", keys=["id"], sequence_by="at")
"""
        scan = of(repo, code, "catalog: impact_shop\ntarget: main_raw\n")
        assert tables(scan) == ["?.?.bronze", "<bronze>"] and tables(scan, "feed") == ["<bronze>"]

    def test_the_sql_it_runs(self, repo):
        """Its tables are at their own lines, where the SQL is one string in the call."""
        code = f"""{DLT}
Q = "SELECT * FROM a.b.three"
@dlt.table
def d():
    spark.sql("USE SCHEMA other")
    one = spark.sql(\"\"\"
        SELECT * FROM one
        JOIN a.b.two ON true;
    \"\"\")
    return one.join(
        spark.sql(Q)
    ).join(spark.sql("SHOW TABLES"))
"""
        found = dataset(of(repo, code), "d")
        assert [(r["table"], r["line"]) for r in found["reads"]] == [
            (["impact_shop", "other", "one"], line_of(code, "FROM one")),
            (["a", "b", "two"], line_of(code, "JOIN a.b.two")),
            (["a", "b", "three"], line_of(code, "spark.sql(Q)")),
        ]
        assert found["unknowns"] == []

    @pytest.mark.parametrize(
        ("sql", "category", "reason"),
        [
            ("'SELECT FROM WHERE ('", "sql", "the SQL cannot be parsed: ParseError"),
            ('"SELECT \'a"', "sql", "the SQL cannot be read: TokenError"),
            ("'INSERT INTO t SELECT 1'", "sql", "it runs INSERT, which is not read"),
            ("'USE SCHEMA ${nope}'", "sql", "what USE names, ${nope}, is not known: "),
            ("'SELECT * FROM ${nope}.t'", "sql", "the table ${nope}.t is named by ${nope}, "),
            ("query", NOT_LITERAL, "the SQL it runs is not known: name 'query' is not bound"),
        ],
    )
    def test_sql_that_is_not_read(self, repo, sql, category, reason):
        code = body("x = 1", f"return spark.sql({sql})")
        [found] = reasons(dataset(of(repo, code), "d"))
        assert found[0] == category and found[1].startswith(reason)
        assert found[2] == line_of(code, "spark.sql")

    def test_what_the_configuration_gives(self, repo):
        settings = (
            "catalog: impact_shop\nschema: main_raw\n"
            "configuration: {shop.schema: main, secret: '${var.nope}'}\n"
        )
        code = f"""{DLT}
SCHEMA = spark.conf.get("shop.schema")
spark.conf.set("shop.own", "x.y")
@dlt.table
def d():
    return (spark.table(f"{{SCHEMA}}.orders")
        .union(spark.table(spark.conf.get("shop.none", "a.b.c")))
        .union(spark.table(spark.conf.get("shop.own")))
        .union(spark.sql("SELECT * FROM ${{shop.schema}}.customers")))
@dlt.table
def e(): return spark.table(spark.conf.get("secret"))
@dlt.table
def f(): return spark.table(spark.conf.get("shop.none"))
@dlt.table
def g(): return spark.table(spark.conf.get(SCHEMA + key))
"""
        scan = of(repo, code, settings)
        main = "impact_shop.main"
        assert tables(scan) == [f"{main}.orders", "a.b.c", "impact_shop.x.y", f"{main}.customers"]
        assert dataset(scan, "d")["unknowns"] == []
        whys = {key: reasons(dataset(scan, key))[0][1] for key in "efg"}
        start = "the table spark.conf.get({}) that it reads is not known: it is the setting {}, "
        given = "which the pipeline's configuration "
        assert whys["e"].startswith(start.format("'secret'", "secret") + given + "gives from ")
        assert whys["f"] == start.format("'shop.none'", "shop.none") + given + "does not give"
        assert whys["g"].endswith("is asked for a key that is not known: name 'key' is not bound")

    def test_a_setting_the_code_changes_to_what_is_not_known(self, repo):
        code = f"{DLT}spark.conf.set('k', x)\n" + body("return spark.table(spark.conf.get('k'))")
        [(_, why, _)] = reasons(dataset(of(repo, code), "d"))
        assert why.endswith("the setting k, which the code sets to a value that is not known")

    def test_both_branches_and_an_environment_variables_default(self, repo):
        """A guess chooses no branch, and what rests on one is said to."""
        code = f"""import os
{DLT}CATALOG = os.environ.get("CATALOG", "impact_shop")
if CATALOG == "impact_shop":
    @dlt.table(name=f"{{CATALOG}}.main_raw.one")
    def one(): return spark.table(f"{{CATALOG}}.main.orders")
else:
    @dlt.table
    def two(): return spark.sql(f"SELECT * FROM {{CATALOG}}.main.orders")
"""
        scan = of(repo, code)
        one, two = dataset(scan, "impact_shop.main_raw.one"), dataset(scan, "two")
        assert one["guessed"] is True and "guessed" not in two
        assert [r["guessed"] for r in [*one["reads"], *two["reads"]]] == [True, True]
        assert pipeline(scan)["notes"] == [
            "environment variable 'CATALOG' assumed unset; used its default"
        ]

    def test_a_dataframe_made_outside_the_function_that_uses_it(self, repo):
        """The dataset reads what went into it, at the line it is read. One no dataset uses may
        decide which there are, so it is an unknown."""
        code = f"""{DLT}
orders = spark.table("a.b.orders")
joined = orders.join(spark.table("a.b.customers")).where("x")
config = spark.table("a.b.config").collect()
@dlt.table
def d(): return joined
@dlt.table
def e(): return orders
"""
        scan = of(repo, code)
        assert tables(scan) == ["a.b.customers", "a.b.orders"] and tables(scan, "e") == [
            "a.b.orders"
        ]
        assert dataset(scan, "e")["reads"][0]["line"] == line_of(code, "a.b.orders")
        [(category, why, line)] = reasons(pipeline(scan))
        assert (category, line) == (NOT_LITERAL, line_of(code, "a.b.config"))
        assert why.startswith("a.b.config is read outside the functions of the pipeline's datasets")

    def test_a_name_is_what_it_is_once_the_file_has_run(self, repo):
        """The pipeline calls a dataset's function after the file, so a later helper is known."""
        code = body("return rows(TABLE)") + "def rows(t): return spark.table(t)\nTABLE = 'a.b.c'\n"
        assert tables(of(repo, code)) == ["a.b.c"]


class TestFlows:
    def test_what_fills_a_streaming_table(self, repo):
        """Its reads are the dataset's, wherever in the pipeline the dataset is defined."""
        code = f"""{DP}
dp.create_streaming_table("all_orders")
@dp.append_flow(target="all_orders")
def eu(): return spark.readStream.table("a.eu.orders")
@dp.append_flow(target="main_raw.all_orders", name="us")
def another(): return spark.readStream.table("a.us.orders")
@dp.append_flow(target="from_sql")
def ca(): return spark.readStream.table("a.ca.orders")
"""
        files = {
            PIPELINES: ingest(IT, "file: {path: ../src/ingest.sql}"),
            PY: code,
            SQL: "CREATE STREAMING TABLE from_sql;",
        }
        scan = read(repo, files)
        assert tables(scan, "all_orders") == ["a.eu.orders", "a.us.orders"]
        assert tables(scan, "from_sql") == ["a.ca.orders"]
        assert dataset(scan, "from_sql")["reads"][0]["file"] == PY
        assert pipeline(scan)["unknowns"] == []

    def test_dlts_takes_its_arguments_by_place(self, repo):
        code = f"""{DLT}dlt.create_streaming_table("t")
@dlt.append_flow("backfill", "t")
def f(): return spark.readStream.table("a.b.c")
"""
        assert tables(of(repo, code), "t") == ["a.b.c"]

    @pytest.mark.parametrize(
        "call",
        [
            "dp.create_auto_cdc_flow(target='t', source='a.b.c', keys=['x'], sequence_by='y')",
            "dlt.apply_changes('t', 'a.b.c', ['x'], sequence_by='y')",
            "dlt.apply_changes_from_snapshot(target='t', source='a.b.c', keys=['x'])",
            "dlt.apply_changes_from_snapshot('t', snapshot_and_version=snapshots, keys=['x'])",
            "dlt.apply_changes_from_snapshot('t', lambda v: (spark.table('a.b.c'), v), ['x'])",
        ],
    )
    def test_a_change_feed(self, repo, call):
        code = (
            f"{DP}{DLT}def snapshots(v): return spark.table('a.b.c'), v\n"
            f"dlt.create_streaming_table('t')\n{call}\n"
        )
        scan = of(repo, code)
        assert tables(scan, "t") == ["a.b.c"]
        assert pipeline(scan)["unknowns"] == dataset(scan, "t")["unknowns"] == []

    @pytest.mark.parametrize(
        ("call", "subject", "category", "why"),
        [
            (
                "@dp.append_flow(target='gone')\ndef f(): return spark.table('a.b.c')",
                None,
                NOT_FOLLOWED,
                "the flow f fills impact_shop.main_raw.gone, which none of the pipeline's sources "
                "defines",
            ),
            (
                "dp.create_sink('out', 'kafka', {})\n"
                "@dp.append_flow(target='out')\ndef f(): return spark.table('a.b.c')",
                None,
                NOT_FOLLOWED,
                "the flow f fills the sink out, and what goes into a sink is not read",
            ),
            (
                "@dp.append_flow(target=where)\ndef f(): return spark.table('a.b.c')",
                None,
                NOT_LITERAL,
                "the flow f fills target=where, which is not known: name 'where' is not bound",
            ),
            (
                "dp.create_auto_cdc_flow('t', source=what, keys=[])",
                "t",
                NOT_LITERAL,
                "the source=what of dp.create_auto_cdc_flow() is not known: name 'what' is not "
                "bound",
            ),
            (
                "dp.create_auto_cdc_flow(source='a.b.c', keys=[])",
                None,
                NOT_LITERAL,
                "dp.create_auto_cdc_flow() fills target=(none), which is not known: it is not "
                "given",
            ),
        ],
    )
    def test_one_that_is_not_read(self, repo, call, subject, category, why):
        """At the call, or the decorator."""
        code = f"{DP}dp.create_streaming_table('t')\n{call}\n"
        scan = of(repo, code)
        line = line_of(code, "append_flow" if "append_flow" in call else "create_auto_cdc_flow")
        record = pipeline(scan) if subject is None else dataset(scan, subject)
        assert reasons(record) == [(category, why, line)]


class TestNotRead:
    """What cannot be read is an unknown, at its line, and never nothing."""

    @pytest.mark.parametrize(
        ("code", "shown"),
        [
            (f"{DP}@dp.foreach_batch_sink(name='x')\ndef f(df, i): pass", "dp.foreach_batch_sink"),
            (f"{DP}dp.create_auto_router('x')", "dp.create_auto_router"),
            (f"{DP}@dp.on_event_hook\ndef f(e): pass", "dp.on_event_hook"),
            # dlthub's library of the same name (LP-0v2)
            (f"{DLT}p = dlt.pipeline(pipeline_name='x', destination='duckdb')", "dlt.pipeline"),
            (f"{DLT}@dlt.resource(name='x')\ndef f(): yield 1", "dlt.resource"),
        ],
    )
    def test_any_other_function_of_the_modules(self, repo, code, shown):
        why = f"{shown}() is not a function the reader knows, so what it does is not read"
        scan = of(repo, code)
        assert reasons(pipeline(scan)) == [(NOT_FOLLOWED, why, 2)] and datasets(scan) == {}

    def test_one_that_names_its_target_is_the_targets(self, repo):
        code = (
            f"{DP}dp.create_streaming_table('t')\ndp.create_auto_cdc_from_snapshot_flow(target='t')"
        )
        scan = of(repo, code)
        [(category, why, line)] = reasons(dataset(scan, "t"))
        assert (category, line) == (NOT_FOLLOWED, 3)
        assert why.startswith("dp.create_auto_cdc_from_snapshot_flow() is not a function")
        assert pipeline(scan)["unknowns"] == []

    @pytest.mark.parametrize(
        ("name", "key", "why"),
        [
            ("name", "d", "its name=name is not known: name 'name' is not bound"),
            (
                "f'orders_{region}'",
                "orders_{region}",
                "its name=f'orders_{region}' is not known: an f-string part is not resolvable "
                "(name 'region' is not bound)",
            ),
            ("make()", "d", "its name=make() is not known: it is what make() gives"),
            ("7", "d", "its name=7 is not known: it is not text"),
            ("'a.b.c.d'", "d", "its name='a.b.c.d' is not known: it is not a table's name"),
        ],
    )
    def test_a_datasets_name(self, repo, name, key, why):
        """What it reads is read all the same."""
        code = f"{DP}@dp.table(name={name})\ndef d(): return spark.table('a.b.c')\n"
        scan = of(repo, code)
        assert datasets(scan) == {key: ("table", None)} and tables(scan, key) == ["a.b.c"]
        assert reasons(dataset(scan, key)) == [(NOT_LITERAL, why, 2)]

    def test_arguments_from_a_mapping(self, repo):
        code = f"""{DP}
KNOWN = {{"name": "one", "comment": "x"}}
@dp.table(**KNOWN)
def a(): return spark.range(1)
@dp.table(**settings())
def b(): return spark.range(1)
"""
        scan = of(repo, code)
        assert datasets(scan) == {"one": ("table", [*RAW, "one"]), "b": ("table", None)}
        why = "its name=(none) is not known: it may come from a * or ** value"
        assert reasons(dataset(scan, "b")) == [(NOT_LITERAL, why, line_of(code, "settings()"))]

    @pytest.mark.parametrize(
        ("code", "category", "why"),
        [
            (
                "return spark.table(t)",
                NOT_LITERAL,
                "the table t that it reads is not known: name 't' is not bound",
            ),
            (
                "return spark.table('a.b.c.d')",
                NOT_LITERAL,
                "the table 'a.b.c.d' that it reads is not known: it is not a table's name",
            ),
            (
                "return spark.table(dbutils.widgets.get('t'))",
                NOT_LITERAL,
                "the table dbutils.widgets.get('t') that it reads is not known: name 'dbutils' is "
                "not bound",
            ),
            (
                "return union_all([spark.table(t) for t in NAMES if t])",
                LOOP,
                "the table t that it reads is not known: loop variable of the comprehension at "
                "line 5",
            ),
            (
                "for t in NAMES: spark.table(t)",
                LOOP,
                "the table t that it reads is not known: loop variable of the for-loop at line 5",
            ),
            (
                "return shared.orders(spark)",
                NOT_FOLLOWED,
                "shared.orders() is given the Spark session, and is not followed",
            ),
            (
                "return shared.orders().where('x')",
                NOT_FOLLOWED,
                "it is what shared.orders() gives, which is not followed",
            ),
            (
                "return spark.range(1).join(shared.orders())",
                NOT_FOLLOWED,
                "join() is given what shared.orders() gives, which is not followed",
            ),
            (
                "return shared.ORDERS + 1",
                NOT_LITERAL,
                "what its function gives is not known: Add over these values is not evaluated",
            ),
            (
                "spark.range(1).write.mode('append').saveAsTable('a.b.c')",
                NOT_FOLLOWED,
                "saveAsTable() writes 'a.b.c', which no dataset's definition says",
            ),
        ],
    )
    def test_what_its_function_reads(self, repo, code, category, why):
        """At the line that reads it, or at the function's when it is all that the function is."""
        text = f"import shared\n{body(code)}"
        whole = why.startswith(("it is what", "what its function"))
        line = line_of(text, "def d") if whole else line_of(text, code)
        assert reasons(dataset(of(repo, text), "d")) == [(category, why, line)]

    def test_a_dataset_whose_function_is_not_known(self, repo):
        scan = of(repo, f"{DLT}dlt.table(name='a')(rows)\n")
        why = "the function that gives its rows is not known"
        assert reasons(dataset(scan, "a")) == [(NOT_LITERAL, why, 2)]

    def test_a_function_that_gives_no_rows_at_once(self, repo):
        [(_, why, _)] = reasons(dataset(of(repo, body("yield 1")), "d"))
        assert why == "what its function gives is not known: generator function d()"

    def test_datasets_made_in_a_loop(self, repo):
        """One unknown each, with what is known of them all the same."""
        code = f"""{DLT}
for region in ["eu", "us"]:
    @dlt.table(name=f"orders_{{region}}")
    def rows(region=region):
        return spark.table(f"a.{{region}}.orders").join(spark.table("main.customers"))
"""
        scan = of(repo, code)
        assert tables(scan, "orders_{region}") == ["impact_shop.main.customers"]
        [(category, why, line)] = reasons(dataset(scan, "orders_{region}"))
        assert (category, line) == (LOOP, line_of(code, "@dlt.table"))
        assert why == (
            "its name=f'orders_{region}' is not known: an f-string part is not resolvable (loop "
            "variable of the for-loop at line 3); nor is all that it reads"
        )

    def test_a_function_that_makes_datasets(self, repo):
        """Read at each call. One that nothing calls may be called by what is not read."""
        code = f"""{DLT}
def make(name, source="a.b.c"):
    @dlt.table(name=name)
    def rows(): return spark.table(source)
def unused(name):
    @dlt.table(name=name)
    def rows(): return spark.table(name)
make("one")
make("two", "a.b.d")
"""
        scan = of(repo, code)
        assert tables(scan, "one") == ["a.b.c"] and tables(scan, "two") == ["a.b.d"]
        assert list(datasets(scan)) == ["one", "two"]
        why = "dlt.table() is called in unused(), which nothing in the pipeline's sources calls"
        line = line_of(code, "def unused") + 1
        assert reasons(pipeline(scan)) == [(LOOP, why, line)]

    def test_a_decorator_of_the_workspaces_own(self, repo):
        """It may make a dataset of a function that reads tables, unless the function is called."""
        code = f"""{DLT}from shared import bronze, timed
import functools
@bronze("x")
def one(): return spark.table("a.b.c")
@bronze("x")
def other(): return 1
@timed
def rows(): return spark.table("a.b.c")
@functools.lru_cache
def cached(): return spark.table("a.b.c")
@dlt.table
def d(): return rows()
"""
        scan = of(repo, code)
        assert tables(scan) == ["a.b.c"]
        why = (
            "one() is decorated with shared.bronze, which is not followed, and reads tables or "
            "defines them: it may be a dataset"
        )
        assert reasons(pipeline(scan)) == [("wrapper", why, line_of(code, "def one"))]

    def test_a_decorator_of_the_workspaces_own_inside_a_helper(self, repo):
        """Said once, however often the helper is called, and at the call when it is another
        file's. One that the helper calls itself is read."""
        code = f"""{DLT}from shared import bronze, make
def own(session):
    @bronze("x")
    def one(): return session.table("a.b.c")
own(spark)
own(spark)
make()
@dlt.table
def d():
    @bronze("x")
    def rows(): return spark.table("a.b.c")
    return rows()
"""
        shared = "def make():\n    @bronze\n    def two(): return spark.table('a.b.c')\n"
        scan = of(repo, code, shared=shared)
        assert tables(scan) == ["a.b.c"]
        why = (
            "{}() is decorated with {}, which is not followed, and reads tables or defines them: "
            "it may be a dataset"
        )
        assert sorted(reasons(pipeline(scan)), key=lambda unknown: unknown[2]) == [
            ("wrapper", why.format("one", "shared.bronze"), line_of(code, "def one")),
            (
                "wrapper",
                why.format("two", "bronze") + " (in make() in src/shared.py, line 3)",
                line_of(code, "make()"),
            ),
        ]

    def test_dbt_run_from_it(self, repo):
        code = "import subprocess\ndef go():\n    subprocess.run(['dbt', 'run'])\n"
        [(category, _, line)] = reasons(pipeline(of(repo, code)))
        assert (category, line) == ("python_dbt_call", 3)


class TestModules:
    """A pipeline's root is on its path, and its modules are the workspace's."""

    def test_a_helper_that_reads(self, repo):
        """At the call in the pipeline's source, whose lines the evidence is in."""
        code = f"""{DLT}from shared import orders, CUSTOMERS, frame
import shared
@dlt.table
def d(): return orders(spark).join(shared.orders(spark, "a.b.d")).join(spark.table(CUSTOMERS))
@dlt.table
def e(): return frame
@dlt.table
def f(): return spark.range(1).transform(orders)
"""
        shared = (
            "\n\nCUSTOMERS = 'a.b.customers'\nframe = spark.table('a.b.frame')\n"
            "def orders(spark, table='a.b.c'): return spark.table(table)\n"
        )
        scan = of(repo, code, shared=shared)
        assert tables(scan) == ["a.b.c", "a.b.d", "a.b.customers"]
        assert {r["line"] for r in dataset(scan, "d")["reads"]} == {line_of(code, "def d")}
        assert tables(scan, "e") == ["a.b.frame"]
        assert dataset(scan, "e")["reads"][0]["line"] == line_of(code, "def e")
        assert pipeline(scan)["unknowns"] == []
        # And a change to the module is one to what was read
        assert set(READER.files_read(scan)) == {"databricks.yml", PIPELINES, PY, "src/shared.py"}

    def test_what_a_helper_does_not_know(self, repo):
        code = f"{DLT}from shared import orders\n@dlt.table\ndef d(): return orders(spark)\n"
        shared = "def orders(spark):\n    return spark.table(which)\n"
        [(_, why, line)] = reasons(dataset(of(repo, code, shared=shared), "d"))
        assert why.endswith("name 'which' is not bound (in orders() in src/shared.py, line 2)")
        assert line == 4

    def test_a_function_that_defines_datasets(self, repo):
        """Databricks' own example: a module with ``from dlt import *``, and one that imports all
        of it and calls what makes its table."""
        code = "from raw import *\ncreate_raw(spark)\n@table\ndef d(): return read('raw_clicks')\n"
        raw = (
            "from dlt import *\ndef create_raw(spark):\n    @table\n"
            "    def raw_clicks(): return spark.table('a.b.c')\n"
        )
        scan = of(repo, code, raw=raw)
        assert tables(scan) == ["<raw_clicks>"] and tables(scan, "raw_clicks") == ["a.b.c"]
        assert pipeline(scan)["unknowns"] == []

    def test_one_called_from_another_source_is_called(self, repo):
        """Both are the pipeline's sources, as a folder's files are."""
        files = {
            PIPELINES: ingest("glob: {include: ../src/all/**}"),
            "src/all/a.py": f"{DLT}def make(n):\n  @dlt.table(name=n)\n  def t(): pass\n",
            "src/all/b.py": "from a import make\nmake('one')\n",
        }
        scan = read(repo, files)
        assert list(datasets(scan)) == ["one"] and pipeline(scan)["unknowns"] == []

    def test_a_module_that_defines_datasets_when_it_is_imported(self, repo):
        """It is a source too, with its own lines, and so is one that it imports. A module that
        defines none is not."""
        code = "import silver\nfrom tools import x\n"
        silver = f"from gold import *\n{DLT}@dlt.table\ndef silver(): return spark.table('a.b.c')\n"
        gold = f"{DLT}@dlt.table\ndef gold(): return dlt.read('silver')\n"
        tools = f"{DLT}x = spark.table('a.b.c')\ndef f():\n  @dlt.table\n  def g(): pass\n"
        scan = of(repo, code, silver=silver, gold=gold, tools=tools)
        assert list(datasets(scan)) == ["silver", "gold"]
        assert dataset(scan, "gold")["file"] == "src/gold.py"
        assert tables(scan, "gold") == ["<silver>"]
        assert pipeline(scan)["unknowns"] == []

    def test_names_that_come_through_a_module(self, repo):
        code = "from common import dp, spark as s\n@dp.table\ndef d(): return s.table('a.b.c')\n"
        common = f"{DP}from databricks.sdk.runtime import spark\n"
        assert tables(of(repo, code, common=common)) == ["a.b.c"]

    def test_a_helper_called_by_a_helper(self, repo):
        """One module is followed, not the next, and that is said."""
        code = f"{DLT}from one import rows\n@dlt.table\ndef d(): return rows()\n"
        one = "from two import more\ndef rows(): return local()\ndef local(): return more(spark)\n"
        two = "def more(spark): return spark.table('a.b.c')\n"
        [(category, why, _)] = reasons(dataset(of(repo, code, one=one, two=two), "d"))
        assert category == NOT_FOLLOWED
        assert why == (
            "two.more() is given the Spark session, and is not followed (in rows() in src/one.py, "
            "line 3)"
        )

    def test_one_that_calls_itself_and_one_too_deep(self, repo):
        deep = "".join(f"def f{i}(): return f{i + 1}()\n" for i in range(6))
        code = body("again()", "return f0()") + deep + "def again(): again()\n"
        [(category, why, _)] = reasons(dataset(of(repo, code), "d"))
        assert (category, why) == (
            NOT_FOLLOWED,
            "the call to f3() is not followed (depth/recursion limit)",
        )


class TestSources:
    def test_a_notebook(self, repo):
        """In Databricks' source format, which is Python. Its cells in SQL are not read."""
        notebook = f"""# Databricks notebook source
# MAGIC %md
# MAGIC # Orders
# COMMAND ----------
# MAGIC %pip install x
# COMMAND ----------
{DLT}# COMMAND ----------
# MAGIC %sql
# MAGIC CREATE VIEW v AS SELECT 1
# COMMAND ----------
# MAGIC %run ./setup
# COMMAND ----------
@dlt.table
def d(): return spark.table("a.b.c")
"""
        files = {PIPELINES: ingest("notebook: {path: ../src/n.py}"), "src/n.py": notebook}
        scan = read(repo, files)
        assert tables(scan) == ["a.b.c"]
        why = "the notebook has cells that are not Python (%run, %sql), not read"
        assert reasons(pipeline(scan)) == [("shell_script", why, 1)]

    def test_a_file_that_cannot_be_parsed_is_an_unknown_and_no_problem(self, repo):
        """G2, whether or not the pipeline has anything else to do with dbt."""
        text = f"{DLT}@dlt.table\ndef d(:\n"
        scan = of(repo, text)
        [found] = reasons(pipeline(scan))
        assert found[0] == "syntax_error" and found[1].startswith("SyntaxError: ") and found[2] == 3
        graph, _ = linked(repo)
        assert INGEST not in graph.nodes and graph.readers[DATABRICKS].unlinked == 1
        assert graph.readers[DATABRICKS].problems == ()
        [shown] = unknowns(graph)
        assert (shown.subject, shown.reference) == (f"databricks:../{PY}", "syntax error")
        assert shown.reason.startswith(f"../{PY}:3: SyntaxError: ")

    @pytest.mark.parametrize(
        "answer", [f"{{file: {PY}, line: 3}}", "{dag_id: shop/pipeline/ingest}", f"{{file: {PY}}}"]
    )
    def test_the_annotation_file_answers_it(self, repo, answer):
        files = {PIPELINES: ingest(IT), PY: f"{DLT}@dlt.table\ndef d(:\n"}
        graph, _ = linked(repo, files, f"acknowledged:\n  - {answer}\n")
        assert unknowns(graph) == []
        graph, _ = linked(repo, files, "acknowledged:\n  - {dag_id: shop/pipeline/other}\n")
        assert len(unknowns(graph)) == 1 and (repo / LINEAGE).exists()

    def test_in_a_pipeline_in_the_graph_it_is_the_pipelines(self, repo):
        files = {
            PIPELINES: ingest(IT, "file: {path: ../src/ok.py}"),
            PY: "def x(:\n",
            "src/ok.py": body("return spark.table('main.orders')"),
        }
        graph, _ = linked(repo, files)
        assert [u.subject for u in unknowns(graph)] == [INGEST]


class TestBounded:
    def test_a_file_that_takes_too_many_steps(self, repo, monkeypatch):
        monkeypatch.setattr(evaluator, "MAX_STEPS", 50)
        code = body("return spark.table('a.b.c')") + "x = 1\n" * 100
        [(category, why, _)] = reasons(pipeline(of(repo, code)))
        assert category == "limit" and why.startswith("analysis stopped after 50 steps")

    def test_the_sql_it_runs_takes_bounded_work(self, repo, monkeypatch):
        monkeypatch.setattr(globs, "MAX_MATCH_WORK", 60)
        code = f"{DLT}a = spark.sql('SELECT * FROM a.b.c')\n" + body(
            "return spark.sql('%s')" % ("x" * 50)
        )
        [(category, why, line)] = reasons(pipeline(of(repo, code)))
        assert (category, line) == ("limit", line_of(ingest(IT), "ingest.py"))
        assert why == f"{PY}: filling in its values would take more than the reader's limit"

    def test_sql_too_large_once_its_values_are_in(self, repo, monkeypatch):
        from lineagepilot_core.readers.databricks import pipeline_sql

        monkeypatch.setattr(pipeline_sql, "FILE_SIZE_CAP", 3)
        settings = "configuration: {k: abcdef}\n"
        [(category, why, _)] = reasons(
            dataset(of(repo, body("return spark.sql('SELECT ${k}')"), settings), "d")
        )
        assert category == "limit" and why.endswith("once its values are filled in")

    def test_work_that_grows_with_a_value_is_counted(self, repo, monkeypatch):
        """A large frame, list or ``import *`` used many times costs steps each time."""
        monkeypatch.setattr(evaluator, "MAX_STEPS", 3_000)
        many = ", ".join(f"t{i}" for i in range(500))
        outside = f"{DLT}many = spark.sql('SELECT * FROM {many}')\n"
        code = outside + "".join(f"@dlt.table\ndef d{i}(): return many\n" for i in range(20))
        code += f"L = [{', '.join('1' * 500)}]\n"
        scan = of(repo, code)
        assert any(why.startswith("analysis stopped") for _, why, _ in reasons(pipeline(scan)))

    def test_a_long_value_costs_its_length_once(self, repo, monkeypatch):
        """A helper's text is the same at every call of it, and may be as long as its file. One
        this long names no table."""
        long, shown = "a" * 1_001, []
        unparse = ast.unparse
        monkeypatch.setattr(ast, "unparse", lambda node: shown.append(node) or unparse(node))
        code = (
            f"""{DLT}def make():
    @dlt.table(name="{long}")
    def t(): return spark.table("{long}")
    dlt.create_streaming_table("feed")
    @dlt.append_flow(target="feed", name="{long}")
    def flow(): return spark.range(1)
    @dlt.append_flow(target="{long}", name="{long}")
    def lost(): return spark.range(1)
"""
            + "make()\n" * 20
        )
        scan = of(repo, code)
        assert len(shown) == 3
        clipped = "'" + "a" * 99 + "…"
        unnamed = [d for d in pipeline(scan)["datasets"] if d["table"] is None]
        assert len(unnamed) == 20
        for found in unnamed:
            assert [why for _, why, _ in reasons(found)] == [
                f"its name={clipped} is not known: it is not a table's name",
                f"the table {clipped} that it reads is not known: it is not a table's name",
            ]
        [(_, why, _)] = reasons(pipeline(scan))
        assert why == (
            f"the flow {'a' * 100}… fills target={clipped}, which is not known: it is not a "
            "table's name"
        )

    def test_a_module_over_the_budget_is_not_read(self, repo, monkeypatch):
        """The sources and the modules they import draw on one budget."""
        from lineagepilot_core.readers.databricks import pipelines

        code = f"{DLT}import shared\n"
        monkeypatch.setattr(pipelines, "MAX_TOTAL", len(code) - 1)
        files = {PIPELINES: ingest(IT), PY: code, "src/shared.py": "x = 1\n"}
        scan = read(repo, files)
        assert "src/shared.py" not in READER.files_read(scan)
        assert scan["problems"] == ["1 pipeline source file was not read: over 0 MB was read first"]

    def test_a_bug_costs_one_file_and_says_so(self, repo, monkeypatch):
        from lineagepilot_core.readers.databricks.pipeline_python import PipelineSource

        def broken(self, *args):
            raise KeyError("x")

        monkeypatch.setattr(PipelineSource, "_table", broken)
        [(category, why, _)] = reasons(pipeline(of(repo, body("return spark.table('a')"))))
        assert (category, why) == ("limit", f"{PY}: the reader failed on this file: KeyError")


class TestNeverRun:
    """The task's done-when: what a pipeline's Python says is read, and it never runs."""

    def test_source_files_are_never_imported_or_executed(self, repo, tmp_path, monkeypatch):
        marker = tmp_path / "marker"
        monkeypatch.setenv("LP_SIDE_EFFECT_MARKER", str(marker))
        side_effect = (
            "import os\n"
            'open(os.environ["LP_SIDE_EFFECT_MARKER"], "w").write("run")\n'
            'raise SystemExit("must never run")\n'
        )
        code = f"""{DP}from bronze import rows
@dp.table
def raw_orders():
    open(os.environ["LP_SIDE_EFFECT_MARKER"], "w").write("run")
    return rows(spark)
"""
        files = {
            PIPELINES: ingest(IT),
            PY: side_effect + code,
            "src/bronze.py": side_effect + "def rows(spark): return spark.table('main.orders')\n",
        }
        imported: list[str] = []

        class Spy:
            def find_spec(self, name, path=None, target=None):
                imported.append(name)
                return None

        def forbidden(*a, **k):
            raise AssertionError("the reader must not exec/eval/run user code")

        write(repo, files)
        spy = Spy()
        sys.meta_path.insert(0, spy)
        monkeypatch.setattr(builtins, "exec", forbidden)
        monkeypatch.setattr(builtins, "eval", forbidden)
        monkeypatch.setattr(runpy, "run_path", forbidden)
        monkeypatch.setattr(importlib, "import_module", forbidden)
        try:
            scan = read(repo)
        finally:
            sys.meta_path.remove(spy)
            monkeypatch.undo()
        assert not marker.exists()
        assert not any(n.startswith(("ingest", "bronze", "pyspark", "dlt")) for n in imported)
        # and it still read the dataset, past the side effect
        assert tables(scan, "raw_orders") == ["impact_shop.main.orders"]


class TestLinks:
    """As 10.6's SQL is linked (D-q, D-u), said to be Python."""

    LOADS = f"""{DLT}
@dlt.table
def bronze(): return spark.readStream.format("cloudFiles").load("/Volumes/landing/orders")
@dlt.table
def raw_orders(): return dlt.read_stream("bronze")
"""

    def test_it_loads_a_source_and_consumes_a_model(self, repo):
        code = self.LOADS + '@dlt.table\ndef d(): return spark.table("main.orders")\n'
        graph, _ = linked(repo, {PIPELINES: ingest(IT), PY: code})
        loads = out(graph, f"{INGEST}.raw_orders")
        assert set(loads) == {
            (EdgeKind.LOADS, RAW_ORDERS),
            (EdgeKind.CONSUMES, f"{INGEST}.bronze"),
        }
        assert loads[EdgeKind.LOADS, RAW_ORDERS].transformation == PYTHON_WRITES
        assert loads[EdgeKind.CONSUMES, f"{INGEST}.bronze"].transformation == PYTHON_READS
        [(key, edge)] = out(graph, f"{INGEST}.d").items()
        assert key == (EdgeKind.CONSUMES, f"{S}.orders")
        assert edge.transformation == PYTHON_READS
        [evidence] = edge.evidence
        assert evidence.confidence is Confidence.INFERRED
        assert evidence.artifact.path == f"../{PY}" and evidence.artifact.sha256
        node = graph.nodes[f"{INGEST}.d"]
        assert (node.subkind, node.file_path) == ("table", f"../{PY}")
        assert unknowns(graph) == []

    def test_a_name_that_rests_on_a_guess_is_heuristic(self, repo):
        code = f"""import os
{DLT}C = os.getenv("CATALOG", "impact_shop")
@dlt.table(name=f"{{C}}.main_raw.raw_orders")
def d(): return spark.table(f"{{C}}.main.orders")
"""
        graph, _ = linked(repo, {PIPELINES: ingest(IT), PY: code})
        edges = out(graph, f"{INGEST}.impact_shop.main_raw.raw_orders").values()
        assert {e.kind for e in edges} == {EdgeKind.LOADS, EdgeKind.CONSUMES}
        assert {e.evidence[0].confidence for e in edges} == {Confidence.HEURISTIC}

    def test_one_in_the_place_of_a_model_is_an_unknown(self, repo):
        code = (
            f"{DP}@dp.table(name='main.orders')\ndef d(): return spark.table('main.stg_orders')\n"
        )
        graph, _ = linked(repo, {PIPELINES: ingest(IT), PY: code})
        [found] = unknowns(graph)
        assert found.reference == "table dbt builds"
        assert set(out(graph, f"{INGEST}.main.orders")) == {(EdgeKind.CONSUMES, f"{S}.stg_orders")}

    def test_sql_and_python_read_each_other(self, repo):
        files = {
            PIPELINES: ingest(IT, f"file: {{path: ../{SQL}}}"),
            PY: f"{DLT}@dlt.view\ndef v(): return spark.table('main.orders')\n",
            SQL: "CREATE MATERIALIZED VIEW raw_orders AS SELECT * FROM v;",
        }
        graph, _ = linked(repo, files)
        assert (EdgeKind.CONSUMES, f"{INGEST}.v") in out(graph, f"{INGEST}.raw_orders")
        assert RAW_ORDERS in impact(graph, [f"{INGEST}.v"]).nodes

    def test_the_review_both_ways(self, repo):
        code = self.LOADS
        reads = f"{DP}@dp.materialized_view\ndef daily(): return spark.table('main.orders')\n"
        files = {
            PIPELINES: ingest(IT),
            PY: code,
            "resources/reports.yml": ingest("file: {path: ../src/reports.py}", key="reports"),
            "src/reports.py": reads,
        }
        graph, _ = linked(repo, files)
        project = read_project(repo / "dbt")
        daily = "databricks:shop/pipeline/reports.daily"

        def review(path):
            return review_changes(graph, [ChangedFile(path, FileStatus.MODIFIED)], project)

        rows = {n["id"]: n for n in review("models/marts/orders.sql")["impacted"]}
        assert rows[daily]["subkind"] == "materialized_view"
        assert rows[daily]["pipeline"]["how"] == [PYTHON_READS]
        result = review(f"../{PY}")
        assert {n["id"] for n in result["changedNodes"]} == {
            f"{INGEST}.bronze",
            f"{INGEST}.raw_orders",
        }
        assert {RAW_ORDERS, f"{S}.stg_orders", f"{S}.orders", daily} <= {
            n["id"] for n in result["impacted"]
        }
